"""Offline contracts for project-scoped research and its lifecycle."""

from contextlib import redirect_stderr, redirect_stdout
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from hflow import cli, prune, repo_rules, research, selftest, v1_driver, worktree_gc
from hflow.contracts import (
    CloseoutPolicy,
    EXIT_CONFLICT,
    EXIT_FAILED,
    EXIT_FORBIDDEN,
    EXIT_INVALID_INPUT,
    EXIT_OK,
    EventEmitter,
    ExecutionSpec,
    ResearchPolicy,
    WorkerIdentity,
)
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import FormationOrchestrator, WorkerTask
from hflow.ledger import Ledger
from hflow.memory import SharedMemory
from hflow.qa_closeout import run_closeout


class ResearchTestCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.repo = self.root / "project"
        self.repo.mkdir()
        self.home = self.root / "hflow-home"
        env = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("HFLOW_", "GIT_", "HC_"))
        }
        env.update(HFLOW_HOME=str(self.home), HFLOW_SOUND="0", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        env_patch = patch.dict(os.environ, env, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Research Test")
        self.git("config", "user.email", "research@example.test")
        self.git("config", "core.hooksPath", os.devnull)
        self.git("commit", "-q", "--allow-empty", "-m", "Initial commit")

    def git(self, *args, cwd=None):
        result = subprocess.run(
            ["git", "-C", str(cwd or self.repo), *args], stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def add_worktree(self):
        worktree = self.root / "worker"
        self.git("worktree", "add", "--detach", str(worktree), "HEAD")
        return worktree

    def write(self, path, text):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def call(self, *args, identity=None):
        stdout, stderr = StringIO(), StringIO()
        env = identity.to_env_dict() if identity is not None else {}
        with patch.dict(os.environ, env), redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def invoke(self, *args, repo=None, identity=None, status=EXIT_OK):
        argv = (*args, "--json")
        if repo is not None:
            argv += ("--repo", str(repo))
        code, stdout, stderr = self.call("research", *argv, identity=identity)
        self.assertEqual(code, status, stderr or stdout)
        return json.loads(stdout)

    def create_run(self, worktree=None, research_dir=None):
        raw = dict(taskId="research-task", project="project", repoPath=str(self.repo),
                   title="Research", description="Check project-scoped research")
        if research_dir is not None:
            raw["researchDir"] = research_dir
        spec = ExecutionSpec.from_dict(raw)
        identity = WorkerIdentity(True, "run-research", spec.task_id, "attempt-research", "researcher", "worker")
        ledger = Ledger()
        ledger.create_run(spec, run_id=identity.run_id, base_sha=self.git("rev-parse", "HEAD"))
        ledger.register_attempt(
            identity.run_id, identity.task_id, identity.attempt_id,
            runner="codex", work_dir=str(worktree or self.repo),
        )
        return ledger, identity


class ResearchRootTests(ResearchTestCase):
    def test_all_seven_root_layers_have_their_own_provenance(self):
        user_cfg = self.home / "config.json"
        rule_cfg = self.home / "rules" / "project-rule" / "rule.json"
        repo_cfg = self.repo / research.RESEARCH_CONFIG_REL
        self.write(user_cfg, json.dumps({"research": {"default_dir": "notes/machine", "inject_context": False}}))
        self.write(rule_cfg, json.dumps({
            "match": {"repo_names": [self.repo.name]},
            "research": {"root_dir": "notes/rule", "max_context_topics": 3},
        }))
        self.write(repo_cfg, json.dumps({"root_dir": "notes/project", "max_context_chars": 640}))
        env = {"HFLOW_RESEARCH_DIR": "notes/env"}
        spec = ExecutionSpec.from_dict({"repoPath": str(self.repo), "researchDir": "notes/spec"})
        cases = (
            ("cli", "notes/cli", {"cli_research_dir": "notes/cli", "spec_policy": spec, "env": env}, None),
            ("spec", "notes/spec", {"spec_policy": spec, "env": env}, None),
            ("env", "notes/env", {"env": env}, None),
            ("repo_config", "notes/project", {}, None),
            ("rule_pack", "notes/rule", {}, repo_cfg),
            ("user_config", "notes/machine", {}, rule_cfg),
            ("default", "docs/research", {}, user_cfg),
        )
        for source, relative_dir, overrides, remove in cases:
            with self.subTest(source=source):
                if remove is not None:
                    remove.unlink()
                options = {"env": {}, **overrides}
                result = research.resolve_research_root(self.repo, **options)
                self.assertEqual(result.source, source)
                self.assertEqual(result.relative_dir, relative_dir)
                self.assertEqual(result.research_root, self.repo / relative_dir)
                self.assertFalse(result.research_root.exists())
                if source == "cli":
                    self.assertFalse(result.effective_policy["inject_context"])
                    self.assertEqual(result.effective_policy["max_context_topics"], 3)
                    self.assertEqual(result.effective_policy["max_context_chars"], 640)

    def test_spec_values_equal_to_pack_defaults_still_override_env_and_repo(self):
        self.write(self.home / "rules/project-rule/rule.json", json.dumps({
            "match": {"repo_names": [self.repo.name]},
            "research": {
                "root_dir": "notes/shared", "inject_directive": False,
                "inject_context": False, "max_context_topics": 3,
            },
        }))
        self.write(self.repo / research.RESEARCH_CONFIG_REL, json.dumps({
            "inject_directive": True, "inject_context": True, "max_context_topics": 8,
        }))
        env = {"HFLOW_RESEARCH_DIR": "notes/env"}
        inherited_spec = ExecutionSpec.from_dict({"repoPath": str(self.repo)})
        explicit_spec = ExecutionSpec.from_dict({
            "repoPath": str(self.repo),
            "research": {"rootDir": "notes/shared", "injectDirective": False, "injectContext": False},
        })

        for spec, expected_explicit, source, root, inject in (
            (inherited_spec, set(), "env", "notes/env", True),
            (explicit_spec, {"root_dir", "inject_directive", "inject_context"}, "spec", "notes/shared", False),
        ):
            with self.subTest(source=source):
                enriched, packs = repo_rules.enrich_execution_spec(spec, home=self.home)
                self.assertEqual([pack.pack_id for pack in packs], ["project-rule"])
                stored = ExecutionSpec.from_dict(enriched.to_dict())
                self.assertEqual(stored.research.explicit_fields(), expected_explicit)
                resolution = research.resolve_research_root(self.repo, spec_policy=stored, home=self.home, env=env)
                self.assertEqual((resolution.source, resolution.relative_dir), (source, root))
                self.assertIs(resolution.effective_policy["inject_directive"], inject)
                self.assertIs(resolution.effective_policy["inject_context"], inject)
                self.assertEqual(resolution.effective_policy["max_context_topics"], 8)

    def test_linked_worktree_config_and_writes_use_workspace_root(self):
        worktree = self.add_worktree()
        for root, directory in ((self.repo, "notes/main"), (worktree, "notes/worker")):
            self.write(root / research.RESEARCH_CONFIG_REL, json.dumps({"root_dir": directory}))
        nested = self.write(worktree / "src" / "module.py", "# fixture\n")
        result = research.resolve_research_root(nested)
        self.assertEqual(result.canonical_repo_root, self.repo)
        self.assertEqual(result.workspace_root, worktree)
        self.assertEqual(result.source, "repo_config")
        self.assertEqual(result.research_root, worktree / "notes/worker")
        topic = research.init_topic(nested, "fixture", date="2027-01-01")
        self.assertTrue((worktree / topic["summary_path"]).is_file())
        self.assertFalse((self.repo / "notes").exists())

    def test_invalid_research_paths_are_rejected(self):
        for invalid in ("../research", "docs/../research", "/research", "C:\\research", "D:research",
                        "docs/\0research", ".", "docs/.git/research", ".hflow/research", "docs/.claude/research"):
            with self.subTest(path=invalid), self.assertRaises(research.ResearchPathError):
                research.resolve_research_root(self.repo, env={"HFLOW_RESEARCH_DIR": invalid})
        allowed = self.repo / "notes" / "analysis"
        self.assertEqual(
            research.resolve_research_root(self.repo, cli_research_dir=str(allowed)).research_root, allowed,
        )
        for absolute in (self.root / "outside", self.repo):
            with self.subTest(path=absolute), self.assertRaises(research.ResearchPathError):
                research.resolve_research_root(self.repo, cli_research_dir=str(absolute))
        with self.assertRaises(research.ResearchPathError):
            research.resolve_research_root(self.repo, cli_research_dir=str(allowed), allow_absolute_cli=False)

    def test_directory_symlinks_are_rejected_even_within_the_repository(self):
        for target in (self.root / "outside", self.repo / "inside"):
            with self.subTest(target=target):
                target.mkdir()
                link = self.repo / "linked"
                link.symlink_to(target, target_is_directory=True)
                with self.assertRaises(research.ResearchPathError):
                    research.resolve_research_root(self.repo, cli_research_dir="linked/research")
                with self.assertRaises(research.ResearchPathError):
                    research.atomic_write_contained(self.repo, "linked/research/report.md", "report")
                self.assertFalse((target / "research").exists())
                link.unlink()

    def test_research_reads_and_index_writes_reject_symlinked_files(self):
        topic = research.init_topic(self.repo, "fixture", date="2027-01-01")
        outside = self.write(self.root / "outside.md", "outside marker\n")
        doc = self.repo / topic["topic_path"] / "linked.md"
        doc.symlink_to(outside)
        listed = research.list_topics(self.repo)["topics"][0]
        self.assertNotIn(doc.name, listed["documents"])
        with self.assertRaises(research.ResearchPathError):
            research.show_topic(self.repo, "fixture", doc=doc.name)
        index = self.repo / "docs/research/INDEX.md"
        index.unlink()
        index.symlink_to(outside)
        with self.assertRaises(research.ResearchPathError):
            research.sync_index(self.repo)
        self.assertTrue(index.is_symlink())
        self.assertEqual(outside.read_text(encoding="utf-8"), "outside marker\n")


class ResearchFrontmatterTests(ResearchTestCase):
    def test_restricted_yaml_round_trip_preserves_scalars_lists_and_body(self):
        raw = (
            "\ufeff---\r\n# Topic metadata\r\n"
            'schema_version: 1\r\ntitle: "研究 #1" # comment\r\n'
            "summary: 'it''s safe'\r\ntags: [lexing, 'a,b', \"#literal\"]\r\n"
            "run_ids:\r\n  - run-a\r\n  - run-b # previous\r\n"
            "active: true\r\narchived: false\r\nempty: null\r\n"
            "literal: &anchor\r\nreference: *anchor\r\n...\r\n# Body\r\n"
        )
        meta, body = research.parse_frontmatter(raw)
        self.assertEqual(meta, {
            "schema_version": 1, "title": "研究 #1", "summary": "it's safe",
            "tags": ["lexing", "a,b", "#literal"], "run_ids": ["run-a", "run-b"],
            "active": True, "archived": False, "empty": None,
            "literal": "&anchor", "reference": "*anchor",
        })
        self.assertEqual(body, "# Body\n")
        del meta["empty"]
        rendered = research.render_frontmatter(meta)
        self.assertEqual(rendered, research.render_frontmatter(dict(reversed(tuple(meta.items())))))
        self.assertEqual(research.parse_frontmatter(rendered + body), (meta, body))
        for legacy in ("# Heading\n", "---\nno metadata here\n---\n", "---\ntitle: unfinished\n"):
            with self.subTest(legacy=legacy):
                self.assertEqual(research.parse_frontmatter(legacy), ({}, legacy))

    def test_legacy_topics_and_user_index_prose_survive_deterministic_sync(self):
        root = self.repo / "docs/research"
        self.write(root / "2026-12-30-notes" / "notes.md", "# Legacy notes\n\nAn earlier finding.\n")
        self.write(root / "2027-01-01-zulu" / "SUMMARY.md", "# Plain Markdown\n\nAn earlier summary.\n")
        self.write(root / "2027-01-01-alpha" / "findings.md", "# Alpha\n")
        topics = research.list_topics(self.repo)["topics"]
        self.assertEqual([topic["slug"] for topic in topics], ["alpha", "zulu", "notes"])
        by_slug = {topic["slug"]: topic for topic in topics}
        self.assertFalse(by_slug["notes"]["has_summary"])
        self.assertEqual(by_slug["notes"]["title"], "Legacy notes")
        self.assertEqual(by_slug["notes"]["summary"], "An earlier finding.")
        self.assertTrue(by_slug["zulu"]["has_summary"])
        self.assertFalse(by_slug["zulu"]["has_frontmatter"])
        self.assertEqual(by_slug["zulu"]["title"], "Plain Markdown")

        prefix, suffix = "# Team conventions\n\n", "\n\nSee the team handbook.\n"
        index = self.write(root / "INDEX.md", prefix)
        first = research.sync_index(self.repo)
        self.assertTrue(first["updated"])
        self.assertTrue(any("sentinel" in warning for warning in first["warnings"]))
        self.assertTrue(index.read_text(encoding="utf-8").startswith(prefix))
        self.write(index, prefix + research.INDEX_START_MARKER + "\nold rows\n" + research.INDEX_END_MARKER + suffix)
        self.assertTrue(research.sync_index(self.repo)["updated"])
        synced = index.read_text(encoding="utf-8")
        self.assertTrue(synced.startswith(prefix))
        self.assertTrue(synced.endswith(suffix))
        self.assertEqual(synced.count(research.INDEX_START_MARKER), 1)
        self.assertEqual(synced.count(research.INDEX_END_MARKER), 1)
        self.assertNotIn("old rows", synced)
        self.assertIn("(./2026-12-30-notes/)", synced)
        self.assertIn("(./2027-01-01-zulu/SUMMARY.md)", synced)
        self.assertFalse(research.sync_index(self.repo)["changed"])
        self.assertEqual(index.read_text(encoding="utf-8"), synced)

    def test_malformed_index_sentinels_fail_closed_without_changing_prose(self):
        start, end = research.INDEX_START_MARKER, research.INDEX_END_MARKER
        cases = {
            "unmatched start": [start],
            "unmatched end": [end],
            "reversed": [end, start],
            "duplicate start": [start, start, end],
            "duplicate end": [start, end, end],
        }
        root = self.repo / "docs/research"
        index = self.write(root / "INDEX.md", "")
        source = self.write(self.root / "report.md", "Clean research evidence.\n")
        error = "Malformed research index sentinel markers"
        for name, markers in cases.items():
            with self.subTest(markers=name):
                prose = "\n\n".join(["# Maintainer conventions", *markers, "Read the team handbook."])
                original = (prose + "\n").encode("utf-8")
                index.write_bytes(original)
                with self.assertRaisesRegex(research.ResearchError, error):
                    research.sync_index(self.repo)
                self.assertEqual(index.read_bytes(), original)
                with self.assertRaisesRegex(research.ResearchError, error):
                    research.promote_research(
                        self.repo, topic_ref="sample", create_topic=True,
                        date="2027-01-01", from_paths=[source],
                    )
                self.assertEqual(index.read_bytes(), original)
                self.assertEqual(list(root.iterdir()), [index])


class ResearchCliTests(ResearchTestCase):
    def test_config_cli_persists_valid_defaults_and_rejects_unsafe_updates(self):
        args = ("config", "set-research", "--json")
        code, out, err = self.call(
            *args, "--default-dir", "notes/project", "--inject-context", "false",
            "--max-context-topics", "3", "--max-context-chars", "640",
            "--auto-index", "false", "--privacy-check", "warn",
        )
        self.assertEqual(code, EXIT_OK, err)
        cfg = json.loads(out)["state"]["research"]
        resolution = research.resolve_research_root(self.repo)
        self.assertEqual((resolution.source, resolution.relative_dir), ("user_config", "notes/project"))
        for key in ("inject_context", "max_context_topics", "max_context_chars", "auto_index_on_closeout", "privacy_check"):
            self.assertEqual(resolution.effective_policy[key], cfg[key])
        config = self.home / "config.json"
        before = config.read_bytes()
        for invalid in (("--default-dir", "../outside"), ("--max-context-topics", "51"),
                        ("--max-context-chars", "8001"), ("--reset", "--auto-index", "true")):
            with self.subTest(invalid=invalid):
                self.assertEqual(self.call(*args, *invalid)[0], EXIT_INVALID_INPUT)
                self.assertEqual(config.read_bytes(), before)
        code, _, err = self.call(*args, "--reset")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(research.resolve_research_root(self.repo).source, "default")

    def test_init_list_and_show_with_dry_run_json_and_read_only_filters(self):
        _, identity = self.create_run()
        args = (
            "init", "sample", "--date", "2027-01-01", "--title", "Sample investigation",
            "--tags", "Tests,tests", "--tags", "Runtime", "--status", "completed",
            "--summary", "Checked the result.", "--run", identity.run_id, "--doc", "details/method.md",
        )
        preview = self.invoke(*args, "--dry-run", repo=self.repo)
        self.assertTrue(preview["dry_run"])
        self.assertFalse((self.repo / "docs").exists())
        result = self.invoke(*args, repo=self.repo)
        self.assertEqual(result["topic_id"], "2027-01-01-sample")
        self.assertEqual(result["created_files"], preview["created_files"])
        self.assertTrue(result["index_updated"])
        index = self.repo / "docs/research/INDEX.md"
        before = index.read_bytes()
        listed = self.invoke(
            "list", "--status", "completed", "--tag", "TESTS", "--run", identity.run_id,
            "--since", "2027-01-01", "--limit", "1", repo=self.repo,
        )
        self.assertEqual(listed["total"], 1)
        self.assertEqual(listed["topics"][0]["tags"], ["runtime", "tests"])
        self.assertEqual(self.invoke("list", "--status", "archived", repo=self.repo)["topics"], [])
        topic = self.invoke("show", "sample", "--full", repo=self.repo)
        self.assertIn("Checked the result.", topic["summary_markdown"])
        document = self.invoke("show", result["topic_id"], "--doc", "details/method.md", repo=self.repo)
        self.assertEqual(topic["documents_content"], {"details/method.md": document["doc_content"]})
        self.assertEqual(document["doc_content"], "# Method\n")
        self.assertEqual(index.read_bytes(), before)

    def test_index_drift_exit_code_and_dry_run_leave_stale_bytes_intact(self):
        target = self.write(self.repo / "docs/research/INDEX.md", "# Handwritten index\n")
        before = target.read_bytes()
        stale = self.invoke("index", "--check", repo=self.repo, status=EXIT_FAILED)
        self.assertTrue(stale["stale"])
        self.assertFalse(stale["updated"])
        preview = self.invoke("index", "--dry-run", repo=self.repo)
        self.assertTrue(preview["would_write"])
        self.assertEqual(target.read_bytes(), before)
        self.assertTrue(self.invoke("index", repo=self.repo)["updated"])
        self.assertFalse(self.invoke("index", "--check", repo=self.repo)["stale"])

    def test_promote_external_tree_dry_run_and_sha256_idempotency(self):
        scratch = self.root / "scratch"
        report = self.write(scratch / "report.md", "# Scratch report\n")
        diagram = self.write(scratch / "diagram.svg", '<svg xmlns="http://www.w3.org/2000/svg"/>\n')
        args = ("promote", "--topic", "sample", "--create", "--date", "2027-01-01", "--from", str(scratch))
        preview = self.invoke(*args, "--dry-run", repo=self.repo)
        self.assertTrue(preview["topic_created"])
        self.assertEqual({item["status"] for item in preview["items"]}, {"would_create"})
        self.assertFalse((self.repo / "docs").exists())
        applied = self.invoke(*args, repo=self.repo)
        self.assertEqual({item["status"] for item in applied["items"]}, {"created"})
        topic = self.repo / applied["topic_path"]
        expected_sources = {"report.md": report, "assets/diagram.svg": diagram}
        self.assertEqual({item["dest"] for item in applied["items"]}, {
            f"{applied['topic_path']}/{name}" for name in expected_sources
        })
        for item in applied["items"]:
            rel = Path(item["dest"]).relative_to(applied["topic_path"]).as_posix()
            payload = expected_sources[rel].read_bytes()
            self.assertEqual(item["sha256"], hashlib.sha256(payload).hexdigest())
            self.assertEqual((topic / rel).read_bytes(), payload)
        index = topic.parent / "INDEX.md"
        originals = {p: p.read_bytes() for p in (topic / "SUMMARY.md", index)}
        repeated = self.invoke(*args, repo=self.repo)
        self.assertFalse(repeated["topic_created"])
        self.assertFalse(repeated["index_updated"])
        self.assertEqual({item["status"] for item in repeated["items"]}, {"unchanged"})
        self.assertEqual({p: p.read_bytes() for p in originals}, originals)

    def test_promotion_conflicts_preflight_all_sources_then_rename_or_overwrite(self):
        initialized = research.init_topic(self.repo, "sample", date="2027-01-01")
        topic = self.repo / initialized["topic_path"]
        original = self.write(topic / "report.md", "Original\n")
        source = self.write(self.root / "report.md", "Replacement\n")
        extra = self.write(self.root / "another.md", "Another finding\n")
        args = ("research", "promote", "--topic", "sample", "--from", str(source))
        code, stdout, stderr = self.call(*args, "--from", str(extra), "--repo", str(self.repo), "--json")
        self.assertEqual(code, EXIT_CONFLICT, stderr)
        self.assertEqual(stdout, "")
        self.assertIn("different content", stderr)
        self.assertFalse((topic / extra.name).exists())
        self.assertEqual(original.read_text(encoding="utf-8"), "Original\n")
        renamed = self.invoke(*args[1:], "--rename-on-conflict", repo=self.repo)["items"][0]
        self.assertEqual(renamed["status"], "renamed")
        renamed_path = self.repo / renamed["dest"]
        self.assertNotEqual(renamed_path, original)
        self.assertEqual(renamed_path.read_bytes(), source.read_bytes())
        self.assertEqual(original.read_text(encoding="utf-8"), "Original\n")
        overwritten = self.invoke(*args[1:], "--overwrite", repo=self.repo)["items"][0]
        self.assertEqual(overwritten["status"], "overwritten")
        self.assertEqual(original.read_bytes(), source.read_bytes())

    def test_privacy_rejects_synthetic_paths_and_secrets_before_any_writes(self):
        scratch = self.root / "scratch"
        self.write(scratch / "allowed.md", "# Clean report\n")
        fixtures = {
            "path.md": "/".join(("", "Users", "fixture-person", "private", "notes.md")),
            "handbook.md": "Bearer " + "x" * 24,
        }
        for name, value in fixtures.items():
            self.write(scratch / name, value)
        args = ("promote", "--topic", "sample", "--create", "--from", str(scratch), "--privacy-check", "block")
        for flags in ((), ("--dry-run",)):
            with self.subTest(flags=flags):
                code, stdout, stderr = self.call("research", *args, *flags, "--repo", str(self.repo), "--json")
                self.assertEqual(code, EXIT_CONFLICT, stderr)
                self.assertEqual(stdout, "")
                self.assertIn("blocked promotion of 2 file(s)", stderr)
                for name in fixtures:
                    self.assertIn(name, stderr)
                self.assertIn("personal_home_path:", stderr)
                self.assertIn("bearer_token:<redacted>", stderr)
                self.assertNotIn(fixtures["handbook.md"], stderr)
                self.assertFalse((self.repo / "docs").exists())
        dot_env = self.write(self.root / ".env", "SETTING=value\n")
        code, _, stderr = self.call("research", "promote", "--topic", "sample", "--create", "--from",
                                    str(dot_env), "--repo", str(self.repo))
        self.assertEqual(code, EXIT_INVALID_INPUT, stderr)
        self.assertIn("sensitive file", stderr)

    def test_promote_privacy_blocks_prospective_metadata_before_any_writes(self):
        private_path = "/".join(("", "home", "worker", "private", "draft.md"))
        reference = f"Reference {private_path}"
        source = self.write(self.root / "report.md", "Clean research evidence.\n")
        generated = {"SUMMARY.md", "INDEX.md"}
        cases = (
            ("title", {"title": reference}, None, "", {"metadata:title", *generated}),
            ("summary", {}, {"summary": reference}, "", {"metadata:summary", *generated}),
            ("tags", {}, {"tags": [private_path]}, "", {"metadata:tags", "SUMMARY.md"}),
            ("summary-body", {}, {}, reference, {"SUMMARY.md"}),
            ("index-run", {}, {"run_ids": [reference]}, "", generated),
        )
        for name, options, metadata, body, labels in cases:
            with self.subTest(field=name):
                directory = f"notes/{name}"
                root = self.repo / directory
                topic = root / "2027-01-01-sample"
                index = self.write(root / "INDEX.md", "# Hand-written index\n")
                existing = {index: index.read_bytes()}
                if metadata is not None:
                    frontmatter = {"title": "A clean title", "summary": "A clean summary", **metadata}
                    summary = self.write(topic / "SUMMARY.md", research.render_frontmatter(frontmatter) + body + "\n")
                    existing[summary] = summary.read_bytes()
                with patch.object(research, "atomic_write_contained", wraps=research.atomic_write_contained) as write:
                    with self.assertRaisesRegex(research.ResearchPrivacyError, "unsafe metadata") as blocked:
                        research.promote_research(
                            self.repo, topic_ref="sample", create_topic=metadata is None,
                            date="2027-01-01", from_paths=[source], cli_research_dir=directory,
                            privacy_check="block", **options,
                        )
                write.assert_not_called()
                self.assertEqual({item["source"] for item in blocked.exception.violations}, labels)
                self.assertEqual({path: path.read_bytes() for path in root.rglob("*.md")}, existing)
                self.assertFalse((topic / source.name).exists())
                self.assertEqual(topic.exists(), metadata is not None)

    def test_promote_from_worktree_includes_dirty_tracked_untracked_and_opt_in_ignored(self):
        tracked = "docs/research/2027-01-01-origin/tracked.md"
        self.write(self.repo / tracked, "Original data\n")
        self.write(self.repo / ".gitignore", "ignored.md\n")
        self.git("add", tracked, ".gitignore")
        self.git("commit", "-qm", "Track test fixtures")
        worker = self.add_worktree()
        origin = worker / tracked
        self.write(origin, "Revised data\n")
        self.write(origin.with_name("untracked.md"), "Untracked notes\n")
        ignored = self.write(origin.with_name("ignored.md"), "Ignored notes\n")
        args = ("promote", "--topic", "sample", "--create", "--date", "2027-01-01",
                "--from-worktree", str(worker))
        default = self.invoke(*args, "--dry-run", repo=self.repo)
        self.assertEqual({Path(item["dest"]).name for item in default["items"]}, {"tracked.md", "untracked.md"})
        included = self.invoke(*args, "--include-ignored", repo=self.repo)
        self.assertEqual({item["origin"] for item in included["items"]}, {"worktree"})
        self.assertEqual({Path(item["dest"]).name for item in included["items"]}, {
            "tracked.md", "untracked.md", "ignored.md",
        })
        promoted = self.repo / included["topic_path"]
        self.assertEqual((promoted / "tracked.md").read_bytes(), origin.read_bytes())
        self.assertEqual((promoted / "untracked.md").read_bytes(), origin.with_name("untracked.md").read_bytes())
        self.assertEqual((promoted / ignored.name).read_bytes(), ignored.read_bytes())

    def test_promote_run_imports_manifest_and_notes_and_records_digests(self):
        ledger, identity = self.create_run()
        source = self.write(self.repo / "observations.md", "# Recorded observations\n")
        noise = self.write(self.repo / "trace.log", "Run log\n")
        memory = SharedMemory(ledger)
        manifest = memory.publish_artifact(
            identity.run_id, identity.task_id, identity.attempt_id,
            base_sha=self.git("rev-parse", "HEAD"), subject_sha=self.git("rev-parse", "HEAD"),
            files=[("research", source), ("log", noise)],
        )
        ledger.save_note(identity.run_id, identity.task_id, identity.attempt_id, "researcher", "One finding.")
        args = ("promote", "--topic", "sample", "--create", "--date", "2027-01-01", "--from-run", identity.run_id)
        preview = self.invoke(*args, "--dry-run", repo=self.repo)
        self.assertEqual([item["origin"] for item in preview["items"]], ["artifact"])
        self.assertFalse(ledger.list_events(identity.run_id, event_types=["research.promoted"]))
        result = self.invoke(*args, "--include-notes", "--task", identity.task_id, repo=self.repo)
        items = {item["origin"]: item for item in result["items"]}
        self.assertEqual(set(items), {"artifact", "note"})
        self.assertEqual(items["artifact"]["sha256"], manifest.entries[0].sha256)
        self.assertEqual((self.repo / items["note"]["dest"]).read_text(encoding="utf-8"), "One finding.\n")
        events = ledger.list_events(identity.run_id, event_types=["research.promoted"])
        self.assertEqual([event.event_id for event in events], [result["event_id"]])
        self.assertEqual(set(events[0].payload["sha256s"]), {item["sha256"] for item in items.values()})
        details = self.invoke("show", "sample", repo=self.repo)
        self.assertEqual(details["topic"]["run_ids"], [identity.run_id])

    def test_worker_read_queries_are_pinned_to_bound_worktree_and_spec(self):
        worktree = self.add_worktree()
        _, identity = self.create_run(worktree=worktree, research_dir="docs/investigations")
        research.init_topic(self.repo, "canonical-only", date="2027-01-01", cli_research_dir="docs/investigations")
        research.init_topic(worktree, "worker-topic", title="Bound worktree", date="2027-01-01",
                            cli_research_dir="docs/investigations")
        foreign = self.root / "foreign"
        foreign.mkdir()
        research.init_topic(foreign, "foreign-topic", date="2027-01-01")
        listed = self.invoke("list", identity=identity)
        self.assertEqual(listed["repo_root"], str(worktree))
        self.assertEqual(listed["root_source"], "spec")
        self.assertEqual([topic["slug"] for topic in listed["topics"]], ["worker-topic"])
        shown = self.invoke("show", "worker-topic", repo=self.repo, identity=identity)
        self.assertEqual(shown["repo_root"], str(worktree))
        self.assertEqual(shown["topic"]["title"], "Bound worktree")
        for args in (
            ("list", "--repo", str(foreign)), ("show", "foreign-topic", "--repo", str(foreign)),
            ("list", "--research-dir", "docs/research"),
            ("init", "sample"), ("index", "--check"), ("--json", "promote"),
        ):
            with self.subTest(args=args):
                code, stdout, stderr = self.call("research", *args, identity=identity)
                self.assertEqual(code, EXIT_FORBIDDEN, stderr)
                self.assertEqual(stdout, "")


class ResearchLifecycleFixture(ResearchTestCase):
    def setUp(self):
        super().setUp()
        self.ledger = Ledger()
        self.runs = self.ledger.runs_root
        self.spec = ExecutionSpec(
            "task-research", "project", str(self.repo), "Preserve research", "Test the research handoff",
            target_branch="main", profile="balanced",
            closeout_policy=CloseoutPolicy(mode="auto_merge"),
        )
        self.write(self.repo / ".gitignore", "*.ignored.md\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore test drafts")
        self.base = self.git("rev-parse", "HEAD")
        self.emitter = EventEmitter(json_mode=True, stream=StringIO())

    def record_run(self, run_id, status="completed"):
        self.ledger.create_run(self.spec, run_id=run_id, base_sha=self.base, target_ref="main")
        self.ledger.update_run_status(run_id, status)
        return self.ledger.get_run(run_id)

    def create_worktree(self, branch):
        worktree = self.root / f"hflow-{branch}" / "worktree"
        worktree.parent.mkdir()
        self.git("worktree", "add", "-qb", branch, str(worktree))
        return worktree

    def register_attempt(self, run_id, attempt_id, worktree, branch):
        self.ledger.register_attempt(
            run_id, self.spec.task_id, attempt_id, runner="mock",
            work_dir=str(worktree), branch=branch,
        )


class ResearchBriefingTests(ResearchLifecycleFixture):
    def prepare(self, orchestrator, **kwargs):
        return orchestrator._prepare(
            "research-worker", kwargs.pop("runner", "codex"), mode="solo",
            base_sha=self.base, work_dir=str(self.repo), **kwargs,
        ).task

    def test_worker_prompt_matches_role_and_write_scope(self):
        executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        header = research.WORKER_RESEARCH_PERSISTENCE_HEADER
        cases = [
            ("research-writable", {"paths": ["docs/**"]}, [
                "docs/research/<YYYY-MM-DD>-<slug>/", "Markdown",
            ], ["--kind research"]),
            ("code-scoped", {"paths": ["src/module.py"]}, [
                "allowed_paths", "hflow artifact add --file <path> --kind research",
                "hflow research promote",
            ], ["Markdown 研究文档直接写入"]),
            ("read-only", {"role": "auditor", "readonly": True}, [
                "Keep all repository files unchanged", "verdict", "summary", "defects",
            ], ["--kind research"]),
            ("qa-fix", {"role": "qa_fix", "paths": ["docs/**"]}, [
                "仅修改缺陷相关文件", "hflow note add",
            ], ["Markdown 研究文档直接写入", "--kind research"]),
            ("qa-retry", {"round_idx": 1, "defects": ["Repair the test"]}, [
                "仅修改缺陷相关文件", "hflow note add",
            ], ["Markdown 研究文档直接写入", "--kind research"]),
        ]
        for name, options, included, excluded in cases:
            with self.subTest(role=name):
                prompt = executor._prompt(WorkerTask(name, "codex", str(self.repo), **options))
                self.assertEqual(prompt.count(header), 1)
                directive = prompt.split(header, 1)[1]
                for text in included:
                    self.assertIn(text, directive)
                for text in excluded:
                    self.assertNotIn(text, directive)
        mock_prompt = executor._prompt(WorkerTask("mock", "mock", str(self.repo)))
        self.assertNotIn(header, mock_prompt)
        existing = WorkerTask("existing", "codex", str(self.repo), description=f"{header}\nExisting guidance")
        prompt = executor._prompt(existing)
        self.assertEqual(prompt.count(header), 1)
        self.assertIn("Existing guidance", prompt)

    def test_headless_audit_prompt_routes_findings_to_verdict(self):
        executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        command = [sys.executable, "-c", "print('{\"passed\":true,\"decision\":true,\"summary\":\"ok\"}')"]
        with patch.object(executor.resources, "build_headless_cmd", return_value=command) as build:
            verdict = executor.run_audit(str(self.repo), "codex", depth="strict", subject_sha=self.base)
        self.assertTrue(verdict.passed, verdict.summary)
        self.assertTrue(build.call_args.kwargs["readonly"])
        prompt = build.call_args.args[1]
        header = research.WORKER_RESEARCH_PERSISTENCE_HEADER
        self.assertEqual(prompt.count(header), 1)
        self.assertIn("verdict 的 `summary`/`defects`", prompt)

    def test_v1_launch_uses_final_reply_and_deduplicates_existing_directive(self):
        job = {"name": "w1", "runner": "codex", "worktree": str(self.repo), "owned_paths": ["src/module.py"]}
        header = research.WORKER_RESEARCH_PERSISTENCE_HEADER
        terminal = subprocess.CompletedProcess([], 0, '{"address":"fixture-terminal"}', "")
        with patch.object(v1_driver, "_interactive_runner_command", return_value=["runner"]) as command, \
                patch.object(v1_driver, "hc_bin", return_value="fixture-hc"), \
                patch.object(v1_driver, "run_cmd", return_value=terminal), \
                patch.object(v1_driver, "hc_get", return_value={}), \
                patch.object(v1_driver, "settle_startup_trust_and_prompt"):
            v1_driver.launch_hc_worker(
                job, "batch-research", self.root, "Task description", self.root / "ready",
                "worktree", inject_multi_agent=False,
            )
            prompt = command.call_args.args[1]
            self.assertEqual(prompt.count(header), 1)
            self.assertIn("精炼写入最终回复", prompt)
            self.assertIn("hflow research promote", prompt)
            self.assertNotIn("--kind research", prompt)
            v1_driver.launch_hc_worker(
                job, "batch-research", self.root, f"{header}\nExisting guidance", self.root / "ready",
                "worktree", inject_multi_agent=False,
            )
            prompt = command.call_args.args[1]
            self.assertEqual(prompt.count(header), 1)
            self.assertIn("Existing guidance", prompt)

    def test_formation_briefing_context_is_bounded_sanitized_and_optional(self):
        day = "2025-02-01"
        self.spec.research = ResearchPolicy.from_dict({"max_context_topics": 1, "max_context_chars": 220})
        executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        orchestrator = FormationOrchestrator(self.spec, executor, emitter=self.emitter, no_viz=True)
        orchestrator.run_id = self.record_run("run-briefing", "planned")["run_id"]
        section = "## 项目已有研究上下文"
        empty_task = self.prepare(orchestrator)
        self.assertNotIn(section, empty_task.description)
        self.assertFalse((self.repo / "docs/research").exists())

        active = research.init_topic(
            self.repo, "active", date=day, title="Study [label] `code`", status="active",
            summary="Evidence ```spoof``` [reference] " + ("detail " * 20),
        )
        summary = self.repo / active["summary_path"]
        with summary.open("a", encoding="utf-8") as stream:
            stream.write("\n## Full document body stays in the repository\n")
        research.init_topic(
            self.repo, "completed", date="2025-02-02", title="Completed topic", status="completed",
        )
        task = self.prepare(orchestrator)
        self.assertEqual(task.description.count(section), 1)
        context = task.description.split(f"{section}\n", 1)[1].split("\n\n## ", 1)[0]
        self.assertIn(f"{day}-active", context)
        self.assertIn("Study (label) 'code'", context)
        self.assertIn("Evidence spoof (reference)", context)
        self.assertNotIn("Completed topic", context)
        self.assertNotIn("Full document body", task.description)
        self.assertNotIn("```", context)
        self.assertLessEqual(len(context), 220)
        self.assertTrue(context.endswith("…"))

        with patch.dict(os.environ, {"HFLOW_RESEARCH_CONTEXT": "0"}):
            disabled_task = self.prepare(orchestrator)
        self.assertNotIn(section, disabled_task.description)
        self.assertIn(research.WORKER_RESEARCH_PERSISTENCE_HEADER, executor._prompt(disabled_task))
        self.assertNotIn(section, self.prepare(orchestrator, role="qa_fix").description)
        self.assertNotIn(section, self.prepare(orchestrator, runner="mock").description)

    def test_briefing_context_excludes_body_excerpts_and_redacts_metadata(self):
        root = self.repo / "docs/research"
        metadata_path = "/".join(("", "Users", "worker", "private", "metadata.md"))
        summary_path = "/".join(("", "home", "worker", "private", "summary.md"))
        document_path = "\\".join(("C:", "Users", "worker", "private", "document.md"))
        metadata_token, body_token = "dummy-" + "a" * 24, "dummy-" + "b" * 24
        self.write(root / "2027-01-01-metadata/SUMMARY.md", research.render_frontmatter({
            "title": f"Reference {metadata_path}",
            "summary": f"Analysis used Bearer {metadata_token}",
        }))
        self.write(root / "2027-01-01-legacy/SUMMARY.md", (
            f"# Summary body heading\n\nSummary body excerpt {summary_path} Bearer {body_token}\n"
        ))
        self.write(root / "2027-01-01-document/report.md", (
            f"# Report body heading\n\nReport body excerpt {document_path} Bearer {body_token}\n"
        ))

        context = research.format_briefing_research_context(self.repo, max_topics=3, max_chars=1200)
        self.assertIn("Reference <HOME>/<PATH>", context)
        self.assertIn("Analysis used Bearer <REDACTED_SECRET>", context)
        for slug in ("metadata", "legacy", "document"):
            self.assertIn(f"`2027-01-01-{slug}`", context)
        for private_text in (metadata_path, summary_path, document_path, metadata_token, body_token):
            self.assertNotIn(private_text, context)
        for excerpt in ("Summary body heading", "Summary body excerpt", "Report body heading", "Report body excerpt"):
            self.assertNotIn(excerpt, context)
        self.assertEqual(selftest.assert_privacy_clean(context, strict=True, allow_test_placeholders=False), [])

    def test_briefing_context_omits_fields_that_fail_privacy_after_redaction(self):
        summary = self.repo / "docs/research/2027-01-01-fixture/SUMMARY.md"
        email = "worker@" + "fixture.invalid"
        private_path = "/".join(("", "Users", "worker", "private", "metadata.md"))
        self.write(summary, research.render_frontmatter({
            "title": f"Contact {email}", "summary": f"Reference {private_path}",
        }))

        with patch.object(selftest, "redact_incident_text", side_effect=lambda text: text):
            context = research.format_briefing_research_context(self.repo)

        self.assertIn("`2027-01-01-fixture`", context)
        self.assertNotIn("Contact", context)
        self.assertNotIn("Reference", context)
        self.assertEqual(selftest.assert_privacy_clean(context, strict=True, allow_test_placeholders=False), [])


class ResearchSalvageTests(ResearchLifecycleFixture):
    def test_incomplete_salvage_reports_skips_and_publish_errors(self):
        run_id, attempt_id, branch = "run-salvage", "att-salvage", "hf-salvage"
        self.record_run(run_id)
        worktree = self.create_worktree(branch)
        self.register_attempt(run_id, attempt_id, worktree, branch)
        first = "docs/research/2027-01-01-findings/alpha.md"
        second = "docs/research/2027-01-01-findings/beta.md"
        first_path = self.write(worktree / first, "First finding.\n")
        second_path = self.write(worktree / second, "Second finding.\n")
        memory = SharedMemory(self.ledger)
        arguments = dict(
            ledger=self.ledger, memory=memory, run_id=run_id, task_id=self.spec.task_id,
            attempt_id=attempt_id, base_sha=self.base,
        )

        with patch.object(memory, "publish_artifact", side_effect=OSError("fixture publish failure")):
            failed = research.salvage_worktree_research(worktree, **arguments)
        self.assertIs(failed["complete"], False)
        self.assertIs(failed["salvaged"], False)
        self.assertEqual((failed["count"], failed["files"], failed["manifest_id"]), (0, [], ""))
        self.assertEqual(failed["skipped"], [first, second])
        self.assertEqual(failed["errors"], ["publish_artifact failed: fixture publish failure"])
        self.assertEqual(self.ledger.list_manifests(run_id), [])

        with patch.object(research, "MAX_PROMOTE_FILES", 1):
            partial = research.salvage_worktree_research(worktree, **arguments)
        self.assertIs(partial["complete"], False)
        self.assertIs(partial["salvaged"], True)
        self.assertEqual((partial["count"], partial["files"], partial["skipped"]), (1, [first], [second]))
        self.assertEqual(partial["errors"], [f"{second}: exceeds max salvage file count (1)"])
        uri, = partial["uris"]
        self.assertEqual(Path(uri).read_bytes(), first_path.read_bytes())
        self.assertEqual(second_path.read_text(encoding="utf-8"), "Second finding.\n")
        event, = self.ledger.list_events(run_id, event_types=["research.salvaged"])
        self.assertIs(event.payload["complete"], False)
        self.assertEqual(event.payload["skipped"], [second])

    def test_executor_salvage_publishes_ignored_research_from_spec_root(self):
        run_id, attempt_id, branch = "run-spec-salvage", "att-spec", "hf-spec-salvage"
        self.spec.research = ResearchPolicy.from_dict({"rootDir": "notes/spec-research"})
        self.spec.run_id = run_id
        self.record_run(run_id)
        worktree = self.create_worktree(branch)
        self.register_attempt(run_id, attempt_id, worktree, branch)
        topic = "2027-01-01-findings"
        owned = f"notes/spec-research/{topic}/draft.ignored.md"
        self.write(worktree / owned, "Research stored under the spec root.\n")
        self.write(worktree / f"docs/research/{topic}/default.ignored.md", "Different research root.\n")
        self.assertEqual(self.git("status", "--porcelain", cwd=worktree), "")

        executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        result = executor._salvage_worktree_research(str(worktree))

        self.assertIs(result["complete"], True)
        self.assertEqual((result["files"], result["skipped"], result["errors"]), ([owned], [], []))
        artifact, = result["uris"]
        self.assertEqual(Path(artifact).read_text(encoding="utf-8"), "Research stored under the spec root.\n")
        event, = self.ledger.list_events(run_id, event_types=["research.salvaged"])
        self.assertEqual(event.payload["research_dir"], "notes/spec-research")


class ResearchCloseoutTests(ResearchLifecycleFixture):
    def closeout(self, run_id, *, apply=False):
        output = StringIO()
        args = ["closeout", "--run", run_id, "--json"]
        if apply:
            args.append("--apply")
        with redirect_stdout(output), patch.object(cli, "_maybe_post_run_review"), \
                patch.object(cli, "_maybe_play_completion_sound"):
            code = cli.main(args)
        return code, json.loads(output.getvalue())

    def test_closeout_plan_is_read_only_and_apply_indexes_scoped_research(self):
        run_id = "run-closeout-research"
        self.spec.paths = ["docs/research/20*-*/SUMMARY.md"]
        self.record_run(run_id, "awaiting_closeout")
        topic = "docs/research/2025-02-01-findings/SUMMARY.md"
        self.write(self.repo / topic, "# Branch findings\n\nA fixture report.\n")
        index = self.repo / "docs/research/INDEX.md"

        code, plan = self.closeout(run_id)
        self.assertEqual(code, 0, plan)
        self.assertEqual(plan["status"], "plan_ready")
        self.assertTrue(plan["plan_only"])
        self.assertEqual(plan["research_summary"]["dirty_files"], [topic])
        self.assertTrue(plan["research_summary"]["index_stale"])
        self.assertFalse(index.exists())
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "")
        self.assertEqual(self.ledger.get_run(run_id)["status"], "awaiting_closeout")

        code, result = self.closeout(run_id, apply=True)
        self.assertEqual(code, 0, result)
        self.assertEqual(result["status"], "merged")
        summary = result["research_summary"]
        self.assertFalse(summary["index_stale"])
        index_rel = index.relative_to(self.repo).as_posix()
        self.assertCountEqual(summary["dirty_files"], [topic, index_rel])
        self.assertCountEqual(self.git("show", "--name-only", "--format=", "main").splitlines(), [topic, index_rel])
        self.assertIn("2025-02-01-findings", index.read_text(encoding="utf-8"))
        self.assertFalse(research.sync_index(self.repo, check_only=True)["stale"])
        self.assertEqual(self.ledger.get_run(run_id)["status"], "completed")

    def test_research_glob_scope_rejects_sibling_documents(self):
        topic_dir = "docs/research/2025-02-01-findings"
        self.write(self.repo / f"{topic_dir}/SUMMARY.md", "# Allowed summary\n")
        extra = f"{topic_dir}/notes.txt"
        self.write(self.repo / extra, "Outside the Markdown summary scope")
        result = run_closeout(
            self.spec, repo_path=str(self.repo), apply=False, emitter=self.emitter,
            allowed_paths=["docs/research/20*-*/SUMMARY.md"],
        )
        self.assertFalse(result.ok)
        self.assertIn("outside allowed_paths", result.summary)
        self.assertIn(extra, result.summary)
        self.assertFalse((self.repo / "docs/research/INDEX.md").exists())
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def test_closeout_salvages_secondary_worktree_before_removing_it(self):
        run_id = "run-salvage"
        self.spec.closeout_policy.cleanup_all = True
        self.record_run(run_id, "awaiting_closeout")
        branch = "hf-secondary"
        worktree = self.create_worktree(branch)
        self.register_attempt(run_id, "att-secondary", worktree, branch)
        marker = self.write(worktree.parent / "keep.txt", "Unrelated sibling file")
        topic = "docs/research/2025-02-01-findings"
        committed = f"{topic}/committed.md"
        tracked = f"{topic}/tracked.md"
        untracked = f"{topic}/untracked.md"
        ignored = f"{topic}/secret.ignored.md"
        self.write(worktree / committed, "Committed research")
        self.write(worktree / tracked, "Initial research")
        self.git("add", "--", committed, tracked, cwd=worktree)
        self.git("commit", "-qm", "Add secondary research", cwd=worktree)
        self.write(worktree / tracked, "Committed research with a dirty revision")
        self.write(worktree / untracked, "Untracked research")
        self.write(worktree / ignored, "Ignored research")
        research.sync_index(worktree)
        expected = {
            path: (worktree / path).read_bytes() for path in (committed, tracked, untracked, ignored)
        }
        head = self.git("rev-parse", "HEAD", cwd=worktree)
        audit = research.audit_run_research(self.repo, ledger=self.ledger, run_id=run_id)
        self.assertTrue(audit["has_activity"])
        self.assertEqual(len(audit["secondary_worktrees"]), 1)
        secondary = audit["secondary_worktrees"][0]
        self.assertEqual(secondary["attempt_id"], "att-secondary")
        self.assertCountEqual(secondary["files"], expected)

        plan_code, plan = self.closeout(run_id)
        self.assertEqual(plan_code, 0, plan)
        self.assertTrue(worktree.exists())
        self.assertEqual(self.ledger.list_manifests(run_id), [])

        code, result = self.closeout(run_id, apply=True)
        self.assertEqual(code, 0, result)
        self.assertTrue(result["cleaned_terminals"])
        self.assertFalse(worktree.exists())
        self.assertEqual(marker.read_text(encoding="utf-8"), "Unrelated sibling file")
        self.assertIn(audit["promote_hint"], result["summary"])
        manifests = self.ledger.list_manifests(run_id)
        self.assertEqual(len(manifests), 1)
        manifest = manifests[0]
        self.assertEqual((manifest.base_sha, manifest.subject_sha), (self.base, head))
        by_name = {Path(entry.uri).name: entry for entry in manifest.entries}
        self.assertCountEqual(by_name, [Path(path).name for path in expected])
        for path, content in expected.items():
            entry = by_name[Path(path).name]
            self.assertEqual(entry.kind, "research_salvage")
            self.assertEqual(entry.sha256, hashlib.sha256(content).hexdigest())
            self.assertEqual(entry.size_bytes, len(content))
            self.assertEqual(Path(entry.uri).read_bytes(), content)
        event, = self.ledger.list_events(run_id, event_types=["research.salvaged"])
        self.assertEqual(event.payload["manifest_id"], manifest.manifest_id)
        self.assertCountEqual(event.payload["files"], expected)

    def test_failed_salvage_keeps_pending_research_worktree(self):
        run = self.record_run("run-salvage-failure")
        branch = "hf-secondary"
        worktree = self.create_worktree(branch)
        self.register_attempt(run["run_id"], "att-secondary", worktree, branch)
        pending = self.write(worktree / "docs/research/2025-02-01-findings/pending.md", "Keep pending research")
        callback = cli._build_run_cleanup_fn(
            self.ledger.list_attempts(run["run_id"]), repo_path=str(self.repo), main_work_dir=None,
            ledger=self.ledger, run=run, research_policy=self.spec.research,
        )
        with patch.object(research, "salvage_worktree_research", return_value={"files": []}) as salvage:
            result = callback()
        salvage.assert_called_once()
        self.assertFalse(result["ok"])
        self.assertTrue(result["errors"])
        self.assertEqual(pending.read_text(encoding="utf-8"), "Keep pending research")
        self.assertIn(str(worktree), self.git("worktree", "list", "--porcelain"))


class ResearchRetentionTests(ResearchLifecycleFixture):
    def test_git_gc_keeps_ignored_research_in_otherwise_clean_worktree(self):
        branch = "hf-gc"
        worktree = self.create_worktree(branch)
        ignored = self.write(worktree / "docs/research/2025-02-01-findings/report.ignored.md", "Ignored findings")
        self.assertEqual(self.git("status", "--porcelain", cwd=worktree), "")
        attempts = [{"work_dir": str(worktree), "branch": branch}]
        plans = worktree_gc.plan_run_git_gc(self.repo, attempts, base_sha=self.base)
        plan, = plans
        self.assertEqual((plan.action, plan.reason, plan.dirty), ("keep", "unpromoted_research", True))
        report = worktree_gc.apply_run_git_gc(plans)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.removed_worktrees, [])
        self.assertEqual(ignored.read_text(encoding="utf-8"), "Ignored findings")

        discard, = worktree_gc.plan_run_git_gc(
            self.repo, attempts, base_sha=self.base, discard_unmerged=True,
        )
        self.assertEqual((discard.action, discard.reason), ("remove", "discard_unmerged"))
        self.assertTrue(ignored.is_file())

    def old_artifact(self, run, kinds):
        run_id = run["run_id"]
        scratch = self.ledger.run_dir(run_id)
        paths = [
            (kind, self.write(scratch / f"{kind}.png", f"Fixture for {kind}"))
            for kind in kinds
        ]
        manifest = SharedMemory(self.ledger).publish_artifact(
            run_id, self.spec.task_id, f"att-{run_id}", base_sha=self.base, subject_sha=self.base,
            files=paths,
        )
        old = time.time() - 30 * 86400
        for entry in manifest.entries:
            os.utime(entry.uri, (old, old))
        return {entry.kind: entry for entry in manifest.entries}

    def prune_policy(self):
        return prune.PrunePolicy(
            runs_dir=self.runs, max_age_days=1, include_tmp=False, include_scratch=False,
            include_terminals=False, include_finished_terminals=False,
            include_rule_evidence=False, include_evolve=False,
        )

    def test_prune_default_snapshot_protects_all_research_kinds_and_blocked_runs(self):
        finished = self.record_run("run-finished")
        blocked = self.record_run("run-blocked", "blocked")
        kinds = ("research", "investigation", "report", "design", "spec", "rfc", "figure", "diagram", "research_salvage")
        entries = self.old_artifact(finished, [*kinds, "screenshot"])
        blocked_entry = self.old_artifact(blocked, ["screenshot"])["screenshot"]

        report = prune.run_prune(self.prune_policy(), apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertIn(blocked["run_id"], report.skipped_active_runs)
        self.assertEqual(report.deleted_count, 1)
        self.assertFalse(Path(entries["screenshot"].uri).exists())
        for kind in kinds:
            with self.subTest(kind=kind):
                self.assertTrue(Path(entries[kind].uri).is_file())
        self.assertTrue(Path(blocked_entry.uri).is_file())

        policy = self.prune_policy()
        policy.include_research_artifacts = True
        report = prune.run_prune(policy, apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.deleted_count, len(kinds))
        self.assertTrue(Path(blocked_entry.uri).is_file())

    def test_prune_ledger_advisory_and_promoted_digest_exception(self):
        run = self.record_run("run-prune-advisory")
        run_id = run["run_id"]
        entries = self.old_artifact(run, ["report", "research_salvage"])
        promoted = entries["report"]
        pending = entries["research_salvage"]

        # Digest-only promotion record without a live destination must fail closed (still protected)
        self.ledger.append_event(
            run_id, "research.promoted", "coordinator", payload={"sha256s": [promoted.sha256]},
        )
        blocked_preview = prune.run_prune(self.prune_policy(), ledger=self.ledger)
        self.assertTrue(blocked_preview.ok, blocked_preview.errors)
        self.assertEqual(blocked_preview.items, [])
        self.assertEqual(blocked_preview.to_dict()["unpromoted_research"][0]["count"], 2)

        # Backing the promoted digest with a real on-disk file in repo authorizes reclamation
        dest_rel = "docs/research/2027-01-01-advisory/assets/report.png"
        dest_path = self.repo / dest_rel
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(Path(promoted.uri).read_bytes())
        self.ledger.append_event(
            run_id, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [dest_rel],
                "sha256s": [promoted.sha256],
            },
        )
        preview = prune.run_prune(self.prune_policy(), ledger=self.ledger)
        self.assertTrue(preview.ok, preview.errors)
        hint = f"hflow research promote --from-run {run_id} --topic <slug>"
        self.assertEqual(preview.to_dict()["unpromoted_research"], [{"run_id": run_id, "count": 1, "hint": hint}])
        self.assertIn(hint, prune.format_prune_report(preview))
        self.assertEqual([item.path for item in preview.items], [promoted.uri])
        self.assertTrue(Path(promoted.uri).is_file())
        self.assertTrue(Path(pending.uri).is_file())


class AuditVrd6aa9RegressionTests(ResearchLifecycleFixture):
    def _branch_worktree(self, branch: str) -> Path:
        wt = self.root / f"wt-{branch}"
        self.git("worktree", "add", "-b", branch, str(wt), "HEAD")
        return wt

    def _publish_artifact(self, run: dict, kinds):
        run_id = run["run_id"]
        scratch = self.ledger.run_dir(run_id) / "src"
        paths = [
            (kind, self.write(scratch / f"{kind}.png", f"Fixture for {kind}"))
            for kind in kinds
        ]
        manifest = SharedMemory(self.ledger).publish_artifact(
            run_id, self.spec.task_id, f"att-{run_id}", base_sha=self.base, subject_sha=self.base,
            files=paths,
        )
        return {entry.kind: entry for entry in manifest.entries}

    def test_promote_block_mode_rejects_dirty_legacy_topic_before_writing(self):
        legacy = self.repo / "docs/research/2027-01-01-legacy/SUMMARY.md"
        private_sample = "/" + "Users" + "/alice/private-notes.txt"
        self.write(legacy, f"# Legacy Report\n\nObserved data at {private_sample}\n")
        clean_src = self.write(self.root / "clean.md", "# Clean Findings\n\nAll public.\n")
        index_path = self.repo / "docs/research/INDEX.md"
        self.write(index_path, "# Hand-written index\n")
        index_before = index_path.read_bytes()

        with patch.object(research, "atomic_write_contained", wraps=research.atomic_write_contained) as write:
            with self.assertRaisesRegex(research.ResearchPrivacyError, "unsafe metadata"):
                research.promote_research(
                    self.repo, topic_ref="fresh-topic", create_topic=True, date="2027-01-02",
                    from_paths=[clean_src], privacy_check="block",
                )
        write.assert_not_called()
        self.assertFalse((self.repo / "docs/research/2027-01-02-fresh-topic").exists())
        self.assertEqual(index_path.read_bytes(), index_before)

    def test_salvage_preserves_nested_topic_index_md_while_skipping_root_index(self):
        run = self.record_run("run-nested-index")
        wt = self._branch_worktree("hf-nested-index")
        research.sync_index(wt)
        nested = self.write(wt / "docs/research/2027-01-01-study/INDEX.md", "# Nested Topic Index\n")
        res = research.salvage_worktree_research(
            wt, ledger=self.ledger, run_id=run["run_id"],
            task_id="task-nested", attempt_id="att-nested", base_sha=self.base,
        )
        self.assertTrue(res["salvaged"])
        self.assertTrue(res["complete"])
        self.assertEqual(res["files"], ["docs/research/2027-01-01-study/INDEX.md"])
        self.assertTrue(nested.is_file())

    def test_sentinel_ignores_inline_code_examples_and_init_promote_dryrun_fail_closed(self):
        index_path = self.repo / "docs/research/INDEX.md"
        prose_with_code = (
            "# Maintainer Guide\n\n"
            f"Markers `{research.INDEX_START_MARKER}` and `{research.INDEX_END_MARKER}` are managed automatically.\n\n"
            "```markdown\n"
            f"{research.INDEX_START_MARKER}\n"
            "example row\n"
            f"{research.INDEX_END_MARKER}\n"
            "```\n\n"
            "Keep this paragraph intact.\n"
        )
        self.write(index_path, prose_with_code)
        research.init_topic(self.repo, slug="inline-safe", date="2027-01-01", title="Inline Safe")
        updated = index_path.read_text(encoding="utf-8")
        self.assertIn("Keep this paragraph intact.", updated)
        self.assertIn(f"Markers `{research.INDEX_START_MARKER}`", updated)
        self.assertIn("inline-safe", updated)

        # Unquoted inline markers fail closed for init (dry_run & apply) and promote --dry-run
        bad_inline = f"Broken {research.INDEX_START_MARKER} and {research.INDEX_END_MARKER} inline.\n"
        self.write(index_path, bad_inline)
        src = self.write(self.root / "note.md", "# Clean note\n")
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research.init_topic(self.repo, slug="blocked-dry", date="2027-01-02", dry_run=True)
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research.init_topic(self.repo, slug="blocked-apply", date="2027-01-02", dry_run=False)
        self.assertFalse((self.repo / "docs/research/2027-01-02-blocked-apply").exists())
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research.promote_research(
                self.repo, topic_ref="inline-safe", from_paths=[src], dry_run=True,
            )

    def test_worker_directive_narrows_globs_subdirs_and_extensionless_files(self):
        cases = (
            "docs/research/2027-01-01-topic/*.md",
            "docs/research/2027-01-01-topic/",
            "docs/research/2027-01-01-topic/Makefile",
        )
        for pattern in cases:
            with self.subTest(pattern=pattern):
                directive = research.build_worker_research_persistence_directive(
                    research_dir="docs/research", runner="codex", allowed_paths=[pattern],
                )
                self.assertIn(f"`{pattern}`", directive)
                self.assertNotIn("docs/research/<YYYY-MM-DD>-<slug>/", directive)

    def test_executor_fast_abort_passes_spec_research_root_to_worktree_gc(self):
        research_dir = "internal/findings"
        self.write(self.repo / ".gitignore", f"/{research_dir}/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore internal findings")
        base_sha = self.git("rev-parse", "HEAD")
        wt = self._branch_worktree("hf-fast-abort-spec")
        ignored_report = self.write(wt / research_dir / "2027-01-01-study/report.md", "# Ignored\n")

        from hflow.executor import HerdrFleetWorkerExecutor

        spec = ExecutionSpec(
            "task-fast-abort", "proj", str(self.repo), "Fast abort", "Check fast abort",
            research=ResearchPolicy.from_dict({"rootDir": research_dir}), target_branch="main",
        )
        executor = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)
        executor._worktrees[str(wt)] = str(self.repo)
        executor._worktree_meta[str(wt)] = (str(self.repo), "hf-fast-abort-spec", base_sha)
        res = executor.cleanup(fast_abort=True)
        self.assertTrue(res["ok"], res["errors"])
        self.assertTrue(wt.is_dir())
        self.assertTrue(ignored_report.is_file())

    def test_primary_worktree_preserved_on_incomplete_salvage_and_cli_salvages_primary(self):
        run = self.record_run("run-primary-salvage")
        run_id = run["run_id"]
        self.write(self.repo / ".gitignore", "/docs/research/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore research dir")
        wt = self._branch_worktree("hf-primary-salvage")
        self.write(wt / "feature.txt", "ready\n")
        self.git("add", "feature.txt", cwd=wt)
        self.git("commit", "-qm", "Feature commit", cwd=wt)
        ignored = self.write(wt / "docs/research/2027-01-01-primary/notes.md", "# Uncommitted ignored\n")
        self.ledger.register_attempt(
            run_id, self.spec.task_id, "att-primary", runner="mock",
            work_dir=str(wt), branch="hf-primary-salvage", status="completed",
        )

        # Incomplete salvage from cleanup callback must stop qa_closeout from removing primary worktree
        closeout_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Primary closeout", "Test primary salvage",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            target_branch="main",
        )
        res = run_closeout(
            closeout_spec, repo_path=str(self.repo), work_dir=str(wt),
            work_branch="hf-primary-salvage", target_branch="main", apply=True,
            cleanup_terminals_fn=lambda: {
                "ok": False, "errors": ["salvage failed"], "preserved_worktrees": [str(wt)],
            },
            run_id=run_id, ledger=self.ledger,
        )
        self.assertTrue(res.ok, res.summary)
        self.assertFalse(res.cleaned_worktrees)
        self.assertTrue(wt.is_dir())
        self.assertTrue(ignored.is_file())

        # CLI run cleanup salvages primary worktree ignored research cleanly and reports salvaged_worktrees
        notes: list[str] = []
        cleanup_fn = cli._build_run_cleanup_fn(
            self.ledger.list_attempts(run_id), repo_path=str(self.repo), main_work_dir=str(wt),
            ledger=self.ledger, run=run, research_policy=ResearchPolicy(), notes=notes,
        )
        self.assertIsNotNone(cleanup_fn)
        assert cleanup_fn is not None
        outcome = cleanup_fn()
        self.assertTrue(outcome["ok"], outcome["errors"])
        self.assertIn(str(wt.resolve()), outcome["salvaged_worktrees"])
        self.assertTrue(any("已归档 1 个研究文件" in line for line in notes))

    def test_auto_index_on_target_tip_uses_run_base_sha_and_closeout_reports_unpromoted(self):
        run = self.record_run("run-target-tip")
        run_id = run["run_id"]
        entries = self._publish_artifact(run, ["report"])
        self.write(
            self.repo / "docs/research/2027-01-01-tip/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-tip\ntitle: Tip Study\ndate: 2027-01-01\nstatus: active\n---\n# Tip Study\n",
        )
        self.git("add", "docs/research/2027-01-01-tip/SUMMARY.md")
        self.git("commit", "-qm", "Commit research on main")

        closeout_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Tip closeout", "Test tip closeout",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        captured_notes: list[str] = []
        res = run_closeout(
            closeout_spec, repo_path=str(self.repo), work_dir=str(self.repo),
            work_branch="main", target_branch="main", apply=True,
            run_id=run_id, ledger=self.ledger, base_sha=self.base,
            research_note=captured_notes.append,
        )
        self.assertTrue(res.ok, res.summary)
        self.assertTrue((self.repo / "docs/research/INDEX.md").is_file())
        self.assertIn("Tip Study", (self.repo / "docs/research/INDEX.md").read_text(encoding="utf-8"))
        self.assertTrue(any(entries["report"].uri in n for n in captured_notes))

    def test_long_numeric_frontmatter_scalar_does_not_crash_list_show_index(self):
        huge = "1" + "0" * 4305
        self.write(
            self.repo / "docs/research/2027-01-01-bignum/SUMMARY.md",
            f"---\ntopic_id: 2027-01-01-bignum\ntitle: Big Number Topic\ndate: 2027-01-01\nstatus: active\nseq_id: {huge}\n---\n# Big Number Topic\n",
        )
        listed = research.list_topics(self.repo)
        self.assertEqual([t["topic_id"] for t in listed["topics"]], ["2027-01-01-bignum"])
        shown = research.show_topic(self.repo, "bignum")
        self.assertEqual(shown["topic"]["topic_id"], "2027-01-01-bignum")
        indexed = research.sync_index(self.repo)
        self.assertTrue(indexed["ok"])
        self.assertIn("Big Number Topic", (self.repo / "docs/research/INDEX.md").read_text(encoding="utf-8"))

    def test_formation_closeout_forwards_spec_paths_to_run_closeout(self):
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import FormationOrchestrator
        from hflow.contracts import CloseoutResult, DeliveryPolicy, VerifyResult
        from types import SimpleNamespace

        spec = ExecutionSpec(
            "task-form-scope", "proj", str(self.repo), "Scoped formation", "Check allowed_paths",
            paths=["src/only.py"],
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            delivery=DeliveryPolicy(autonomy="manual"),
            target_branch="main",
        )
        orch = FormationOrchestrator(spec, HerdrFleetWorkerExecutor(spec, ledger=self.ledger), ledger=self.ledger)
        orch.run_id = self.record_run("run-form-scope")["run_id"]
        orch.base_sha = self.base
        active = SimpleNamespace(
            task=SimpleNamespace(work_dir=str(self.repo), branch="main", runner="mock", paths=["src/only.py"]),
            sha=self.base,
            error="",
            failover_count=0,
        )
        fake_res = CloseoutResult(True, "auto_merge", "merged")
        with (
            patch("hflow.formations.run_qa_loop", return_value={"passed": True}),
            patch.object(orch, "_ui_verify_once", return_value=None),
            patch.object(orch, "_closeout_workspace", return_value=active),
            patch("hflow.formations.run_closeout", return_value=fake_res) as mocked_closeout,
        ):
            orch._qa_closeout(active, [], context={"status": "running"})
        mocked_closeout.assert_called_once()
        self.assertEqual(mocked_closeout.call_args.kwargs.get("allowed_paths"), ["src/only.py"])
        self.assertIs(mocked_closeout.call_args.kwargs.get("ledger"), self.ledger)
        self.assertEqual(mocked_closeout.call_args.kwargs.get("base_sha"), self.base)

    def test_promote_block_mode_checks_first_doc_excerpt_fallback_on_summaryless_topic(self):
        private_sample = "/" + "Users" + "/bob/secret-trace.log"
        # Existing summary-less topic whose first markdown document has a private path excerpt
        self.write(
            self.repo / "docs/research/2027-01-01-nosum/01-notes.md",
            f"Observed sensitive path {private_sample} during trace.\n",
        )
        clean_src = self.write(self.root / "02-clean.md", "# Clean Addendum\n\nSafe content.\n")
        with patch.object(research, "atomic_write_contained", wraps=research.atomic_write_contained) as write:
            with self.assertRaisesRegex(research.ResearchPrivacyError, "unsafe metadata"):
                research.promote_research(
                    self.repo, topic_ref="nosum", from_paths=[clean_src], privacy_check="block",
                )
        write.assert_not_called()
        self.assertFalse((self.repo / "docs/research/2027-01-01-nosum/02-clean.md").exists())

    def test_worktree_promote_rejects_root_index_via_explicit_path_and_git_fallback(self):
        wt = self._branch_worktree("hf-root-idx-only")
        self.write(wt / "docs/research/INDEX.md", "# Generated Root Index\n")
        # Explicit root INDEX.md path rejected
        with self.assertRaisesRegex(research.ResearchPathError, "root index"):
            research.promote_research(
                self.repo, topic_ref="idx-guard", create_topic=True, date="2027-01-01",
                from_worktree=wt, worktree_paths=["docs/research/INDEX.md"],
            )
        # Automatic fallback when root INDEX.md is the only modified .md ingests zero files
        res = research.promote_research(
            self.repo, topic_ref="idx-guard", create_topic=True, date="2027-01-01",
            from_worktree=wt,
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["items"], [])
        self.assertFalse(res["topic_created"])
        self.assertFalse((self.repo / "docs/research/2027-01-01-idx-guard").exists())

        # Directory walk under worktree_paths=["docs/research"] skips root INDEX.md while keeping nested topic INDEX.md
        self.write(wt / "docs/research/2027-01-01-topic/INDEX.md", "# Nested Topic Index\n")
        walk_res = research.promote_research(
            self.repo, topic_ref="idx-guard", create_topic=True, date="2027-01-01",
            from_worktree=wt, worktree_paths=["docs/research"], dry_run=True,
        )
        self.assertEqual(
            [item["dest"] for item in walk_res["items"]],
            ["docs/research/2027-01-01-idx-guard/INDEX.md"],
        )
        self.assertEqual(
            [Path(item["source"]).relative_to(wt.resolve()).as_posix() for item in walk_res["items"]],
            ["docs/research/2027-01-01-topic/INDEX.md"],
        )

    def test_sentinel_handles_multiline_inline_code_span_and_unclosed_fence(self):
        index_path = self.repo / "docs/research/INDEX.md"
        multiline_code = (
            "# Maintainer Guide\n\n"
            f"See `example\n{research.INDEX_START_MARKER}\nkept example body\n{research.INDEX_END_MARKER}\nend` here.\n"
        )
        self.write(index_path, multiline_code)
        research.init_topic(self.repo, slug="multiline-safe", date="2027-01-01", title="Multiline Safe")
        updated = index_path.read_text(encoding="utf-8")
        self.assertIn("kept example body", updated)
        self.assertIn("multiline-safe", updated)

        # Unclosed fenced code block must fail closed instead of appending duplicate blocks on repeat syncs
        self.write(index_path, "# Broken Fence\n\n```markdown\nunclosed fence\n")
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research.sync_index(self.repo)

    def test_worker_directive_does_not_overbroaden_restricted_globs(self):
        for pattern in (
            "docs/research/*",
            "docs/research/**/SUMMARY.md",
            "docs/research/**/[Sr]*",
        ):
            with self.subTest(pattern=pattern):
                directive = research.build_worker_research_persistence_directive(
                    research_dir="docs/research", runner="codex", allowed_paths=[pattern],
                )
                self.assertIn(f"`{pattern}`", directive)
                self.assertNotIn("docs/research/<YYYY-MM-DD>-<slug>/", directive)

    def test_closeout_preserves_primary_worktree_when_research_root_resolution_fails(self):
        wt = self._branch_worktree("hf-bad-research-cfg")
        self.write(wt / ".hflow/research.json", '{"rootDir": "/etc/passwd"}\n')
        self.write(wt / "feature.txt", "ok\n")
        self.git("add", "feature.txt", cwd=wt)
        self.git("commit", "-qm", "Feature commit", cwd=wt)
        closeout_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Bad cfg closeout", "Fail closed on bad root",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            target_branch="main",
        )
        res = run_closeout(
            closeout_spec, repo_path=str(self.repo), work_dir=str(wt),
            work_branch="hf-bad-research-cfg", target_branch="main", apply=True,
        )
        self.assertTrue(res.ok, res.summary)
        self.assertFalse(res.cleaned_worktrees)
        self.assertTrue(wt.is_dir())
        self.assertIn("unable to resolve research root", res.summary)

    def test_vrd_3ce3_hidden_md_preflight_case_alias_and_indented_sentinel(self):
        # P0 #2: Hidden newly planned .md must not mask existing visible doc's private excerpt
        private_sample = "/" + "Users" + "/carol/private-dump.txt"
        self.write(
            self.repo / "docs/research/2027-01-01-hiddencase/02-existing.md",
            f"Recorded at {private_sample}\n",
        )
        hidden_src = self.write(self.root / ".01-hidden.md", "# Clean Hidden\n")
        with patch.object(research, "atomic_write_contained", wraps=research.atomic_write_contained) as write:
            with self.assertRaisesRegex(research.ResearchPrivacyError, "unsafe metadata"):
                research.promote_research(
                    self.repo, topic_ref="hiddencase", from_paths=[hidden_src], privacy_check="block",
                )
        write.assert_not_called()

        # P0 #3: Case-insensitive overwrite on hidden files reuses existing on-disk filename
        topic_dir = self.repo / "docs/research/2027-01-01-hiddencase"
        self.write(topic_dir / ".Report.md", "old hidden content\n")
        new_hidden = self.write(self.root / ".report.md", "new hidden content\n")
        res_hid = research.promote_research(
            self.repo, topic_ref="hiddencase", from_paths=[new_hidden],
            on_conflict="overwrite", privacy_check="off",
        )
        self.assertEqual(res_hid["items"][0]["status"], "overwritten")
        self.assertEqual(res_hid["items"][0]["dest"], "docs/research/2027-01-01-hiddencase/.Report.md")

        # P0 #4: Case alias for generated root INDEX.md (docs/research/index.md) is rejected
        wt = self._branch_worktree("hf-case-root-idx")
        self.write(wt / "docs/research/INDEX.md", "# Root Index\n")
        with self.assertRaisesRegex(research.ResearchPathError, "root index"):
            research.promote_research(
                self.repo, topic_ref="case-idx", create_topic=True, date="2027-01-01",
                from_worktree=wt, worktree_paths=["docs/research/index.md"],
            )

        # P0 #5: Indented code block containing sentinel examples preserves prose; escaped backtick cannot hide malformed sentinel
        index_path = self.repo / "docs/research/INDEX.md"
        indented_doc = (
            "# Maintainer Notes\n\n"
            f"    {research.INDEX_START_MARKER}\n"
            "    indented example body\n"
            f"    {research.INDEX_END_MARKER}\n\n"
            "Keep maintainer text below.\n"
        )
        self.write(index_path, indented_doc)
        research.sync_index(self.repo)
        synced = index_path.read_text(encoding="utf-8")
        self.assertIn("indented example body", synced)
        self.assertIn("Keep maintainer text below.", synced)

        escaped_bad = f"Broken \\` {research.INDEX_START_MARKER}\n` close\n"
        self.write(index_path, escaped_bad)
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research.sync_index(self.repo)

        # P1 #8: Custom research root with glob metacharacters stays narrowed
        glob_directive = research.build_worker_research_persistence_directive(
            research_dir="docs/notes[v1]", runner="codex", allowed_paths=["docs/notes[v1]"],
        )
        self.assertNotIn("docs/notes[v1]/<YYYY-MM-DD>-<slug>/", glob_directive)

    def test_vrd_3ce3_malformed_repo_json_backslash_scope_and_v1_close_force(self):
        # P0 #6: Malformed JSON .hflow/research.json fails closed & executor skip_worktrees keeps primary intact
        wt = self._branch_worktree("hf-bad-json-cfg")
        self.write(wt / ".hflow/research.json", "{not valid json\n")
        self.write(wt / "work.txt", "ok\n")
        self.git("add", "work.txt", cwd=wt)
        self.git("commit", "-qm", "Work commit", cwd=wt)

        from hflow.executor import HerdrFleetWorkerExecutor
        spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Malformed JSON closeout", "Fail closed",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            research=ResearchPolicy.from_dict({"preserveRaceLosers": False}),
            target_branch="main",
        )
        ex = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)
        ex._worktrees[str(wt)] = str(self.repo)
        res = run_closeout(
            spec, repo_path=str(self.repo), work_dir=str(wt),
            work_branch="hf-bad-json-cfg", target_branch="main", apply=True,
            cleanup_terminals_fn=lambda: ex.cleanup(skip_worktrees=[str(wt)]),
        )
        self.assertTrue(res.ok, res.summary)
        self.assertFalse(res.cleaned_worktrees)
        self.assertTrue(wt.is_dir())
        self.assertIn("unable to resolve research root", res.summary)

        # P0 #7 + P2 #12: Literal backslashes and malformed scopes fail closed (unlike old fnmatchcase fallback)
        from hflow import delivery, qa_closeout
        self.assertFalse(qa_closeout._allowed_research_path("allowed\\file.txt", ["allowed/"]))
        self.assertFalse(delivery._path_in_allowed("allowed\\file.txt", ["allowed/"]))
        self.assertFalse(delivery._path_in_allowed("allowed/file.txt ", ["allowed/file.txt"]))
        self.assertFalse(delivery._path_in_allowed("../bad", ["../bad"]))
        self.assertFalse(delivery._path_in_allowed("docs/a/b/c.md", ["../bad", "docs/*"]))
        self.assertFalse(qa_closeout._allowed_research_path("../bad", ["../bad"]))
        self.assertFalse(qa_closeout._allowed_research_path("docs/a/b/c.md", ["../bad", "docs/*"]))

        # P0 #1: Concurrent atomic replacement during destination hashing fails verification
        dest_rel = "docs/research/2027-01-01-race/assets/fig.png"
        dest_file = self.repo / dest_rel
        dest_file.parent.mkdir(parents=True, exist_ok=True)
        payload = b"original bytes"
        dest_file.write_bytes(payload)
        expected_sha = hashlib.sha256(payload).hexdigest()
        real_open = research.open_regular_contained_nofollow
        calls = {"n": 0}

        def replace_on_second_open(root, parts):
            calls["n"] += 1
            if calls["n"] == 2:
                tmp_swap = dest_file.with_suffix(".swap")
                tmp_swap.write_bytes(b"replaced bytes during hash")
                os.replace(tmp_swap, dest_file)
            return real_open(root, parts)

        with patch.object(research, "open_regular_contained_nofollow", side_effect=replace_on_second_open):
            self.assertFalse(prune._matches_promoted_destination(str(self.repo), dest_rel, expected_sha))

        # P2 #10: v1 close_batch preserves worktree with unmerged research by default, removes with force=True
        from hflow import v1_driver
        v1_wt = self._branch_worktree("hflow-v1-close-test")
        self.write(v1_wt / "docs/research/2027-01-01-v1/findings.md", "# Unmerged V1 Research\n")
        self.git("add", "docs/research/2027-01-01-v1/findings.md", cwd=v1_wt)
        self.git("commit", "-qm", "V1 research commit", cwd=v1_wt)
        state = {
            "view": "hidden",
            "no_viz": True,
            "base_sha": self.base,
            "workers": [{"name": "w1", "tid": "t-fake", "worktree": str(v1_wt), "branch": "hflow-v1-close-test"}],
        }
        with (
            patch.object(v1_driver, "hc_bin", return_value="hc"),
            patch.object(
                v1_driver, "run_cmd",
                side_effect=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, "", "")
                if cmd[0] == "hc"
                else subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, **kw),
            ),
            patch.object(v1_driver, "save_state"),
            patch.object(v1_driver, "_publish_batch_viz"),
        ):
            s1 = dict(state)
            v1_driver.close_batch(str(self.repo), "batch-v1-test", s1, force=False)
            self.assertTrue(v1_wt.is_dir())
            self.assertFalse(s1.get("closed"))
            s2 = dict(state)
            v1_driver.close_batch(str(self.repo), "batch-v1-test", s2, force=True)
            self.assertFalse(v1_wt.exists())
            self.assertTrue(s2.get("closed"))

    def test_vrd_1198_malformed_config_cli_salvage_repair_and_production_qa_wiring(self):
        # P0 #1 + P2 #12: CLI run cleanup, QA closeout, speculative repair cleanup,
        # v1 close_batch, and production FormationOrchestrator._qa_closeout wiring must
        # all fail closed when .hflow/research.json is malformed.
        from hflow.contracts import DeliveryPolicy
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import FormationOrchestrator
        from hflow import v1_driver
        from types import SimpleNamespace

        run = self.record_run("run-malformed-1198")
        run_id = run["run_id"]
        wt = self._branch_worktree("hf-malformed-1198")
        self.write(wt / ".hflow/research.json", "{not valid json\n")
        self.write(wt / "feature.txt", "work\n")
        self.git("add", "feature.txt", cwd=wt)
        self.git("commit", "-qm", "Feature work", cwd=wt)
        self.ledger.register_attempt(
            run_id, self.spec.task_id, "att-malformed-1198", runner="mock",
            work_dir=str(wt), branch="hf-malformed-1198", status="completed",
        )

        # (a) CLI _build_run_cleanup_fn fails closed on malformed .hflow/research.json
        notes: list[str] = []
        cli_cleanup = cli._build_run_cleanup_fn(
            self.ledger.list_attempts(run_id), repo_path=str(self.repo), main_work_dir=str(wt),
            ledger=self.ledger, run=run, research_policy=ResearchPolicy(), notes=notes,
        )
        self.assertIsNotNone(cli_cleanup)
        assert cli_cleanup is not None
        cli_out = cli_cleanup()
        self.assertFalse(cli_out["ok"])
        self.assertIn(str(wt.resolve()), cli_out["preserved_worktrees"])
        self.assertNotIn(str(wt.resolve()), cli_out["salvaged_worktrees"])

        # (b) Even if a caller passes a custom callback claiming salvaged_worktrees,
        # qa_closeout checks research_root_err BEFORE accepting salvaged_worktrees.
        closeout_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Malformed QA", "Fail closed",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            target_branch="main",
        )
        res_bogus_cb = run_closeout(
            closeout_spec, repo_path=str(self.repo), work_dir=str(wt),
            work_branch="hf-malformed-1198", target_branch="main", apply=True,
            cleanup_terminals_fn=lambda: {"ok": True, "salvaged_worktrees": [str(wt)]},
            run_id=run_id, ledger=self.ledger,
        )
        self.assertTrue(res_bogus_cb.ok, res_bogus_cb.summary)
        self.assertFalse(res_bogus_cb.cleaned_worktrees)
        self.assertTrue(wt.is_dir())
        self.assertIn("unable to resolve research root", res_bogus_cb.summary)

        # (c) FormationOrchestrator._salvage_losing_worktree_research (used by race loser
        # and speculative repair cleanup) fails closed on malformed .hflow/research.json.
        repair_spec = ExecutionSpec(
            "task-repair-badcfg", "proj", str(self.repo), "Repair bad cfg", "Fail closed",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            delivery=DeliveryPolicy(autonomy="manual"),
            target_branch="main",
        )
        orch_repair = FormationOrchestrator(
            repair_spec, HerdrFleetWorkerExecutor(repair_spec, ledger=self.ledger), ledger=self.ledger,
        )
        orch_repair.run_id = run_id
        orch_repair.base_sha = self.base
        salvage_res = orch_repair._salvage_losing_worktree_research(work_dir=str(wt))
        self.assertFalse(orch_repair._salvage_allows_worktree_removal(salvage_res))
        self.assertFalse(salvage_res.get("ok"))

        # (d) Production FormationOrchestrator._qa_closeout wiring (WITHOUT manually passing
        # skip_worktrees) preserves primary worktree even when preserveRaceLosers=False.
        wt_prod = self._branch_worktree("hf-prod-wiring-1198")
        self.write(wt_prod / ".hflow/research.json", "{broken json\n")
        self.write(wt_prod / "prod.txt", "prod work\n")
        self.git("add", "prod.txt", cwd=wt_prod)
        self.git("commit", "-qm", "Prod wiring work", cwd=wt_prod)
        prod_sha = self.git("rev-parse", "HEAD", cwd=wt_prod)
        prod_spec = ExecutionSpec(
            "task-prod-wiring", "proj", str(self.repo), "Prod wiring", "Fail closed",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            research=ResearchPolicy.from_dict({"preserveRaceLosers": False}),
            delivery=DeliveryPolicy(autonomy="manual"),
            target_branch="main",
        )
        prod_ex = HerdrFleetWorkerExecutor(prod_spec, ledger=self.ledger)
        prod_ex._worktrees[str(wt_prod)] = str(self.repo)
        orch_prod = FormationOrchestrator(prod_spec, prod_ex, ledger=self.ledger)
        orch_prod.run_id = self.record_run("run-prod-wiring")["run_id"]
        orch_prod.base_sha = self.base
        active = SimpleNamespace(
            task=SimpleNamespace(work_dir=str(wt_prod), branch="hf-prod-wiring-1198", runner="mock", paths=[]),
            sha=prod_sha,
            error="",
            failover_count=0,
        )
        with (
            patch("hflow.formations.run_qa_loop", return_value={"passed": True}),
            patch.object(orch_prod, "_ui_verify_once", return_value=None),
            patch.object(orch_prod, "_closeout_workspace", return_value=active),
        ):
            ctx = orch_prod._qa_closeout(active, [], context={"status": "running"})
        self.assertTrue(ctx["ok"], ctx)
        self.assertFalse(ctx["closeout"]["cleaned_worktrees"])
        self.assertTrue(wt_prod.is_dir())
        self.assertIn("unable to resolve research root", ctx["closeout"]["summary"])

        # (e) v1 close_batch fails closed when .hflow/research.json is malformed
        self.assertTrue(bool(v1_driver._worktree_unmerged_research_reason(wt, str(self.repo), "hf-malformed-1198", self.base)))

    def test_vrd_1198_aborted_formation_gc_preserves_spec_only_ignored_research(self):
        # P0 #2: FormationOrchestrator._cleanup_aborted_scratch forwards run={"spec": ...}
        # to worktree_gc.plan_run_git_gc so ignored research under spec-only internal/findings
        # produces keep/unpromoted_research and is not removed.
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import FormationOrchestrator
        from hflow import worktree_gc

        research_dir = "internal/findings"
        self.write(self.repo / ".gitignore", f"/{research_dir}/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore internal findings")
        base_sha = self.git("rev-parse", "HEAD")

        wt = self._branch_worktree("hf-aborted-spec-root")
        ignored_doc = self.write(wt / research_dir / "2027-01-01-study/findings.md", "# Ignored Study\n")

        spec = ExecutionSpec(
            "task-abort-spec", "proj", str(self.repo), "Aborted spec root", "Keep ignored research",
            research=ResearchPolicy.from_dict({"rootDir": research_dir}),
            target_branch="main",
        )
        run_id = self.record_run("run-abort-spec-root")["run_id"]
        self.ledger.register_attempt(
            run_id, spec.task_id, "att-abort-spec", runner="mock",
            work_dir=str(wt), branch="hf-aborted-spec-root", status="running",
        )
        orch = FormationOrchestrator(spec, HerdrFleetWorkerExecutor(spec, ledger=self.ledger), ledger=self.ledger)
        orch.run_id = run_id
        orch.base_sha = base_sha

        captured_plans = []
        orig_plan = worktree_gc.plan_run_git_gc

        def spy_plan(*args, **kwargs):
            plans = orig_plan(*args, **kwargs)
            captured_plans.extend(plans)
            return plans

        with patch.object(worktree_gc, "plan_run_git_gc", side_effect=spy_plan):
            # Join synchronously via deterministic thread stub so the test never flakes
            real_thread = __import__("threading").Thread

            class _SyncThread(real_thread):
                def start(self):
                    self.run()

                def join(self, timeout=None):
                    return None

            with patch("hflow.formations.Thread", _SyncThread):
                orch._cleanup_aborted_scratch()

        self.assertEqual(len(captured_plans), 1)
        self.assertEqual(captured_plans[0].action, "keep")
        self.assertEqual(captured_plans[0].reason, "unpromoted_research")
        self.assertTrue(wt.is_dir())
        self.assertTrue(ignored_doc.is_file())

    def test_vrd_1198_literal_backslash_discovery_salvage_and_crlf_closeout_cmd(self):
        # P0 #3: POSIX literal backslash filename under research dir is discovered verbatim
        # and salvaged cleanly instead of being treated as deleted.
        if os.sep == "/":
            self.write(self.repo / ".gitignore", "/docs/research/\n")
            self.git("add", ".gitignore")
            self.git("commit", "-qm", "Ignore research dir for backslash test")
            wt = self._branch_worktree("hf-backslash-doc")
            rel_bs = "docs/research/2027-01-01-bs/a\\b.md"
            bs_file = wt / "docs/research/2027-01-01-bs" / "a\\b.md"
            bs_file.parent.mkdir(parents=True, exist_ok=True)
            raw_bs_bytes = b"# Literal Backslash Report\r\nRaw bytes: \x00\xff\xfe\n"
            bs_file.write_bytes(raw_bs_bytes)

            disc = research.discover_worktree_research(wt, research_dir="docs/research")
            self.assertIn(rel_bs, disc["ignored"])
            self.assertIn(rel_bs, disc["all_files"])
            self.assertNotIn("docs/research/2027-01-01-bs/a/b.md", disc["all_files"])

            run = self.record_run("run-backslash-salvage")
            self.ledger.register_attempt(
                run["run_id"], self.spec.task_id, "att-bs", runner="mock",
                work_dir=str(wt), branch="hf-backslash-doc", status="completed",
            )
            notes: list[str] = []
            cleanup_fn = cli._build_run_cleanup_fn(
                self.ledger.list_attempts(run["run_id"]),
                repo_path=str(self.repo),
                main_work_dir=str(wt),
                ledger=self.ledger,
                run=run,
                research_policy=ResearchPolicy(),
                notes=notes,
            )
            self.assertIsNotNone(cleanup_fn)
            assert cleanup_fn is not None
            outcome = cleanup_fn()
            self.assertTrue(outcome["ok"], outcome["errors"])
            self.assertTrue(any("已归档 1 个研究文件" in line for line in notes))
            manifests = self.ledger.list_manifests(run["run_id"])
            salvaged_entries = [
                entry for m in manifests for entry in m.entries if entry.kind == "research_salvage"
            ]
            self.assertEqual(len(salvaged_entries), 1)
            self.assertEqual(Path(salvaged_entries[0].uri).read_bytes(), raw_bs_bytes)

        # P1 #10: qa_closeout._default_closeout_cmd preserves distinct CR and LF bytes
        from hflow import qa_closeout
        proc = qa_closeout._default_closeout_cmd(
            [sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'?? a\\rb\\x00?? a\\nb\\x00')"],
            cwd=str(self.repo),
        )
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(qa_closeout._closeout_dirty_paths(proc.stdout), {"a\rb": "??", "a\nb": "??"})

    def test_vrd_1198_sentinels_even_backslashes_atx_heading_and_comment_escaping(self):
        # P0 #5: Even backslashes before multiline inline code span preserve example body,
        # and an unpaired sentinel between two valid inline spans preceded by \\ fails closed.
        index_path = self.repo / "docs/research/INDEX.md"
        even_bs_doc = (
            "# Maintainer Guide\n\n"
            f"Prefix \\\\`example\n{research.INDEX_START_MARKER}\nkept even-bs body\n{research.INDEX_END_MARKER}\nend` tail.\n"
        )
        self.write(index_path, even_bs_doc)
        research.sync_index(self.repo)
        synced = index_path.read_text(encoding="utf-8")
        self.assertIn("kept even-bs body", synced)

        unpaired_between_spans = (
            f"Prefix \\\\`a` {research.INDEX_START_MARKER} `b`\n"
        )
        self.write(index_path, unpaired_between_spans)
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research.sync_index(self.repo)

        # P1 #8: Indented sentinel examples immediately following an ATX heading are ignored
        # as an indented code block rather than failing as paragraph continuation.
        heading_then_indented = (
            "# Maintainer Heading\n"
            f"    {research.INDEX_START_MARKER}\n"
            "    indented immediately after heading\n"
            f"    {research.INDEX_END_MARKER}\n"
        )
        self.write(index_path, heading_then_indented)
        research.sync_index(self.repo)
        synced_heading = index_path.read_text(encoding="utf-8")
        self.assertIn("indented immediately after heading", synced_heading)

        # P1 #8: Topic title/summary containing literal sentinel comment renders escaped so
        # subsequent sync_index succeeds without failing sentinel validation.
        self.write(
            self.repo / "docs/research/2027-01-01-sentinel-title/SUMMARY.md",
            (
                "---\n"
                "topic_id: 2027-01-01-sentinel-title\n"
                f'title: "Notes about {research.INDEX_START_MARKER} marker"\n'
                "date: 2027-01-01\n"
                "status: active\n"
                f'summary: "Uses {research.INDEX_END_MARKER} safely"\n'
                "---\n# Sentinel Title\n"
            ),
        )
        first_sync = research.sync_index(self.repo)
        self.assertTrue(first_sync["ok"])
        rendered = index_path.read_text(encoding="utf-8")
        self.assertIn("&lt;!-- hflow-research-index:start --&gt;", rendered)
        self.assertIn("&lt;!-- hflow-research-index:end --&gt;", rendered)
        second_sync = research.sync_index(self.repo)
        self.assertTrue(second_sync["ok"])

    def test_vrd_1198_create_mixed_case_preserves_summary_and_lowercase_summary_no_clobber(self):
        # P0 #6: promote_research(..., create_topic=True) with mixed-case date-prefixed
        # topic_ref matching an existing topic preserves the existing SUMMARY.md intact.
        topic_id = "2027-01-01-existing-study"
        summary_path = self.repo / "docs/research" / topic_id / "SUMMARY.md"
        long_body = "# Existing Deep Study\n\n" + ("Detailed evidence paragraph.\n" * 60)
        self.write(
            summary_path,
            f"---\nschema_version: 1\ntopic_id: {topic_id}\ntitle: Existing Deep Study\ndate: 2027-01-01\nstatus: active\n---\n\n{long_body}",
        )
        addendum = self.write(self.root / "02-addendum.md", "# Addendum\n\nExtra findings.\n")
        res = research.promote_research(
            self.repo,
            topic_ref="2027-01-01-Existing-Study",
            create_topic=True,
            from_paths=[addendum],
        )
        self.assertTrue(res["ok"])
        self.assertFalse(res["topic_created"])
        self.assertEqual(res["topic_id"], topic_id)
        updated_summary = summary_path.read_text(encoding="utf-8")
        self.assertIn("Detailed evidence paragraph.", updated_summary)
        self.assertGreater(len(updated_summary), len(long_body))
        self.assertTrue((self.repo / "docs/research" / topic_id / "02-addendum.md").is_file())

        # P0 #7: Promoting a lowercase summary.md (or --as summary.md) into a new topic writes
        # only canonical SUMMARY.md preserving the promoted payload without stub clobbering.
        lower_src = self.write(self.root / "summary.md", "# Promoted Lowercase Summary\n\nKey conclusions here.\n")
        res_lower = research.promote_research(
            self.repo,
            topic_ref="lower-summary-topic",
            create_topic=True,
            date="2027-01-01",
            from_paths=[lower_src],
        )
        self.assertTrue(res_lower["ok"])
        self.assertTrue(res_lower["topic_created"])
        self.assertEqual(
            [item["dest"] for item in res_lower["items"]],
            ["docs/research/2027-01-01-lower-summary-topic/SUMMARY.md"],
        )
        new_topic_dir = self.repo / "docs/research/2027-01-01-lower-summary-topic"
        actual_names = sorted(p.name for p in new_topic_dir.iterdir())
        self.assertEqual(actual_names, ["SUMMARY.md"])
        written_summary = (new_topic_dir / "SUMMARY.md").read_text(encoding="utf-8")
        self.assertIn("# Promoted Lowercase Summary", written_summary)
        self.assertIn("Key conclusions here.", written_summary)
        self.assertNotIn("Summarize key findings, decisions, and references here.", written_summary)

        # Also test --as summary.md on an arbitrarily named source file
        other_src = self.write(self.root / "draft.md", "# Draft As Summary\n\nFinal verdict body.\n")
        res_as = research.promote_research(
            self.repo,
            topic_ref="as-summary-topic",
            create_topic=True,
            date="2027-01-01",
            from_paths=[other_src],
            target_name="summary.md",
        )
        self.assertEqual(
            [item["dest"] for item in res_as["items"]],
            ["docs/research/2027-01-01-as-summary-topic/SUMMARY.md"],
        )
        as_dir = self.repo / "docs/research/2027-01-01-as-summary-topic"
        self.assertEqual(sorted(p.name for p in as_dir.iterdir()), ["SUMMARY.md"])
        self.assertIn("Final verdict body.", (as_dir / "SUMMARY.md").read_text(encoding="utf-8"))

    def test_vrd_1198_scope_classification_glob_root_and_whitespace(self):
        # P1 #9 + P2 #12: Literal research roots with glob metacharacters and whitespace scopes
        # use exact NFA inclusion/overlap against the escaped literal root.
        self.assertEqual(
            research._classify_research_write_scope(["docs/notesv/report.md"], "docs/notes[v1]"),
            ("none", []),
        )
        self.assertEqual(
            research._classify_research_write_scope(["docs/notes[[]v1]/**"], "docs/notes[v1]"),
            ("dir", ["docs/notes[[]v1]/**"]),
        )
        self.assertEqual(
            research._classify_research_write_scope(["docs/notes[v1]"], "docs/notes[v1]"),
            ("none", []),
        )
        self.assertEqual(
            research._classify_research_write_scope(["docs/notes[[]v1]/2027-01-01-study/report.md"], "docs/notes[v1]"),
            ("files", ["docs/notes[[]v1]/2027-01-01-study/report.md"]),
        )
        self.assertEqual(
            research._classify_research_write_scope(["docs/notes[[]v1]/"], "docs/notes[v1]"),
            ("dir", ["docs/notes[[]v1]"]),
        )
        self.assertEqual(
            research._classify_research_write_scope(["docs "], "docs/research"),
            ("none", []),
        )
        self.assertEqual(
            research._classify_research_write_scope(["docs/"], "docs/notes[v1]"),
            ("dir", ["docs"]),
        )
        directive_escaped = research.build_worker_research_persistence_directive(
            research_dir="docs/notes[v1]", runner="codex", allowed_paths=["docs/notes[[]v1]/**"],
        )
        self.assertIn("docs/notes[v1]/<YYYY-MM-DD>-<slug>/", directive_escaped)
        directive_unrelated = research.build_worker_research_persistence_directive(
            research_dir="docs/notes[v1]", runner="codex", allowed_paths=["docs/notesv/report.md"],
        )
        self.assertIn("不要越界直接写入 `docs/notes[v1]/`", directive_unrelated)
        self.assertNotIn("docs/notes[v1]/<YYYY-MM-DD>-<slug>/", directive_unrelated)
        directive_ws = research.build_worker_research_persistence_directive(
            research_dir="docs/research", runner="codex", allowed_paths=["docs "],
        )
        self.assertIn("不要越界直接写入 `docs/research/`", directive_ws)
        self.assertNotIn("docs/research/<YYYY-MM-DD>-<slug>/", directive_ws)

    def test_vrd_5e97_gc_apply_recheck_pathspec_literal_worktree_promote_and_collisions(self):
        from hflow import worktree_gc

        # P0 #1 + P1 #8: GC apply must re-validate .hflow/research.json strictly at apply time
        # even when .hflow/ is gitignored so git status stays clean after config corruption.
        self.write(self.repo / ".gitignore", "/.hflow/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore .hflow for GC apply recheck test")
        gc_base = self.git("rev-parse", "HEAD")
        wt_gc = self._branch_worktree("hf-gc-apply-drift")
        self.write(wt_gc / ".hflow/research.json", '{"rootDir": "docs/research"}\n')
        plans = worktree_gc.plan_run_git_gc(
            self.repo,
            [{"work_dir": str(wt_gc), "branch": "hf-gc-apply-drift", "host": "local"}],
            run_id="run-gc-apply-drift",
            target_branch="main",
            base_sha=gc_base,
            discard_unmerged=False,
        )
        self.assertEqual(len(plans), 1)
        self.assertEqual(plans[0].action, "remove")
        # Corrupt ignored .hflow/research.json AFTER planning and BEFORE apply
        self.write(wt_gc / ".hflow/research.json", "{corrupted after plan\n")
        report = worktree_gc.apply_run_git_gc(plans)
        self.assertFalse(report.ok)
        self.assertEqual(report.removed_worktrees, [])
        self.assertIn(str(wt_gc.resolve()), [str(Path(p).resolve()) for p in report.kept_paths])
        self.assertTrue(wt_gc.is_dir())
        self.assertTrue(any("unpromoted_research" in err for err in report.errors))

        # P0 #2 + P0 #5 + P1 #8: Configured research root starting with Git pathspec magic
        # ':(literal)docs/research' exercises BOTH ignored-directory record + walk AND committed-file diff.
        magic_root = ":(literal)docs/research"
        self.write(self.repo / ".gitignore", f"/.hflow/\n/{magic_root}/2027-01-01-ignored-dir/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore literal-magic research directory")
        magic_base = self.git("rev-parse", "HEAD")
        wt_magic = self._branch_worktree("hf-magic-pathspec")
        self.write(wt_magic / ".hflow/research.json", json.dumps({"rootDir": magic_root}) + "\n")
        magic_committed = self.write(wt_magic / magic_root / "2027-01-01-committed/committed.md", "# Magic Committed\n")
        self.git("--literal-pathspecs", "add", "--", f"{magic_root}/2027-01-01-committed/committed.md", cwd=wt_magic)
        self.git("commit", "-qm", "Commit under literal-magic research root", cwd=wt_magic)
        magic_file = self.write(wt_magic / magic_root / "2027-01-01-ignored-dir/report.md", "# Magic Ignored Dir\n")
        disc_magic = research.discover_worktree_research(wt_magic, research_dir=magic_root, base_sha=magic_base)
        self.assertIn(f"{magic_root}/2027-01-01-ignored-dir/report.md", disc_magic["ignored"])
        self.assertIn(f"{magic_root}/2027-01-01-committed/committed.md", disc_magic["committed_new"])
        self.assertTrue(magic_committed.is_file())
        magic_plans = worktree_gc.plan_run_git_gc(
            self.repo,
            [{"work_dir": str(wt_magic), "branch": "hf-magic-pathspec", "host": "local"}],
            run_id="run-magic-pathspec",
            target_branch="main",
            base_sha=magic_base,
            discard_unmerged=False,
        )
        self.assertEqual(magic_plans[0].action, "keep")
        self.assertEqual(magic_plans[0].reason, "unpromoted_research")
        self.assertTrue(magic_file.is_file())

        if os.sep == "/":
            # P0 #3 + P1 #8: Explicit --path with literal POSIX backslash reads a\b.md (never a/b.md),
            # rejects colliding/backslash destination without --as, and auto-collect never collapses a\b.md onto a/b.md.
            wt_bs = self._branch_worktree("hf-bs-promote")
            bs_only_bytes = b"# Literal Backslash Source\nUnique payload A\\B.\n"
            slash_bytes = b"# Nested Slash Source\nUnique payload A/B.\n"
            (wt_bs / "docs/research/2027-01-01-wt").mkdir(parents=True, exist_ok=True)
            (wt_bs / "docs/research/2027-01-01-wt" / "a\\b.md").write_bytes(bs_only_bytes)
            (wt_bs / "docs/research/2027-01-01-wt/a").mkdir(parents=True, exist_ok=True)
            (wt_bs / "docs/research/2027-01-01-wt/a/b.md").write_bytes(slash_bytes)

            # Explicit --path targeting a\b.md with --as reads a\b.md verbatim (not a/b.md)
            res_explicit = research.promote_research(
                self.repo,
                topic_ref="bs-explicit",
                create_topic=True,
                date="2027-01-01",
                from_worktree=wt_bs,
                worktree_paths=["docs/research/2027-01-01-wt/a\\b.md"],
                target_name="renamed-ab.md",
            )
            self.assertTrue(res_explicit["ok"])
            self.assertEqual(
                (self.repo / "docs/research/2027-01-01-bs-explicit/renamed-ab.md").read_bytes(),
                bs_only_bytes,
            )

            # Explicit --path for non-existent x\y.md must NOT fall back to reading x/y.md
            (wt_bs / "docs/research/2027-01-01-wt/x").mkdir(parents=True, exist_ok=True)
            (wt_bs / "docs/research/2027-01-01-wt/x/y.md").write_bytes(b"# Wrong target\n")
            with self.assertRaises(research.ResearchNotFoundError):
                research.promote_research(
                    self.repo,
                    topic_ref="bs-explicit",
                    from_worktree=wt_bs,
                    worktree_paths=["docs/research/2027-01-01-wt/x\\y.md"],
                    target_name="xy.md",
                )

            # Automatic collection containing both a\b.md and a/b.md must reject backslash dest (never collide)
            with self.assertRaisesRegex(research.ResearchPathError, "backslash"):
                research.promote_research(
                    self.repo,
                    topic_ref="bs-auto-fail",
                    create_topic=True,
                    date="2027-01-01",
                    from_worktree=wt_bs,
                )

            # P0 #4 + P1 #8: Case-insensitive salvage collision on topic1/A\b.md vs topic2/a\B.md preserves BOTH exact payloads
            wt_ci = self._branch_worktree("hf-salvage-case-collision")
            payload_1 = b"# Payload One\r\n\x00\x01\xff\n"
            payload_2 = b"# Payload Two\r\n\xfe\xfd\x02\n"
            p1 = wt_ci / "docs/research/topic1" / "A\\b.md"
            p2 = wt_ci / "docs/research/topic2" / "a\\B.md"
            p1.parent.mkdir(parents=True, exist_ok=True)
            p2.parent.mkdir(parents=True, exist_ok=True)
            p1.write_bytes(payload_1)
            p2.write_bytes(payload_2)
            run_ci = self.record_run("run-salvage-ci-collision")
            self.ledger.register_attempt(
                run_ci["run_id"], self.spec.task_id, "att-ci", runner="mock",
                work_dir=str(wt_ci), branch="hf-salvage-case-collision", status="completed",
            )
            salvage_ci = research.salvage_worktree_research(
                wt_ci,
                ledger=self.ledger,
                run_id=run_ci["run_id"],
                task_id=self.spec.task_id,
                attempt_id="att-ci",
                research_dir="docs/research",
                base_sha=magic_base,
            )
            self.assertTrue(salvage_ci["salvaged"], salvage_ci)
            self.assertTrue(salvage_ci["complete"], salvage_ci)
            self.assertEqual(salvage_ci["count"], 2)
            archived_blobs = {Path(uri).read_bytes() for uri in salvage_ci["uris"]}
            self.assertEqual(archived_blobs, {payload_1, payload_2})
            archived_names_cf = [Path(uri).name.casefold() for uri in salvage_ci["uris"]]
            self.assertEqual(len(archived_names_cf), len(set(archived_names_cf)))

        # P0 #5 + P1 #8: Idempotent lowercase summary.md retry succeeds without conflict, while
        # promoting distinct summary.md against existing canonical SUMMARY.md fails closed even when
        # a non-canonical case variant also exists in disk scan.
        retry_src = self.write(self.root / "summary.md", "# Idempotent Summary\n\nBody preserved on retry.\n")
        r_first = research.promote_research(
            self.repo, topic_ref="summary-retry", create_topic=True, date="2027-01-01",
            from_paths=[retry_src], on_conflict="fail",
        )
        self.assertTrue(r_first["ok"])
        self.assertEqual(r_first["items"][0]["status"], "created")
        r_second = research.promote_research(
            self.repo, topic_ref="summary-retry", create_topic=True, date="2027-01-01",
            from_paths=[retry_src], on_conflict="fail",
        )
        self.assertTrue(r_second["ok"])
        self.assertEqual(r_second["items"][0]["status"], "unchanged")

        # Simulate case-sensitive topic having BOTH canonical SUMMARY.md (Body A) and lowercase summary.md (Body B)
        # with distinct payloads even on case-insensitive APFS so reading summary.md would have returned Body B.
        dual_topic = self.repo / "docs/research/2027-01-01-dual-summary"
        canonical_text = (
            "---\nschema_version: 1\ntopic_id: 2027-01-01-dual-summary\n"
            "title: Canonical Title\ndate: 2027-01-01\nstatus: active\n---\n\n# Canonical Body\n\nKeep me.\n"
        )
        self.write(dual_topic / "SUMMARY.md", canonical_text)
        lower_payload = "# Different Lowercase Body\n\nDo not clobber.\n"
        other_src = self.write(self.root / "other-case/summary.md", lower_payload)
        real_walk = research._walk_contained_rel_files_nofollow
        real_read = research.read_regular_contained

        def walk_with_both_cases(root_res, rel_parts, **kw):
            found = real_walk(root_res, rel_parts, **kw)
            if rel_parts[-1] == "2027-01-01-dual-summary" and "summary.md" not in found:
                return sorted([*found, "summary.md"])
            return found

        def read_with_distinct_lower(root_res, rel_parts, **kw):
            parts_tuple = tuple(rel_parts) if not isinstance(rel_parts, (str, Path)) else tuple(str(rel_parts).split("/"))
            if len(parts_tuple) >= 2 and parts_tuple[-2] == "2027-01-01-dual-summary" and parts_tuple[-1] == "summary.md":
                return lower_payload.encode("utf-8")
            return real_read(root_res, rel_parts, **kw)

        with (
            patch.object(research, "_walk_contained_rel_files_nofollow", side_effect=walk_with_both_cases),
            patch.object(research, "read_regular_contained", side_effect=read_with_distinct_lower),
        ):
            with self.assertRaises(research.ResearchConflictError):
                research.promote_research(
                    self.repo,
                    topic_ref="dual-summary",
                    from_paths=[other_src],
                    on_conflict="fail",
                )
        self.assertEqual((dual_topic / "SUMMARY.md").read_text(encoding="utf-8"), canonical_text)

        # P1 #6: Scope classifier rejects invalid absolute paths (never falls through to 'dir'),
        # and worker directive preserves meaningful whitespace in matched file patterns.
        self.assertEqual(
            research._classify_research_write_scope(["/docs/research"], "docs/research"),
            ("none", []),
        )
        self.assertEqual(
            research._classify_research_write_scope(["/docs/research/**"], "docs/research"),
            ("none", []),
        )
        ws_pattern = "docs/research/note.md "
        self.assertEqual(
            research._classify_research_write_scope([ws_pattern], "docs/research"),
            ("files", [ws_pattern]),
        )
        directive_exact_ws = research.build_worker_research_persistence_directive(
            research_dir="docs/research", runner="codex", allowed_paths=[ws_pattern],
        )
        self.assertIn(f"`{ws_pattern}`", directive_exact_ws)
        self.assertNotIn("`docs/research/note.md`", directive_exact_ws)

    def test_vrd_64e0_fast_abort_root_switch_case_alias_concurrent_promote_crlf_and_closeout_bs(self):
        from hflow import delivery, qa_closeout, worktree_gc
        from hflow.executor import HerdrFleetWorkerExecutor

        # P0 #1: Fast-abort GC must NOT pass config-derived research_dir as explicit override;
        # if .hflow/research.json switches to a different valid root with ignored files between
        # planning and apply, apply re-resolves the new root and refuses removal.
        self.write(self.repo / ".gitignore", "/.hflow/\n/alt/findings/\n/Docs/Research/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore .hflow, alt/findings, and Docs/Research")
        base_sha = self.git("rev-parse", "HEAD")

        wt_switch = self._branch_worktree("hf-fast-abort-root-switch")
        self.write(wt_switch / ".hflow/research.json", '{"rootDir": "docs/research"}\n')
        spec_fa = ExecutionSpec(
            "task-fa-switch", "proj", str(self.repo), "Fast abort root switch", "Re-resolve root on apply",
            target_branch="main",
        )
        ex_fa = HerdrFleetWorkerExecutor(spec_fa, ledger=self.ledger)
        ex_fa._worktrees[str(wt_switch)] = str(self.repo)
        ex_fa._worktree_meta[str(wt_switch)] = (str(self.repo), "hf-fast-abort-root-switch", base_sha)

        real_apply = worktree_gc.apply_run_git_gc

        def mutate_root_before_apply(plans, **kw):
            self.assertEqual(len(plans), 1)
            self.assertEqual(plans[0].action, "remove")
            # Switch .hflow/research.json to another valid root containing an ignored report
            self.write(wt_switch / ".hflow/research.json", '{"rootDir": "alt/findings"}\n')
            self.write(wt_switch / "alt/findings/2027-01-01-new/secret-study.md", "# Unpromoted\n")
            return real_apply(plans, **kw)

        with patch.object(worktree_gc, "apply_run_git_gc", side_effect=mutate_root_before_apply):
            errs = ex_fa._fast_abort_prune_worktrees()
        self.assertTrue(any("unpromoted_research" in e for e in errs), errs)
        self.assertTrue(wt_switch.is_dir())
        self.assertTrue((wt_switch / "alt/findings/2027-01-01-new/secret-study.md").is_file())

        # P0 #2: Case-insensitive APFS case alias (Docs/Research on disk vs docs/research config)
        # must still discover ignored files and salvage/preserve cleanly.
        wt_alias = self._branch_worktree("hf-case-alias-root")
        alias_file = self.write(wt_alias / "Docs/Research/2027-01-01-alias/report.md", "# Case Alias Report\n")
        # Check if this filesystem is case-insensitive
        is_ci_fs = (wt_alias / "docs/research/2027-01-01-alias/report.md").exists()
        if is_ci_fs:
            disc_alias = research.discover_worktree_research(
                wt_alias, research_dir="docs/research", base_sha=base_sha,
            )
            self.assertEqual(disc_alias["ignored"], ["Docs/Research/2027-01-01-alias/report.md"])
            run_alias = self.record_run("run-alias-salvage")
            self.ledger.register_attempt(
                run_alias["run_id"], self.spec.task_id, "att-alias", runner="mock",
                work_dir=str(wt_alias), branch="hf-case-alias-root", status="completed",
            )
            salvage_alias = research.salvage_worktree_research(
                wt_alias, ledger=self.ledger, run_id=run_alias["run_id"],
                task_id=self.spec.task_id, attempt_id="att-alias",
                research_dir="docs/research", base_sha=base_sha,
            )
            self.assertTrue(salvage_alias["salvaged"], salvage_alias)
            self.assertTrue(salvage_alias["complete"], salvage_alias)
            self.assertEqual(salvage_alias["count"], 1)
            self.assertEqual(Path(salvage_alias["uris"][0]).read_bytes(), b"# Case Alias Report\n")
        self.assertTrue(alias_file.is_file())

        # P0 #3: Concurrent promotions under default on_conflict="fail" must never both succeed
        # and silently overwrite one payload (verified both via atomic_write_contained(exclusive=True)
        # deterministic interleaving AND real two-thread concurrent promote_research).
        research.init_topic(self.repo, slug="concurrent-topic", date="2027-01-01", title="Concurrent Topic")
        conc_a = self.write(self.root / "conc_a/report.md", "# Payload A\nFirst writer.\n")
        conc_b = self.write(self.root / "conc_b/report.md", "# Payload B\nSecond writer.\n")
        # Direct deterministic interleaving: file created right before atomic_write_contained commits
        real_write = research.atomic_write_contained
        interleaved_once = {"done": False}

        def interleave_writer(root, rel_parts, data, **kw):
            parts_t = tuple(rel_parts) if not isinstance(rel_parts, (str, Path)) else tuple(str(rel_parts).split("/"))
            if not interleaved_once["done"] and parts_t[-1] == "report.md":
                interleaved_once["done"] = True
                real_write(root, parts_t, b"# Concurrent Winner\n")
            return real_write(root, rel_parts, data, **kw)

        with patch.object(research, "atomic_write_contained", side_effect=interleave_writer):
            with self.assertRaises(research.ResearchConflictError):
                research.promote_research(
                    self.repo, topic_ref="concurrent-topic", from_paths=[conc_a], on_conflict="fail",
                )
        self.assertEqual(
            (self.repo / "docs/research/2027-01-01-concurrent-topic/report.md").read_bytes(),
            b"# Concurrent Winner\n",
        )

        # Real two-thread concurrent promote_research on a fresh filename: exactly 1 succeeds, 1 raises conflict
        import threading as _threading
        t_a = self.write(self.root / "th_a/race.md", "# Thread A\n")
        t_b = self.write(self.root / "th_b/race.md", "# Thread B\n")
        barrier = _threading.Barrier(2)
        outcomes: list[tuple[str, Any]] = []
        outcomes_lock = _threading.Lock()

        def _worker(src_path: Path, tag: str) -> None:
            barrier.wait()
            try:
                res = research.promote_research(
                    self.repo, topic_ref="concurrent-topic", from_paths=[src_path], on_conflict="fail",
                )
                with outcomes_lock:
                    outcomes.append((tag, ("ok", res["items"][0]["status"])))
            except research.ResearchConflictError as exc:
                with outcomes_lock:
                    outcomes.append((tag, ("conflict", str(exc))))

        th1 = _threading.Thread(target=_worker, args=(t_a, "A"))
        th2 = _threading.Thread(target=_worker, args=(t_b, "B"))
        th1.start()
        th2.start()
        th1.join(timeout=15)
        th2.join(timeout=15)
        kinds = sorted(entry[1][0] for entry in outcomes)
        self.assertEqual(kinds, ["conflict", "ok"], outcomes)
        winner_tag = next(tag for tag, (k, _) in outcomes if k == "ok")
        expected_bytes = b"# Thread A\n" if winner_tag == "A" else b"# Thread B\n"
        self.assertEqual(
            (self.repo / "docs/research/2027-01-01-concurrent-topic/race.md").read_bytes(),
            expected_bytes,
        )

        # P0 #4: Identical retries of lowercase summary.md promotion with CRLF AND with valid
        # frontmatter (whose topic_id/documents/updated_at get rewritten) succeed idempotently.
        crlf_src = self.root / "crlf_case/summary.md"
        crlf_src.parent.mkdir(parents=True, exist_ok=True)
        crlf_src.write_bytes(b"# CRLF Summary\r\n\r\nLine 1\r\nLine 2\r\n")
        r_crlf_1 = research.promote_research(
            self.repo, topic_ref="crlf-retry", create_topic=True, date="2027-01-01",
            from_paths=[crlf_src], on_conflict="fail",
        )
        self.assertEqual(r_crlf_1["items"][0]["status"], "created")
        r_crlf_2 = research.promote_research(
            self.repo, topic_ref="crlf-retry", create_topic=True, date="2027-01-01",
            from_paths=[crlf_src], on_conflict="fail",
        )
        self.assertEqual(r_crlf_2["items"][0]["status"], "unchanged")

        fm_src = self.root / "fm_case/summary.md"
        fm_src.parent.mkdir(parents=True, exist_ok=True)
        fm_src.write_bytes(
            b"---\r\n"
            b"topic_id: draft-old-id\r\n"
            b"title: Frontmatter Study\r\n"
            b"tags: [formal, audit]\r\n"
            b"documents: []\r\n"
            b"---\r\n"
            b"# Frontmatter Study\r\n\r\nRetried body.\r\n"
        )
        extra_doc = self.write(self.root / "fm_case/01-notes.md", "# Notes\n")
        r_fm_1 = research.promote_research(
            self.repo, topic_ref="fm-retry", create_topic=True, date="2027-01-01",
            from_paths=[fm_src, extra_doc], on_conflict="fail",
        )
        self.assertTrue(r_fm_1["ok"])
        r_fm_2 = research.promote_research(
            self.repo, topic_ref="fm-retry", create_topic=True, date="2027-01-01",
            from_paths=[fm_src, extra_doc], on_conflict="fail",
        )
        self.assertTrue(r_fm_2["ok"])
        self.assertTrue(all(item["status"] == "unchanged" for item in r_fm_2["items"]))

        # P0 #5: Literal backslash allowlist entry 'a\b.md' must NEVER authorize 'a/b.md'
        self.assertFalse(qa_closeout._allowed_research_path("a/b.md", ["a\\b.md"]))
        self.assertTrue(qa_closeout._allowed_research_path("a\\b.md", ["a\\b.md"]))
        self.assertFalse(delivery._path_in_allowed("a/b.md", ["a\\b.md"]))
        self.assertTrue(delivery._path_in_allowed("a\\b.md", ["a\\b.md"]))

        # P1 #6: Automatic --from-worktree promotion discovers committed-only research files
        # via merge-base against target repo HEAD.
        wt_committed = self._branch_worktree("hf-committed-only-promote")
        self.write(wt_committed / "docs/research/2027-01-01-wtstudy/01-finding.md", "# Committed Finding\n")
        self.write(wt_committed / "docs/research/2027-01-01-wtstudy/02-finding.md", "# Second Committed Finding\n")
        self.git("add", "-f", "docs/research/2027-01-01-wtstudy", cwd=wt_committed)
        self.git("commit", "-qm", "Commit research only", cwd=wt_committed)
        res_auto_wt = research.promote_research(
            self.repo,
            topic_ref="from-committed-wt",
            create_topic=True,
            date="2027-01-01",
            from_worktree=wt_committed,
            dry_run=True,
        )
        self.assertTrue(res_auto_wt["ok"])
        self.assertEqual(
            sorted(item["dest"] for item in res_auto_wt["items"]),
            [
                "docs/research/2027-01-01-from-committed-wt/01-finding.md",
                "docs/research/2027-01-01-from-committed-wt/02-finding.md",
            ],
        )

    def test_vrd_5330_three_way_case_alias_lock_enospc_bom_fm_only_dedupe_and_closeout_gate_order(self):
        import errno as _errno
        from hflow import v1_driver

        # P0 #1 + P1 #6: Three-way case-alias discovery (config 'docs/research', on-disk 'Docs/Research',
        # Git-tracked 'DOCS/RESEARCH') and ignored ancestor deduplication on case-insensitive FS.
        self.write(self.repo / ".gitignore", "/Docs/\n")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Ignore /Docs/ ancestor")
        anc_base = self.git("rev-parse", "HEAD")

        wt_tri = self._branch_worktree("hf-tri-case-alias")
        for idx in range(1, 5):
            self.write(wt_tri / f"Docs/Research/2027-01-01-anc/f{idx}.md", f"# Ignored {idx}\n")
        is_ci_fs = (wt_tri / "docs/research/2027-01-01-anc/f1.md").exists()
        if is_ci_fs:
            # P1 #6: 4 physical files under ignored /Docs/ ancestor must yield exactly 4 paths (never 8)
            disc_anc = research.discover_worktree_research(
                wt_tri, research_dir="docs/research", base_sha=anc_base,
            )
            self.assertEqual(len(disc_anc["ignored"]), 4, disc_anc["ignored"])
            self.assertEqual(len(disc_anc["all_files"]), 4, disc_anc["all_files"])

            # P0 #1: Commit a file tracked under a THIRD spelling 'DOCS/RESEARCH/...' while
            # on-disk directory is 'Docs/Research' and configured root is 'docs/research'
            wt_3way = self._branch_worktree("hf-3way-tracked")
            self.write(wt_3way / "DOCS/RESEARCH/2027-01-01-three/report.md", "# Three-Way Tracked\n")
            self.git("add", "-f", "DOCS/RESEARCH/2027-01-01-three/report.md", cwd=wt_3way)
            self.git("commit", "-qm", "Commit uppercase tracked research", cwd=wt_3way)
            # Rename on-disk directory casing to a second spelling ('Docs/Research') on APFS
            os.rename(wt_3way / "DOCS", wt_3way / "_tmp_docs")
            os.rename(wt_3way / "_tmp_docs", wt_3way / "Docs")
            os.rename(wt_3way / "Docs/RESEARCH", wt_3way / "Docs/_tmp_res")
            os.rename(wt_3way / "Docs/_tmp_res", wt_3way / "Docs/Research")
            disc_3way = research.discover_worktree_research(
                wt_3way, research_dir="docs/research", base_sha=anc_base,
            )
            self.assertEqual(len(disc_3way["committed_new"]), 1, disc_3way)
            self.assertTrue(
                v1_driver._worktree_unmerged_research_reason(wt_3way, str(self.repo), "hf-3way-tracked", anc_base),
            )

        # P0 #2: Lock path is TMPDIR-independent (inside .git), APFS-alias-invariant, and fails closed on OSError
        lock_a = research._resolve_repo_lock_path(self.repo, self.home)
        with patch.dict(os.environ, {"TMPDIR": str(self.root / "other-tmp")}):
            lock_b = research._resolve_repo_lock_path(self.repo, self.home)
        self.assertEqual(lock_a, lock_b)
        self.assertIn(".git", str(lock_a))
        lock_src = self.write(self.root / "lockfail/01.md", "# Lock Fail\n")
        with patch.object(research, "_resolve_repo_lock_path", side_effect=OSError("lock dir unwritable")):
            with self.assertRaisesRegex(research.ResearchError, "lock"):
                research.promote_research(
                    self.repo, topic_ref="lock-fail-topic", create_topic=True, date="2027-01-01",
                    from_paths=[lock_src], on_conflict="fail",
                )

        # P0 #3: Exclusive write fails closed without publishing a partial file when exclusive rename
        # is unavailable and kernel os.link fails.
        research.init_topic(self.repo, slug="enospc-topic", date="2027-01-01", title="ENOSPC Topic")
        enospc_src = self.write(self.root / "enospc/payload.md", "# Full Payload\n" + ("x" * 200) + "\n")
        with (
            patch.object(research, "_rename_exclusive_at", return_value=False),
            patch.object(os, "link", side_effect=OSError(_errno.EPERM, "hard links unsupported")),
        ):
            with self.assertRaises(research.ResearchPathError):
                research.promote_research(
                    self.repo, topic_ref="enospc-topic", from_paths=[enospc_src], on_conflict="fail",
                )
        dest_after_enospc = self.repo / "docs/research/2027-01-01-enospc-topic/payload.md"
        self.assertFalse(dest_after_enospc.exists(), "Exclusive failure must never create partial destination")
        retry_after_enospc = research.promote_research(
            self.repo, topic_ref="enospc-topic", from_paths=[enospc_src], on_conflict="fail",
        )
        self.assertEqual(retry_after_enospc["items"][0]["status"], "created")
        self.assertEqual(dest_after_enospc.read_bytes(), enospc_src.read_bytes())

        # P0 #4: BOM-prefixed lowercase summary.md AND frontmatter-only summary.md retry idempotently
        bom_src = self.root / "bom_case/summary.md"
        bom_src.parent.mkdir(parents=True, exist_ok=True)
        bom_src.write_bytes(b"\xef\xbb\xbf# BOM Summary\r\n\r\nPreserved body.\r\n")
        r_bom_1 = research.promote_research(
            self.repo, topic_ref="bom-retry", create_topic=True, date="2027-01-01",
            from_paths=[bom_src], on_conflict="fail",
        )
        self.assertEqual(r_bom_1["items"][0]["status"], "created")
        r_bom_2 = research.promote_research(
            self.repo, topic_ref="bom-retry", create_topic=True, date="2027-01-01",
            from_paths=[bom_src], on_conflict="fail",
        )
        self.assertEqual(r_bom_2["items"][0]["status"], "unchanged")

        fm_only_src = self.root / "fm_only_case/summary.md"
        fm_only_src.parent.mkdir(parents=True, exist_ok=True)
        fm_only_src.write_bytes(b"---\ntitle: Frontmatter Only Study\ntags: [formal, audit]\n---\n")
        r_fmo_1 = research.promote_research(
            self.repo, topic_ref="fm-only-retry", create_topic=True, date="2027-01-01",
            from_paths=[fm_only_src], on_conflict="fail",
        )
        self.assertEqual(r_fmo_1["items"][0]["status"], "created")
        r_fmo_2 = research.promote_research(
            self.repo, topic_ref="fm-only-retry", create_topic=True, date="2027-01-01",
            from_paths=[fm_only_src], on_conflict="fail",
        )
        self.assertEqual(r_fmo_2["items"][0]["status"], "unchanged")

        # P1 #7: Closeout denied by UI gate must NOT write INDEX.md or emit research.indexed
        wt_gate = self._branch_worktree("hf-gate-blocks-index")
        self.write(
            wt_gate / "docs/research/2027-01-01-gated/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-gated\ntitle: Gated Study\ndate: 2027-01-01\nstatus: active\n---\n# Gated\n",
        )
        self.git("add", "-f", "docs/research/2027-01-01-gated/SUMMARY.md", cwd=wt_gate)
        self.git("commit", "-qm", "Add gated research doc", cwd=wt_gate)
        index_on_wt = wt_gate / "docs/research/INDEX.md"
        if index_on_wt.exists():
            index_on_wt.unlink()
        gate_run_id = self.record_run("run-gate-blocks-index")["run_id"]
        gate_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Gate blocks index", "Check gate order",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        res_denied = run_closeout(
            gate_spec,
            repo_path=str(self.repo),
            work_dir=str(wt_gate),
            work_branch="hf-gate-blocks-index",
            target_branch="main",
            apply=True,
            allowed_paths=["docs/research/2027-01-01-gated/SUMMARY.md"],
            ui_gate={"state": "fail", "blocked": True, "reason": "ui gate blocked"},
            run_id=gate_run_id,
            ledger=self.ledger,
        )
        self.assertFalse(res_denied.ok)
        self.assertFalse(index_on_wt.exists(), "Denied closeout must not leave generated INDEX.md on disk")
        indexed_events = [
            ev for ev in self.ledger.list_events(gate_run_id) if ev.type == "research.indexed"
        ]
        self.assertEqual(indexed_events, [])

    def test_vrd_5dfec_literal_brackets_lock_no_fallback_excl_cleanup_typechange_index_bs_post_rule_and_topic_slug(self):
        import errno as _errno
        from hflow import delivery, qa_closeout, repo_rules, v1_driver
        from hflow.executor import HerdrFleetWorkerExecutor

        # P0 #1: Literal paths containing brackets (e.g. 'web/[id].tsx') match literally in
        # qa_closeout (rejecting sibling 'web/i.tsx' and 'web/d.tsx' unconditionally, matching
        # baseline qa_closeout); delivery preserves baseline bracket-only globs ('pkg/feature-[ab].py')
        # when no literal file exists while rejecting sibling 'web/i.tsx'/'web/d.tsx' whenever the
        # literal path exists in work_dir.
        self.assertTrue(qa_closeout._allowed_research_path("web/[id].tsx", ["web/[id].tsx"]))
        self.assertFalse(qa_closeout._allowed_research_path("web/i.tsx", ["web/[id].tsx"]))
        self.assertFalse(qa_closeout._allowed_research_path("web/d.tsx", ["web/[id].tsx"]))
        self.assertTrue(delivery._path_in_allowed("web/[id].tsx", ["web/[id].tsx"]))
        self.assertTrue(delivery._path_in_allowed("pkg/feature-a.py", ["pkg/feature-[ab].py"]))
        self.assertFalse(delivery._path_in_allowed("pkg/feature-c.py", ["pkg/feature-[ab].py"]))

        wt_br = self._branch_worktree("hf-bracket-literal")
        self.write(wt_br / "web/i.tsx", "export const x = 1;\n")
        br_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Bracket literal scope", "Reject web/i.tsx",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        res_br_reject = run_closeout(
            br_spec, repo_path=str(self.repo), work_dir=str(wt_br),
            work_branch="hf-bracket-literal", target_branch="main", apply=True,
            allowed_paths=["web/[id].tsx"],
        )
        self.assertFalse(res_br_reject.ok)
        self.assertIn("outside allowed_paths", res_br_reject.summary)

        # P0 #2: _resolve_repo_lock_path resolves .git directly without spawning git (immune to git timeouts)
        # and fails closed on corrupt .git pointer files without falling back to HFLOW_HOME/locks.
        with patch.object(research, "_run_git", side_effect=AssertionError("must not shell out to git")):
            lock_main = research._resolve_repo_lock_path(self.repo, self.home)
            lock_wt = research._resolve_repo_lock_path(wt_br, self.home)
        self.assertEqual(lock_main, (self.repo / ".git" / "hflow-research.lock").resolve())
        self.assertTrue(str(lock_wt).endswith("hflow-research.lock"))
        self.assertIn(".git", str(lock_wt))
        broken_git_dir = self.root / "broken-git-repo"
        broken_git_dir.mkdir()
        (broken_git_dir / ".git").write_text("not a gitdir pointer\n", encoding="utf-8")
        with self.assertRaisesRegex(research.ResearchError, "Malformed .git"):
            research._resolve_repo_lock_path(broken_git_dir, self.home)

        # P0 #3: Exclusive atomic_write_contained uses kernel os.link only: concurrent replacement
        # raises ResearchConflictError and os.link failure never deletes or leaves partial destination.
        research.init_topic(self.repo, slug="excl-safety", date="2027-01-01", title="Exclusive Safety")
        excl_topic_dir = self.repo / "docs/research/2027-01-01-excl-safety"
        real_link = os.link

        def replace_before_link(src, dst, **kwargs):
            tmp_rep = excl_topic_dir / ".rep-tmp"
            tmp_rep.write_bytes(b"# Replacement Winner\n")
            os.replace(tmp_rep, excl_topic_dir / "race-rep.md")
            return real_link(src, dst, **kwargs)

        with (
            patch.object(research, "_rename_exclusive_at", return_value=False),
            patch.object(os, "link", side_effect=replace_before_link),
        ):
            with self.assertRaises(research.ResearchConflictError):
                research.atomic_write_contained(
                    self.repo,
                    ("docs", "research", "2027-01-01-excl-safety", "race-rep.md"),
                    b"# Original Attempt\n",
                    exclusive=True,
                )
        self.assertEqual((excl_topic_dir / "race-rep.md").read_bytes(), b"# Replacement Winner\n")
        self.assertFalse(any(p.name.startswith(".hflow-research-") for p in excl_topic_dir.iterdir()))

        # P0 #4: Committed Git type-change (tracked symlink -> regular Markdown file) discovered
        if os.sep == "/":
            self.write(self.repo / "docs/research/2027-01-01-tc/target.txt", "target\n")
            os.symlink("target.txt", self.repo / "docs/research/2027-01-01-tc/report.md")
            self.git("add", "-f", "docs/research/2027-01-01-tc", cwd=self.repo)
            self.git("commit", "-qm", "Track symlink under research dir")
            tc_base = self.git("rev-parse", "HEAD")

            wt_tc = self._branch_worktree("hf-typechange-doc")
            (wt_tc / "docs/research/2027-01-01-tc/report.md").unlink()
            self.write(wt_tc / "docs/research/2027-01-01-tc/report.md", "# Regular Markdown Now\n")
            self.git("add", "-f", "docs/research/2027-01-01-tc/report.md", cwd=wt_tc)
            self.git("commit", "-qm", "Replace symlink with regular research doc", cwd=wt_tc)
            disc_tc = research.discover_worktree_research(wt_tc, research_dir="docs/research", base_sha=tc_base)
            self.assertIn("docs/research/2027-01-01-tc/report.md", disc_tc["committed_new"])
            self.assertTrue(
                v1_driver._worktree_unmerged_research_reason(wt_tc, str(self.repo), "hf-typechange-doc", tc_base)
            )

            # P0 #5: POSIX file named 'INDEX.md\' is NOT treated as generated root INDEX.md
            self.assertFalse(research.is_root_index_rel("docs/research/INDEX.md\\", "docs/research"))
            wt_idx_bs = self._branch_worktree("hf-index-bs")
            idx_bs_path = wt_idx_bs / "docs/research" / "INDEX.md\\"
            idx_bs_path.parent.mkdir(parents=True, exist_ok=True)
            idx_bs_path.write_bytes(b"# Distinct Backslash Index File\n")
            run_ibs = self.record_run("run-index-bs")
            self.ledger.register_attempt(
                run_ibs["run_id"], self.spec.task_id, "att-ibs", runner="mock",
                work_dir=str(wt_idx_bs), branch="hf-index-bs", status="completed",
            )
            salvage_ibs = research.salvage_worktree_research(
                wt_idx_bs, ledger=self.ledger, run_id=run_ibs["run_id"],
                task_id=self.spec.task_id, attempt_id="att-ibs",
                research_dir="docs/research", base_sha=tc_base,
            )
            self.assertTrue(salvage_ibs["salvaged"], salvage_ibs)
            self.assertEqual(salvage_ibs["count"], 1)
            self.assertEqual(Path(salvage_ibs["uris"][0]).read_bytes(), b"# Distinct Backslash Index File\n")

        # P0 #6: Post-index repository rule check rejects generated INDEX.md and rolls it back cleanly
        wt_pr = self._branch_worktree("hf-post-index-rule")
        self.write(
            wt_pr / "docs/research/2027-01-01-postrule/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-postrule\ntitle: Post Rule\ndate: 2027-01-01\nstatus: active\n---\n# Post Rule\n",
        )
        self.git("add", "-f", "docs/research/2027-01-01-postrule/SUMMARY.md", cwd=wt_pr)
        self.git("commit", "-qm", "Add post-rule research doc", cwd=wt_pr)
        pr_index = wt_pr / "docs/research/INDEX.md"
        if pr_index.exists():
            pr_index.unlink()
        pr_run_id = self.record_run("run-post-index-rule")["run_id"]
        pr_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Post-index rule", "Reject generated index",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )

        def reject_if_index_exists(_repo, **kwargs):
            from types import SimpleNamespace
            wdir = Path(kwargs["work_dir"])
            if (wdir / "docs/research/INDEX.md").exists():
                return SimpleNamespace(
                    stage="closeout", passed=False, blocked=True,
                    summary="INDEX.md forbidden by repo rule", matched_packs=[], results=[],
                )
            return SimpleNamespace(
                stage="closeout", passed=True, blocked=False,
                summary="ok", matched_packs=[], results=[],
            )

        with patch.object(repo_rules, "evaluate_repo_rules", side_effect=reject_if_index_exists):
            res_post_rule = run_closeout(
                pr_spec, repo_path=str(self.repo), work_dir=str(wt_pr),
                work_branch="hf-post-index-rule", target_branch="main", apply=True,
                run_id=pr_run_id, ledger=self.ledger,
            )
        self.assertFalse(res_post_rule.ok)
        self.assertIn("INDEX.md forbidden by repo rule", res_post_rule.summary)
        self.assertFalse(pr_index.exists(), "Generated INDEX.md must be rolled back on post-index rule denial")
        self.assertEqual(
            [ev for ev in self.ledger.list_events(pr_run_id) if ev.type == "research.indexed"],
            [],
        )

        # P0 #7: Frontmatter-only summary.md with trailing whitespace AND comment-only frontmatter retry idempotently
        ws_fm_src = self.root / "ws_fm/summary.md"
        ws_fm_src.parent.mkdir(parents=True, exist_ok=True)
        ws_fm_src.write_bytes(b"---\ntitle: Trailing WS Frontmatter\n---\n   \t  \n")
        self.assertEqual(
            research.promote_research(
                self.repo, topic_ref="ws-fm-retry", create_topic=True, date="2027-01-01",
                from_paths=[ws_fm_src], on_conflict="fail",
            )["items"][0]["status"],
            "created",
        )
        self.assertEqual(
            research.promote_research(
                self.repo, topic_ref="ws-fm-retry", create_topic=True, date="2027-01-01",
                from_paths=[ws_fm_src], on_conflict="fail",
            )["items"][0]["status"],
            "unchanged",
        )

        cmt_fm_src = self.root / "cmt_fm/summary.md"
        cmt_fm_src.parent.mkdir(parents=True, exist_ok=True)
        cmt_fm_src.write_bytes(b"---\n# only a comment\n---\n")
        self.assertEqual(
            research.promote_research(
                self.repo, topic_ref="cmt-fm-retry", create_topic=True, date="2027-01-01",
                from_paths=[cmt_fm_src], on_conflict="fail",
            )["items"][0]["status"],
            "created",
        )
        self.assertEqual(
            research.promote_research(
                self.repo, topic_ref="cmt-fm-retry", create_topic=True, date="2027-01-01",
                from_paths=[cmt_fm_src], on_conflict="fail",
            )["items"][0]["status"],
            "unchanged",
        )

        # P1 #8: qa_closeout._sync_research_index syncs INDEX.md for APFS case-alias committed files
        wt_ai = self._branch_worktree("hf-apfs-auto-index")
        self.write(
            wt_ai / "DOCS/RESEARCH/2027-01-01-apfsidx/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-apfsidx\ntitle: APFS Auto Index\ndate: 2027-01-01\nstatus: active\n---\n# APFS\n",
        )
        is_ci_fs = (wt_ai / "docs/research/2027-01-01-apfsidx/SUMMARY.md").exists()
        if is_ci_fs:
            ai_base = self.git("rev-parse", "HEAD", cwd=wt_ai)
            self.git("add", "-f", "DOCS/RESEARCH/2027-01-01-apfsidx/SUMMARY.md", cwd=wt_ai)
            self.git("commit", "-qm", "Commit APFS uppercase research", cwd=wt_ai)
            ai_notes: list[str] = []
            gen_idx = qa_closeout._sync_research_index(
                wt_ai, self.spec, "docs/research", {},
                base=ai_base, in_scope=lambda _p: True,
                git=lambda *args: qa_closeout._default_closeout_cmd(list(args), cwd=str(wt_ai)),
                note=ai_notes.append, run_id="",
            )
            self.assertIsNotNone(gen_idx, ai_notes)
            self.assertTrue((wt_ai / "docs/research/INDEX.md").is_file())
            self.assertIn("APFS Auto Index", (wt_ai / "docs/research/INDEX.md").read_text(encoding="utf-8"))

        # P1 #10: research.topic_slug traversal '../other-notes' fails strict config and never escapes in worker briefing
        bad_slug_policy = ResearchPolicy.from_dict({"topicSlug": "../other-notes"})
        with self.assertRaises(research.ResearchConfigError):
            research.resolve_research_root(self.repo, spec_policy=bad_slug_policy, strict_config=True)
        bad_spec = ExecutionSpec(
            "task-bad-slug", "proj", str(self.repo), "Bad slug", "Do not escape",
            research=bad_slug_policy,
        )
        ex_bs = HerdrFleetWorkerExecutor(bad_spec, ledger=self.ledger)
        dir_text = ex_bs._research_persistence_directive(
            "", runner="codex", role="worker", readonly=False,
            allowed_paths=["docs/research/**"], work_dir=str(self.repo),
        )
        self.assertIn("docs/research/<YYYY-MM-DD>-<slug>/", dir_text)
        self.assertNotIn("../other-notes", dir_text)
        direct_bad = research.build_worker_research_persistence_directive(
            research_dir="docs/research", runner="codex",
            allowed_paths=["docs/research/**"], topic_dir="docs/research/../other-notes/",
        )
        self.assertIn("docs/research/<YYYY-MM-DD>-<slug>/", direct_bad)
        self.assertNotIn("../other-notes", direct_bad)

    def test_vrd_a639_all_nine_defects(self):
        from types import SimpleNamespace
        from hflow import delivery, qa_closeout, repo_rules, v1_driver
        from hflow.executor import HerdrFleetWorkerExecutor

        # P0 #1: Malformed entry (C:/* or empty string) anywhere in allowed_paths fails closed
        # even when an earlier literal entry (web/[id].tsx) would otherwise match.
        for bad_scope in (["web/[id].tsx", "C:/*"], ["web/[id].tsx", ""], ["web/[id].tsx", "   "]):
            self.assertFalse(qa_closeout._allowed_research_path("web/[id].tsx", bad_scope), bad_scope)
            self.assertFalse(delivery._path_in_allowed("web/[id].tsx", bad_scope), bad_scope)

        # P0 #2: Lock resolution rejects ordinary non-Git gitdir targets, embedded NUL pointers
        # (raising ResearchError, never raw ValueError), and unreachable GIT_DIR even when .git exists.
        plain_dir = self.root / "plain-not-git"
        plain_dir.mkdir()
        fake_wt = self.root / "fake-wt-plain"
        fake_wt.mkdir()
        (fake_wt / ".git").write_text(f"gitdir: {plain_dir}\n", encoding="utf-8")
        with self.assertRaisesRegex(research.ResearchError, "not a valid non-symlink Git directory"):
            research._resolve_repo_lock_path(fake_wt, self.home)

        nul_wt = self.root / "fake-wt-nul"
        nul_wt.mkdir()
        (nul_wt / ".git").write_bytes(b"gitdir: /tmp/bad\x00path\n")
        with self.assertRaisesRegex(research.ResearchError, "NUL"):
            research._resolve_repo_lock_path(nul_wt, self.home)

        # P0 #4 (vrd-7195): Ambient GIT_DIR is ignored so lock selection matches _run_git (same checkout -> same lock)
        with patch.dict(os.environ, {"GIT_DIR": str(self.root / "missing-git-dir")}):
            self.assertEqual(
                research._resolve_repo_lock_path(self.repo, self.home),
                (self.repo / ".git" / "hflow-research.lock").resolve(),
            )

        # P0 #4: Delivery _commit_worktree rechecks closeout rules after generating INDEX.md,
        # rolls back INDEX.md on denial, and does NOT emit research.indexed.
        wt_dlv = self._branch_worktree("hf-dlv-closeout-rule")
        self.write(
            wt_dlv / "docs/research/2027-01-01-dlvrule/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-dlvrule\ntitle: Delivery Rule\ndate: 2027-01-01\nstatus: active\n---\n# Dlv\n",
        )
        self.git("add", "-f", "docs/research/2027-01-01-dlvrule/SUMMARY.md", cwd=wt_dlv)
        self.git("commit", "-qm", "Commit dlv research", cwd=wt_dlv)
        dlv_idx = wt_dlv / "docs/research/INDEX.md"
        if dlv_idx.exists():
            dlv_idx.unlink()
        dlv_run_id = self.record_run("run-dlv-closeout-rule")["run_id"]
        engine = delivery.DeliveryEngine(ledger=self.ledger)
        dlv_res = delivery.DeliveryResult(
            delivery_id="dlv-closeout-rule",
            run_id=dlv_run_id,
            repo_path=str(self.repo),
            branch="hf-dlv-closeout-rule",
            target_branch="main",
            target="local_commit",
        )
        seen_stages: list[str] = []

        def reject_closeout_on_index(_repo, **kwargs):
            stage = kwargs.get("stage", "")
            seen_stages.append(stage)
            if stage == "closeout" and (Path(kwargs["work_dir"]) / "docs/research/INDEX.md").exists():
                return SimpleNamespace(
                    stage=stage, passed=False, blocked=True,
                    summary="closeout rule forbids INDEX.md", matched_packs=[], results=[],
                )
            return SimpleNamespace(stage=stage, passed=True, blocked=False, summary="ok", matched_packs=[], results=[])

        with patch.object(repo_rules, "evaluate_repo_rules", side_effect=reject_closeout_on_index):
            ok_c, err_c = engine._commit_worktree(
                self.spec, str(wt_dlv), dlv_res, rule_stages=("closeout",),
            )
        self.assertFalse(ok_c)
        self.assertIn("closeout rule forbids INDEX.md", err_c)
        self.assertIn("closeout", seen_stages)
        self.assertFalse(dlv_idx.exists())
        self.assertEqual([ev for ev in self.ledger.list_events(dlv_run_id) if ev.type == "research.indexed"], [])

        # P0 #5: Denial rollback preserves concurrently modified INDEX.md and never follows symlinked parent
        rb_dir = self.repo / "docs/research"
        rb_dir.mkdir(parents=True, exist_ok=True)
        rb_idx = rb_dir / "INDEX.md"
        _, w_stat, w_sha = research._atomic_write_contained_with_stat(
            self.repo, ("docs", "research", "INDEX.md"), b"# Generated V1\n",
        )
        # Concurrent writer saves a different INDEX.md before rollback runs -> rollback must NOT overwrite/delete it
        tmp_conc = rb_dir / ".conc-idx"
        tmp_conc.write_bytes(b"# Concurrently Saved Index\n")
        os.replace(tmp_conc, rb_idx)
        self.assertFalse(
            research._rollback_index_if_unchanged(
                self.repo, "docs/research",
                written_stat=w_stat, written_sha256=w_sha, had_before=False, prior_bytes=None,
            )
        )
        self.assertEqual(rb_idx.read_bytes(), b"# Concurrently Saved Index\n")

        # Symlinked parent directory cannot redirect rollback unlink outside worktree
        outside_dir = self.root / "outside-target"
        outside_dir.mkdir()
        outside_victim = outside_dir / "INDEX.md"
        outside_victim.write_bytes(b"# Outside Victim\n")
        v_st = os.lstat(outside_victim)
        v_stat = (v_st.st_dev, v_st.st_ino, v_st.st_size, v_st.st_mtime_ns)
        v_sha = hashlib.sha256(b"# Outside Victim\n").hexdigest()
        sym_parent = self.repo / "sym_research"
        os.symlink(outside_dir, sym_parent)
        try:
            self.assertFalse(
                research._rollback_index_if_unchanged(
                    self.repo, "sym_research",
                    written_stat=v_stat, written_sha256=v_sha,
                    had_before=False, prior_bytes=None,
                )
            )
            self.assertTrue(outside_victim.exists())
        finally:
            sym_parent.unlink()

        # P0 #6: APFS alias auto-index works with a REAL allowlist (docs/research/**)
        wt_apfs_scope = self._branch_worktree("hf-apfs-real-scope")
        self.write(
            wt_apfs_scope / "DOCS/RESEARCH/2027-01-01-apfsscope/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-apfsscope\ntitle: APFS Scoped\ndate: 2027-01-01\nstatus: active\n---\n# Scoped\n",
        )
        if (wt_apfs_scope / "docs/research/2027-01-01-apfsscope/SUMMARY.md").exists():
            sc_base = self.git("rev-parse", "HEAD", cwd=wt_apfs_scope)
            self.git("add", "-f", "DOCS/RESEARCH/2027-01-01-apfsscope/SUMMARY.md", cwd=wt_apfs_scope)
            self.git("commit", "-qm", "Commit APFS scoped research", cwd=wt_apfs_scope)
            sc_notes: list[str] = []
            gen_sc = qa_closeout._sync_research_index(
                wt_apfs_scope, self.spec, "docs/research", {},
                base=sc_base,
                in_scope=lambda p: qa_closeout._allowed_research_path(p, ["docs/research/**"]),
                git=lambda *args: qa_closeout._default_closeout_cmd(list(args), cwd=str(wt_apfs_scope)),
                note=sc_notes.append, run_id="",
            )
            self.assertIsNotNone(gen_sc, sc_notes)
            self.assertIn("APFS Scoped", (wt_apfs_scope / "docs/research/INDEX.md").read_text(encoding="utf-8"))

        # P0 #7: Committed deletion of the ONLY research change still triggers index refresh
        wt_del = self._branch_worktree("hf-committed-del-idx")
        self.write(
            wt_del / "docs/research/2027-01-01-todelete/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-todelete\ntitle: Delete Me\ndate: 2027-01-01\nstatus: active\n---\n# Del\n",
        )
        research.sync_index(wt_del)
        self.git("add", "-f", "docs/research/2027-01-01-todelete/SUMMARY.md", "docs/research/INDEX.md", cwd=wt_del)
        self.git("commit", "-qm", "Add topic and index", cwd=wt_del)
        del_base = self.git("rev-parse", "HEAD", cwd=wt_del)
        self.git("rm", "-q", "docs/research/2027-01-01-todelete/SUMMARY.md", cwd=wt_del)
        self.git("commit", "-qm", "Delete research topic only", cwd=wt_del)
        del_notes: list[str] = []
        gen_del = qa_closeout._sync_research_index(
            wt_del, self.spec, "docs/research", {},
            base=del_base, in_scope=lambda _p: True,
            git=lambda *args: qa_closeout._default_closeout_cmd(list(args), cwd=str(wt_del)),
            note=del_notes.append, run_id="",
        )
        self.assertIsNotNone(gen_del, del_notes)
        self.assertNotIn("Delete Me", (wt_del / "docs/research/INDEX.md").read_text(encoding="utf-8"))

        # P0 #9: Backtick-prefixed traversal slug '`..' is rejected strictly and never renders docs/research/../
        tick_slug = "`.."
        with self.assertRaises(research.ResearchPathError):
            research.validate_topic_slug_hint(tick_slug)
        tick_policy = ResearchPolicy.from_dict({"topicSlug": tick_slug})
        with self.assertRaises(research.ResearchConfigError):
            research.resolve_research_root(self.repo, spec_policy=tick_policy, strict_config=True)
        tick_spec = ExecutionSpec("task-tick-slug", "proj", str(self.repo), "Tick slug", "Reject", research=tick_policy)
        ex_tick = HerdrFleetWorkerExecutor(tick_spec, ledger=self.ledger)
        d_ex = ex_tick._research_persistence_directive(
            "", runner="codex", role="worker", readonly=False,
            allowed_paths=["docs/research/**"], work_dir=str(self.repo),
        )
        self.assertIn("docs/research/<YYYY-MM-DD>-<slug>/", d_ex)
        self.assertNotIn("docs/research/../", d_ex)
        d_direct = research.build_worker_research_persistence_directive(
            research_dir="docs/research", runner="codex",
            allowed_paths=["docs/research/**"], topic_dir="docs/research/`../",
        )
        self.assertIn("docs/research/<YYYY-MM-DD>-<slug>/", d_direct)
        self.assertNotIn("docs/research/../", d_direct)
        # Also verify v1_driver path
        self.write(self.repo / ".hflow/research.json", json.dumps({"topicSlug": tick_slug}) + "\n")
        try:
            d_v1 = v1_driver._build_launch_research_directive(
                "", runner="codex", role="worker", readonly=False,
                allowed_paths=["docs/research/**"], work_dir=str(self.repo), extra_env={},
            )
            self.assertIn("docs/research/<YYYY-MM-DD>-<slug>/", d_v1)
            self.assertNotIn("docs/research/../", d_v1)
        finally:
            (self.repo / ".hflow/research.json").unlink(missing_ok=True)

    def test_vrd_7195_inplace_rollback_local_merge_release_symlink_gitdir_drive_long_root_and_dirty_alias(self):
        from types import SimpleNamespace
        from hflow import delivery, qa_closeout, repo_rules

        # P0 #1: In-place modification to INDEX.md during rollback (before os.replace) is preserved,
        # never overwritten or deleted, and sync_index returns pre-publication written_stat/written_sha256.
        rb_dir = self.repo / "docs/research"
        rb_dir.mkdir(parents=True, exist_ok=True)
        rb_idx = rb_dir / "INDEX.md"
        _, w_stat, w_sha = research._atomic_write_contained_with_stat(
            self.repo, ("docs", "research", "INDEX.md"), b"# Generated Index\n",
        )
        real_fsync = os.fsync
        mutated_inplace = {"done": False}

        def mutate_index_inplace_during_rollback(fd):
            real_fsync(fd)
            if not mutated_inplace["done"]:
                mutated_inplace["done"] = True
                # In-place write to the SAME inode during rollback staging!
                with rb_idx.open("r+b") as handle:
                    handle.seek(0)
                    handle.write(b"# Concurrent In-Place Save\n")
                    handle.truncate()

        with patch.object(os, "fsync", side_effect=mutate_index_inplace_during_rollback):
            rolled_back = research._rollback_index_if_unchanged(
                self.repo, "docs/research",
                written_stat=w_stat, written_sha256=w_sha,
                had_before=True, prior_bytes=b"# Prior Old Index\n",
            )
        self.assertFalse(rolled_back)
        self.assertEqual(rb_idx.read_bytes(), b"# Concurrent In-Place Save\n")

        # P0 #2: local_merge delivery delegates rule_stages=['closeout', 'release'] to run_closeout so
        # a required release rule rejecting generated INDEX.md blocks merge and rolls back INDEX.md.
        wt_lm = self._branch_worktree("hf-lm-release-rule")
        self.write(
            wt_lm / "docs/research/2027-01-01-lmrel/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-lmrel\ntitle: LM Release\ndate: 2027-01-01\nstatus: active\n---\n# LM\n",
        )
        self.git("add", "-f", "docs/research/2027-01-01-lmrel/SUMMARY.md", cwd=wt_lm)
        self.git("commit", "-qm", "Add LM research doc", cwd=wt_lm)
        lm_idx = wt_lm / "docs/research/INDEX.md"
        if lm_idx.exists():
            lm_idx.unlink()
        lm_run_id = self.record_run("run-lm-release-rule")["run_id"]
        lm_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "LM release check", "Recheck release stage",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        seen_lm_stages: list[str] = []

        def reject_release_on_index(_repo, **kwargs):
            stage = kwargs.get("stage", "")
            seen_lm_stages.append(stage)
            if stage == "release" and (Path(kwargs["work_dir"]) / "docs/research/INDEX.md").exists():
                return SimpleNamespace(
                    stage=stage, passed=False, blocked=True,
                    summary="release rule forbids generated INDEX.md", matched_packs=[], results=[],
                    to_dict=lambda: {
                        "stage": stage, "passed": False, "blocked": True,
                        "summary": "release rule forbids generated INDEX.md", "matched_packs": [], "results": [],
                    },
                )
            return SimpleNamespace(
                stage=stage, passed=True, blocked=False, summary="ok", matched_packs=[], results=[],
                to_dict=lambda: {
                    "stage": stage, "passed": True, "blocked": False,
                    "summary": "ok", "matched_packs": [], "results": [],
                },
            )

        with patch.object(repo_rules, "evaluate_repo_rules", side_effect=reject_release_on_index):
            res_lm = run_closeout(
                lm_spec, repo_path=str(self.repo), work_dir=str(wt_lm),
                work_branch="hf-lm-release-rule", target_branch="main", apply=True,
                run_id=lm_run_id, ledger=self.ledger,
                rule_stages=("closeout", "release"),
            )
        self.assertFalse(res_lm.ok)
        self.assertIn("release rule forbids generated INDEX.md", res_lm.summary)
        self.assertIn("release", seen_lm_stages)
        self.assertFalse(lm_idx.exists())

        # Also verify DeliveryEngine.deliver() passes rule_stages=['closeout', 'release'] to run_closeout for local_merge
        from hflow.contracts import DeliveryPolicy
        captured_closeout_stages: list[Any] = []
        orig_run_closeout = qa_closeout.run_closeout

        def spy_run_closeout(*args, **kwargs):
            captured_closeout_stages.append(kwargs.get("rule_stages"))
            return orig_run_closeout(*args, **kwargs)

        for target_mode in ("local_merge", "push_branch"):
            captured_closeout_stages.clear()
            dlv_lm_spec = ExecutionSpec(
                self.spec.task_id, self.spec.project, str(self.repo), f"{target_mode} deliver stage pass",
                f"Deliver {target_mode}",
                delivery=DeliveryPolicy(
                    autonomy="judge", target=target_mode, required_gates=["release"], notify_inbox=False,
                ),
                target_branch="main",
            )
            dlv_lm_engine = delivery.DeliveryEngine(ledger=self.ledger)
            lm_sha = self.git("rev-parse", "HEAD", cwd=wt_lm)
            with (
                patch.object(repo_rules, "evaluate_repo_rules", side_effect=reject_release_on_index),
                patch.object(qa_closeout, "run_closeout", side_effect=spy_run_closeout),
            ):
                dlv_lm_res = dlv_lm_engine.deliver(
                    dlv_lm_spec,
                    repo_path=str(self.repo),
                    work_dir=str(wt_lm),
                    work_branch="hf-lm-release-rule",
                    target_branch="main",
                    subject_sha=lm_sha,
                    gates={"verify": {"passed": True, "subject_sha": lm_sha}, "qa": {"passed": True}},
                    primary_runner="codex",
                    available_runners=["codex", "claude"],
                    run_id=lm_run_id,
                    approve=True,
                )
            self.assertFalse(dlv_lm_res.ok, target_mode)
            self.assertEqual(captured_closeout_stages, [["closeout", "release"]], target_mode)
            self.assertFalse(lm_idx.exists(), target_mode)

        # P0 #3: Symlinked gitdir pointer (both leaf and intermediate symlink parent) is rejected
        # before resolve, and NUL .git pointer never raises raw ValueError in resolve_research_root.
        if os.sep == "/":
            sym_git_target = self.root / "sym-to-git"
            os.symlink(self.repo / ".git", sym_git_target)
            sym_wt = self.root / "wt-sym-gitdir"
            sym_wt.mkdir()
            (sym_wt / ".git").write_text(f"gitdir: {sym_git_target}\n", encoding="utf-8")
            with self.assertRaisesRegex(research.ResearchError, "symbolic link|non-symlink"):
                research._resolve_repo_lock_path(sym_wt, self.home)

            sym_parent = self.root / "sym-parent-dir"
            os.symlink(self.repo, sym_parent)
            sym_parent_wt = self.root / "wt-sym-parent-gitdir"
            sym_parent_wt.mkdir()
            (sym_parent_wt / ".git").write_text(f"gitdir: {sym_parent / '.git'}\n", encoding="utf-8")
            with self.assertRaisesRegex(research.ResearchError, "symbolic link component"):
                research._resolve_repo_lock_path(sym_parent_wt, self.home)

            nul_ptr_wt = self.root / "wt-nul-public"
            nul_ptr_wt.mkdir()
            (nul_ptr_wt / ".git").write_bytes(b"gitdir: /tmp/bad\x00dir\n")
            res_nul = research.resolve_research_root(nul_ptr_wt, home=self.home, strict_config=False)
            self.assertEqual(res_nul.relative_dir, "docs/research")

        # P0 #5: ./C:/notes after matching literal web/[id].tsx fails closed in both scope matchers
        for bad_drive_scope in (["web/[id].tsx", "./C:/notes"], ["web/[id].tsx", "a/C:/notes"]):
            self.assertFalse(qa_closeout._allowed_research_path("web/[id].tsx", bad_drive_scope), bad_drive_scope)
            self.assertFalse(delivery._path_in_allowed("web/[id].tsx", bad_drive_scope), bad_drive_scope)

        # P0 #6: Long research root (>200 chars total with topic_dir) is NEVER truncated mid-path
        long_root = "/".join(["segment1234567890"] * 12)  # 215 chars
        long_topic_dir = f"{long_root}/2027-01-01-study/"
        long_directive = research.build_worker_research_persistence_directive(
            research_dir=long_root, runner="codex", allowed_paths=[f"{long_root}/**"], topic_dir=long_topic_dir,
        )
        self.assertIn(f"`{long_topic_dir}`", long_directive)

        # P1 #8: Dirty APFS alias file under DOCS/RESEARCH/... is accepted under docs/research/** allowlist
        wt_dirty_alias = self._branch_worktree("hf-dirty-apfs-alias")
        self.write(
            wt_dirty_alias / "DOCS/RESEARCH/2027-01-01-dalias/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-dalias\ntitle: Dirty Alias\ndate: 2027-01-01\nstatus: active\n---\n# DA\n",
        )
        if (wt_dirty_alias / "docs/research/2027-01-01-dalias/SUMMARY.md").exists():
            norm_alias = qa_closeout._normalize_research_alias_path(
                wt_dirty_alias, "docs/research", "DOCS/RESEARCH/2027-01-01-dalias/SUMMARY.md",
            )
            self.assertEqual(norm_alias, "docs/research/2027-01-01-dalias/SUMMARY.md")
            self.assertTrue(qa_closeout._allowed_research_path(norm_alias, ["docs/research/**"]))
            self.assertTrue(delivery._path_in_allowed(norm_alias, ["docs/research/**"]))

    def test_vrd_64e0_all_eight_defects(self):
        from types import SimpleNamespace
        from hflow import config_ui, contracts, delivery, qa_closeout, repo_rules

        # P0 #1 + P1 #6: Public sync_index returns snapshot_out (had_before, prior_bytes, written_stat,
        # written_sha256); rollback preserves (a) same-size & same-mtime in-place edit (digest-only catch)
        # AND (b) atomic os.replace performed DURING the final digest hash (both restore & unlink branches).
        self.write(
            self.repo / "docs/research/2027-01-01-snap/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-snap\ntitle: Snap Study\ndate: 2027-01-01\nstatus: active\n---\n# Snap\n",
        )
        idx_path = self.repo / "docs/research/INDEX.md"
        if idx_path.exists():
            idx_path.unlink()
        snap_new: dict[str, Any] = {}
        sync_res = research.sync_index(self.repo, snapshot_out=snap_new)
        self.assertTrue(sync_res["updated"])
        self.assertFalse(snap_new["had_before"])
        self.assertIsNone(snap_new["prior_bytes"])
        self.assertEqual(snap_new["written_stat"], sync_res["written_stat"])
        self.assertEqual(snap_new["written_sha256"], sync_res["written_sha256"])

        # (a) Same-size, same-mtime in-place overwrite during rollback (caught ONLY by SHA-256 recheck!)
        orig_bytes = idx_path.read_bytes()
        orig_st = idx_path.stat()
        flipped = (b"X" if orig_bytes[:1] != b"X" else b"Y") + orig_bytes[1:]
        self.assertEqual(len(flipped), len(orig_bytes))
        real_fsync = os.fsync
        did_same_stat_edit = {"done": False}

        def same_size_mtime_edit(fd):
            real_fsync(fd)
            if not did_same_stat_edit["done"]:
                did_same_stat_edit["done"] = True
                with idx_path.open("r+b") as handle:
                    handle.seek(0)
                    handle.write(flipped)
                os.utime(idx_path, ns=(orig_st.st_atime_ns, orig_st.st_mtime_ns))

        with patch.object(os, "fsync", side_effect=same_size_mtime_edit):
            rb_same = research._rollback_index_if_unchanged(
                self.repo, "docs/research",
                written_stat=snap_new["written_stat"], written_sha256=snap_new["written_sha256"],
                had_before=True, prior_bytes=b"# Stale Prior\n",
            )
        self.assertFalse(rb_same)
        self.assertEqual(idx_path.read_bytes(), flipped)

        # (b) Atomic os.replace onto INDEX.md DURING the FINAL digest os.read (both restore & unlink branches)
        # Note: had_before=True hashes from a REAL existing prior file before sync_index, and
        # had_before=False injects during the 2nd (final) hash right before os.unlink.
        for had_before_flag in (True, False):
            if idx_path.exists():
                idx_path.unlink()
            if had_before_flag:
                idx_path.write_bytes(b"# Real Existing Prior Notes\n")
            snap_r: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap_r)
            self.assertEqual(snap_r["had_before"], had_before_flag)
            real_read = os.read
            replaced_during_hash = {"count": 0}
            target_read_call = 2  # Production hashes twice in BOTH restore and unlink branches

            def atomic_replace_during_read(fd, n):
                data = real_read(fd, n)
                if data:
                    replaced_during_hash["count"] += 1
                    if replaced_during_hash["count"] == target_read_call:
                        tmp_new = idx_path.with_name(".atomic-newer-index")
                        tmp_new.write_bytes(b"# Atomic Concurrent Save During Final Hash\n")
                        os.replace(tmp_new, idx_path)
                return data

            with patch.object(os, "read", side_effect=atomic_replace_during_read):
                rb_res = research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap_r["written_stat"], written_sha256=snap_r["written_sha256"],
                    had_before=snap_r["had_before"],
                    prior_bytes=snap_r["prior_bytes"],
                )
            self.assertFalse(rb_res, f"had_before={had_before_flag}")
            self.assertEqual(idx_path.read_bytes(), b"# Atomic Concurrent Save During Final Hash\n")

        # P0 #2: Editor saves INDEX.md right before sync_index reads it -> rule denial rolls back to
        # the editor's save instead of stale pre-sync bytes or deleting INDEX.md.
        wt_stale = self._branch_worktree("hf-stale-rollback")
        self.write(
            wt_stale / "docs/research/2027-01-01-stalerb/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-stalerb\ntitle: Stale RB\ndate: 2027-01-01\nstatus: active\n---\n# S\n",
        )
        self.git("add", "-f", "docs/research/2027-01-01-stalerb/SUMMARY.md", cwd=wt_stale)
        self.git("commit", "-qm", "Add stale RB doc", cwd=wt_stale)
        stale_idx = wt_stale / "docs/research/INDEX.md"
        if stale_idx.exists():
            stale_idx.unlink()
        editor_saved_bytes = b"# Editor Concurrent Notes Before Sync\n"
        orig_sync_index = research.sync_index
        injected_editor_save = {"done": False}

        def sync_after_editor_save(repo_arg, **kwargs):
            if not injected_editor_save["done"]:
                injected_editor_save["done"] = True
                stale_idx.parent.mkdir(parents=True, exist_ok=True)
                stale_idx.write_bytes(editor_saved_bytes)
            return orig_sync_index(repo_arg, **kwargs)

        def deny_on_generated_block(_repo, **kwargs):
            p = Path(kwargs["work_dir"]) / "docs/research/INDEX.md"
            if p.exists() and research.INDEX_START_MARKER in p.read_text(encoding="utf-8"):
                return SimpleNamespace(
                    stage=kwargs.get("stage", ""), passed=False, blocked=True,
                    summary="rule denies generated block", matched_packs=[], results=[],
                )
            return SimpleNamespace(
                stage=kwargs.get("stage", ""), passed=True, blocked=False,
                summary="ok", matched_packs=[], results=[],
            )

        stale_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Stale RB check", "Check snapshot",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        with (
            patch.object(research, "sync_index", side_effect=sync_after_editor_save),
            patch.object(repo_rules, "evaluate_repo_rules", side_effect=deny_on_generated_block),
        ):
            res_stale = run_closeout(
                stale_spec, repo_path=str(self.repo), work_dir=str(wt_stale),
                work_branch="hf-stale-rollback", target_branch="main", apply=True,
                run_id=self.record_run("run-stale-rb")["run_id"], ledger=self.ledger,
            )
        self.assertFalse(res_stale.ok)
        self.assertTrue(stale_idx.exists())
        self.assertEqual(stale_idx.read_bytes(), editor_saved_bytes)

        # P0 #3: gitdir pointers with symlink or nonexistent parent traversal before '..' are rejected
        # (matching Git, never collapsed away by os.path.normpath).
        if os.sep == "/":
            elsewhere = self.root / "elsewhere-sub"
            elsewhere.mkdir()
            trav_wt = self.root / "wt-trav-sym"
            trav_wt.mkdir()
            os.symlink(elsewhere, trav_wt / "symdir")
            (trav_wt / ".git").write_text(f"gitdir: symdir/../../{self.repo.name}/.git\n", encoding="utf-8")
            with self.assertRaisesRegex(research.ResearchError, "symbolic link component"):
                research._resolve_repo_lock_path(trav_wt, self.home)

            missing_wt = self.root / "wt-trav-missing"
            missing_wt.mkdir()
            (missing_wt / ".git").write_text(f"gitdir: nonexistent/../../{self.repo.name}/.git\n", encoding="utf-8")
            with self.assertRaisesRegex(research.ResearchError, "inaccessible"):
                research._resolve_repo_lock_path(missing_wt, self.home)

        # P0 #4: Unique handwritten notes outside generated sentinel block in a losing worktree's root
        # INDEX.md are salvaged by BOTH salvage_worktree_research AND CLI closeout cleanup (never
        # silently discarded), while purely generated root INDEX.md is skipped.
        wt_notes = self._branch_worktree("hf-root-notes-loser")
        research.sync_index(wt_notes)
        notes_idx = wt_notes / "docs/research/INDEX.md"
        notes_idx.write_text(
            notes_idx.read_text(encoding="utf-8") + "\n## Unique Handwritten Notes\nKeep these findings!\n",
            encoding="utf-8",
        )
        run_notes = self.record_run("run-root-notes-salvage")
        salvage_notes = research.salvage_worktree_research(
            wt_notes, ledger=self.ledger, run_id=run_notes["run_id"],
            task_id="task-notes", attempt_id="att-notes", base_sha=self.base,
        )
        self.assertTrue(salvage_notes["salvaged"])
        self.assertTrue(salvage_notes["complete"])
        self.assertEqual(salvage_notes["files"], ["docs/research/INDEX.md"])

        wt_cli_notes = self._branch_worktree("hf-cli-root-notes-loser")
        research.sync_index(wt_cli_notes)
        cli_notes_idx = wt_cli_notes / "docs/research/INDEX.md"
        cli_notes_bytes = (
            cli_notes_idx.read_text(encoding="utf-8") + "\n## CLI Loser Handwritten Notes\nDo not drop!\n"
        ).encode("utf-8")
        cli_notes_idx.write_bytes(cli_notes_bytes)
        cli_run_id = self.record_run("run-cli-root-notes")["run_id"]
        self.ledger.register_attempt(
            cli_run_id, "task-cli-notes", "att-cli-notes", runner="codex",
            work_dir=str(wt_cli_notes), branch="hf-cli-root-notes-loser",
            status="completed",
        )
        from hflow import cli as hflow_cli
        cli_run = self.ledger.get_run(cli_run_id)
        cleanup_fn = hflow_cli._build_run_cleanup_fn(
            self.ledger.list_attempts(cli_run_id),
            repo_path=str(self.repo),
            main_work_dir=str(self.repo),
            ledger=self.ledger,
            run=cli_run,
            research_policy=contracts.ResearchPolicy(),
        )
        self.assertIsNotNone(cleanup_fn)
        cleanup_res = cleanup_fn()
        self.assertEqual(cleanup_res["errors"], [])
        self.assertFalse(wt_cli_notes.exists())
        cli_manifests = self.ledger.list_manifests(cli_run_id)
        self.assertEqual(len(cli_manifests), 1)
        self.assertEqual([Path(e.uri).name for e in cli_manifests[0].entries], ["INDEX.md"])
        self.assertEqual(Path(cli_manifests[0].entries[0].uri).read_bytes(), cli_notes_bytes)

        # P1 #5: Release Judge / enforce_delivery_guardrails accepts dirty APFS alias under docs/research/**
        wt_judge_alias = self._branch_worktree("hf-judge-apfs-alias")
        self.write(
            wt_judge_alias / "DOCS/RESEARCH/2027-01-01-jalias/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-jalias\ntitle: Judge Alias\ndate: 2027-01-01\nstatus: active\n---\n# JA\n",
        )
        if (wt_judge_alias / "docs/research/2027-01-01-jalias/SUMMARY.md").exists():
            judge_spec = ExecutionSpec(
                self.spec.task_id, self.spec.project, str(self.repo), "Judge APFS alias", "Verify alias",
                paths=["docs/research/**"],
                target_branch="main",
            )
            judge_verdict = delivery.run_release_judge(
                spec=judge_spec,
                policy={"autonomy": "judge", "target": "local_commit", "min_confidence": 0.7},
                repo_path=str(self.repo),
                work_dir=str(wt_judge_alias),
                subject_sha=self.git("rev-parse", "HEAD", cwd=wt_judge_alias),
                gates={"verify": {"passed": True}, "qa": {"passed": True}},
                primary_runner="codex",
                available_runners=["codex", "claude"],
                invoke_judge_fn=lambda _r, _p, _w: json.dumps({
                    "decision": "ship", "confidence": 0.95, "rationale": "clean alias",
                    "dirty_tree_isolation": "clean",
                }),
            )
            self.assertEqual(judge_verdict.decision, "ship", judge_verdict.escalation_reasons)
            self.assertNotIn("dirty_unrelated_wip_conflict", judge_verdict.escalation_reasons)

        # P1 #7: ./C:/notes is rejected by normalize_research_root_dir, validate_relative_research_dir,
        # and Config Center set_research; even if a hand-edited config.json stores a bad default_dir,
        # explicit --research-dir still resolves cleanly while bare resolution still fails closed.
        self.assertEqual(contracts.normalize_research_root_dir("./C:/notes"), "")
        self.assertEqual(contracts.normalize_research_root_dir("a/C:/notes"), "")
        with self.assertRaises(research.ResearchPathError):
            research.validate_relative_research_dir("./C:/notes")
        cfg_file = self.home / "config.json"
        with self.assertRaisesRegex(ValueError, "default_dir"):
            config_ui.apply_config_mutation("set_research", {"default_dir": "./C:/notes"}, config_path=cfg_file)
        cfg_file.write_text(json.dumps({"research": {"default_dir": "C:/notes"}}), encoding="utf-8")
        override_res = research.resolve_research_root(
            self.repo, cli_research_dir="docs/studies", home=self.home, strict_config=True,
        )
        self.assertEqual(override_res.relative_dir, "docs/studies")
        self.assertEqual(override_res.source, "cli")
        with self.assertRaises(research.ResearchPathError):
            research.resolve_research_root(self.repo, home=self.home, strict_config=True)
        cfg_file.unlink(missing_ok=True)

    def test_vrd_c3ff_all_nine_defects(self):
        import time
        from hflow import delivery, prune as hflow_prune, qa_closeout

        # P0 #1: In-place save AFTER final os.read returns old bytes (preserving size AND mtime via
        # os.utime) is caught via st_ctime_ns in BOTH restore (had_before=True) and unlink (had_before=False).
        self.write(
            self.repo / "docs/research/2027-01-01-ctime/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-ctime\ntitle: Ctime Study\ndate: 2027-01-01\nstatus: active\n---\n# C\n",
        )
        idx_path = self.repo / "docs/research/INDEX.md"
        for had_before_flag in (True, False):
            if idx_path.exists():
                idx_path.unlink()
            if had_before_flag:
                idx_path.write_bytes(b"# Existing Prior Header\n")
            snap: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap)
            self.assertEqual(len(snap["written_stat"]), 5)
            gen_bytes = idx_path.read_bytes()
            gen_st = idx_path.stat()
            mutated = (b"Z" if gen_bytes[:1] != b"Z" else b"Q") + gen_bytes[1:]
            self.assertEqual(len(mutated), len(gen_bytes))
            real_read = os.read
            seen_reads = {"n": 0}

            def inplace_after_final_read(fd, n):
                data = real_read(fd, n)
                if data:
                    seen_reads["n"] += 1
                    if seen_reads["n"] == 2:
                        time.sleep(0.002)
                        with idx_path.open("r+b") as h:
                            h.seek(0)
                            h.write(mutated)
                        os.utime(idx_path, ns=(gen_st.st_atime_ns, gen_st.st_mtime_ns))
                return data

            with patch.object(os, "read", side_effect=inplace_after_final_read):
                rb = research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap["written_stat"], written_sha256=snap["written_sha256"],
                    had_before=snap["had_before"], prior_bytes=snap["prior_bytes"],
                    index_name=snap["index_name"],
                )
            self.assertFalse(rb, f"had_before={had_before_flag}")
            self.assertEqual(idx_path.read_bytes(), mutated)

        # P0 #2: Same-size, same-mtime in-place save between sync_index read and os.replace triggers
        # conflict retry via st_ctime_ns so the new notes are preserved AND recorded in snapshot_out.
        base_header = b"# Notes AAAA\n"
        edited_header = b"# Notes BBBB\n"
        self.assertEqual(len(base_header), len(edited_header))
        idx_path.write_bytes(base_header)
        base_st = idx_path.stat()
        real_atomic = research._atomic_write_contained_with_stat
        injected = {"done": False}
        calls = {"n": 0}

        def edit_before_first_replace(*args, **kwargs):
            calls["n"] += 1
            if not injected["done"]:
                injected["done"] = True
                time.sleep(0.002)
                with idx_path.open("r+b") as h:
                    h.seek(0)
                    h.write(edited_header)
                os.utime(idx_path, ns=(base_st.st_atime_ns, base_st.st_mtime_ns))
            return real_atomic(*args, **kwargs)

        snap_retry: dict[str, Any] = {}
        with patch.object(research, "_atomic_write_contained_with_stat", side_effect=edit_before_first_replace):
            research.sync_index(self.repo, snapshot_out=snap_retry)
        self.assertGreaterEqual(calls["n"], 2)
        self.assertEqual(snap_retry["prior_bytes"], edited_header)
        self.assertIn(b"# Notes BBBB", idx_path.read_bytes())

        # P0 #3: Legacy non-UTF-8 (Latin-1) handwritten bytes outside sentinels round-trip verbatim.
        latin1_prefix = b"# Caf\xe9 Notes\n\n"
        idx_path.write_bytes(
            latin1_prefix
            + research.INDEX_START_MARKER.encode("ascii")
            + b"\nold\n"
            + research.INDEX_END_MARKER.encode("ascii")
            + b"\nFooter \xfc\n"
        )
        research.sync_index(self.repo)
        rebuilt_bytes = idx_path.read_bytes()
        self.assertIn(b"Caf\xe9 Notes", rebuilt_bytes)
        self.assertIn(b"Footer \xfc", rebuilt_bytes)
        self.assertNotIn("\ufffd".encode("utf-8"), rebuilt_bytes)

        # P0 #4: prune._destination_matches_sha rejects an in-place same-size/same-mtime edit during hashing.
        promo_file = self.write(self.repo / "docs/research/2027-01-01-ctime/note.md", "Original payload 1234\n")
        orig_payload = promo_file.read_bytes()
        orig_sha = hashlib.sha256(orig_payload).hexdigest()
        promo_st = promo_file.stat()
        tampered = b"Tampered payload 5678\n"
        self.assertEqual(len(tampered), len(orig_payload))
        real_open_contained = research.open_regular_contained_nofollow
        open_calls = {"n": 0}

        def tamper_before_live_check(root_arg, parts_arg, **kwargs):
            open_calls["n"] += 1
            if open_calls["n"] == 2:
                time.sleep(0.002)
                with promo_file.open("r+b") as h:
                    h.seek(0)
                    h.write(tampered)
                os.utime(promo_file, ns=(promo_st.st_atime_ns, promo_st.st_mtime_ns))
            return real_open_contained(root_arg, parts_arg, **kwargs)

        with patch.object(research, "open_regular_contained_nofollow", side_effect=tamper_before_live_check):
            self.assertFalse(
                hflow_prune._matches_promoted_destination(
                    str(self.repo), "docs/research/2027-01-01-ctime/note.md", orig_sha,
                )
            )

        # P1 #5: Markdown-significant indentation change in handwritten root INDEX.md is preserved;
        # an index generated from an empty file is NOT misclassified as handwritten.
        wt_indent = self._branch_worktree("hf-indent-root")
        idx_indent = wt_indent / "docs/research/INDEX.md"
        idx_indent.parent.mkdir(parents=True, exist_ok=True)
        idx_indent.write_text("", encoding="utf-8")
        research.sync_index(wt_indent)
        self.assertFalse(research.root_index_has_custom_content(wt_indent, "docs/research/INDEX.md", "docs/research"))
        # Commit a paragraph baseline, then indent it by 4 spaces (Markdown code block).
        base_para = "plain_code_line()\n\n" + idx_indent.read_text(encoding="utf-8")
        idx_indent.write_text(base_para, encoding="utf-8")
        self.git("add", "-f", "docs/research/INDEX.md", cwd=wt_indent)
        self.git("commit", "-qm", "Baseline paragraph", cwd=wt_indent)
        indent_base_sha = self.git("rev-parse", "HEAD", cwd=wt_indent)
        idx_indent.write_text("    " + base_para, encoding="utf-8")
        self.assertTrue(
            research.root_index_has_custom_content(
                wt_indent, "docs/research/INDEX.md", "docs/research", base_sha=indent_base_sha,
            )
        )

        # P1 #7: audit_run_research reports handwritten root INDEX.md in secondary_worktrees AND
        # QA primary cleanup salvages/preserves it.
        run_aud = self.record_run("run-aud-root-notes")["run_id"]
        self.ledger.register_attempt(
            run_aud, "task-aud-notes", "att-aud-notes", runner="codex",
            work_dir=str(wt_indent), branch="hf-indent-root", status="completed",
        )
        aud_report = research.audit_run_research(
            self.repo, ledger=self.ledger, run_id=run_aud, base_sha=indent_base_sha,
        )
        self.assertTrue(aud_report["has_activity"])
        self.assertEqual(len(aud_report["secondary_worktrees"]), 1)
        self.assertEqual(aud_report["secondary_worktrees"][0]["files"], ["docs/research/INDEX.md"])

        # QA primary worktree preservation when ledger/run_id absent and ignored handwritten root
        # INDEX.md exists (stays uncommitted across commit -> _ensure_primary_worktree_salvaged must preserve worktree).
        wt_qa_prim = self._branch_worktree("hf-qa-prim-root-notes")
        self.write(wt_qa_prim / ".gitignore", "docs/research/INDEX.md\n")
        self.git("add", ".gitignore", cwd=wt_qa_prim)
        self.git("commit", "-qm", "Ignore root INDEX.md", cwd=wt_qa_prim)
        prim_idx = wt_qa_prim / "docs/research/INDEX.md"
        prim_idx.parent.mkdir(parents=True, exist_ok=True)
        prim_idx.write_text("", encoding="utf-8")
        research.sync_index(wt_qa_prim)
        prim_idx.write_text(prim_idx.read_text(encoding="utf-8") + "\nCustom Primary Note\n", encoding="utf-8")
        prim_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "QA primary notes", "Keep custom notes",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            target_branch="main",
        )
        prim_res = run_closeout(
            prim_spec, repo_path=str(self.repo), work_dir=str(wt_qa_prim),
            work_branch="hf-qa-prim-root-notes", target_branch="main", apply=True,
            run_id="", ledger=None,
        )
        self.assertTrue(prim_res.ok)
        self.assertTrue(wt_qa_prim.exists())
        self.assertIn("unsalvaged research file", prim_res.summary)

        # P1 #6: Tracked lowercase docs/research/index.md on APFS is refreshed and committed by BOTH
        # qa_closeout.run_closeout AND delivery.DeliveryEngine._commit_worktree.
        wt_lc = self._branch_worktree("hf-lowercase-index")
        self.write(
            wt_lc / "docs/research/index.md",
            "# Lowercase Tracked Index\n\n"
            + research.INDEX_START_MARKER + "\nold\n" + research.INDEX_END_MARKER + "\n",
        )
        self.git("add", "-f", "docs/research/index.md", cwd=wt_lc)
        self.git("commit", "-qm", "Track lowercase index.md", cwd=wt_lc)
        self.write(
            wt_lc / "docs/research/2027-01-01-lcstudy/SUMMARY.md",
            "---\ntopic_id: 2027-01-01-lcstudy\ntitle: Lowercase Study\ndate: 2027-01-01\nstatus: active\n---\n# LC\n",
        )
        self.git("add", "-f", "docs/research/2027-01-01-lcstudy/SUMMARY.md", cwd=wt_lc)
        self.git("commit", "-qm", "Add lcstudy topic", cwd=wt_lc)
        lc_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Lowercase index refresh", "Commit index.md",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        lc_res = run_closeout(
            lc_spec, repo_path=str(self.repo), work_dir=str(wt_lc),
            work_branch="hf-lowercase-index", target_branch="main", apply=True,
            run_id=self.record_run("run-lc-index")["run_id"], ledger=self.ledger,
        )
        self.assertTrue(lc_res.ok, lc_res.summary)
        committed_lc = self.git("show", f"{lc_res.commit_sha}:docs/research/index.md", cwd=wt_lc)
        self.assertIn("2027-01-01-lcstudy", committed_lc)
        self.assertEqual(self.git("status", "--porcelain", cwd=wt_lc), "")

        wt_dlv_lc = self._branch_worktree("hf-dlv-lowercase-index")
        self.write(
            wt_dlv_lc / "docs/research/2027-01-02-dlvlc/SUMMARY.md",
            "---\ntopic_id: 2027-01-02-dlvlc\ntitle: Delivery Lowercase\ndate: 2027-01-02\nstatus: active\n---\n# DLC\n",
        )
        self.git("add", "-f", "docs/research/2027-01-02-dlvlc/SUMMARY.md", cwd=wt_dlv_lc)
        self.git("commit", "-qm", "Add dlvlc topic", cwd=wt_dlv_lc)
        dlv_lc_run = self.record_run("run-dlv-lc")["run_id"]
        dlv_lc_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "Delivery LC index", "Commit index.md",
            target_branch="main",
        )
        dlv_lc_engine = delivery.DeliveryEngine(ledger=self.ledger)
        dlv_lc_result = delivery.DeliveryResult(
            delivery_id="dlv-lc-idx", run_id=dlv_lc_run, repo_path=str(self.repo),
            branch="hf-dlv-lowercase-index", target_branch="main",
            target="local_commit", autonomy="judge",
        )
        ok_dlv_lc, err_dlv_lc = dlv_lc_engine._commit_worktree(dlv_lc_spec, str(wt_dlv_lc), dlv_lc_result)
        self.assertTrue(ok_dlv_lc, err_dlv_lc)
        committed_dlv_lc = self.git("show", f"{dlv_lc_result.commit_sha}:docs/research/index.md", cwd=wt_dlv_lc)
        self.assertIn("2027-01-02-dlvlc", committed_dlv_lc)
        self.assertEqual(self.git("status", "--porcelain", cwd=wt_dlv_lc), "")

        # P2 #8: Valid machine-level topic_slug is preserved when --research-dir overrides invalid default_dir.
        cfg_file = self.home / "config.json"
        cfg_file.write_text(
            json.dumps({"research": {"default_dir": "C:/notes", "topic_slug": "machine-topic"}}),
            encoding="utf-8",
        )
        try:
            ov = research.resolve_research_root(
                self.repo, cli_research_dir="docs/studies", home=self.home, strict_config=True,
            )
            self.assertEqual(ov.relative_dir, "docs/studies")
            self.assertEqual(ov.effective_policy["topic_slug"], "machine-topic")
        finally:
            cfg_file.unlink(missing_ok=True)

    def test_vrd_b769_all_nine_defects(self):
        import stat
        import time
        from types import SimpleNamespace
        from hflow import memory as hflow_memory, prune as hflow_prune, repo_rules

        # P0 #1: Project-local HFLOW_HOME where promoted research destination points to the artifact's
        # own storage inode: promote refuses self-promotion, AND even with a pre-recorded self-pointing
        # event, plan_prune and apply_prune BOTH refuse to delete the only surviving copy.
        local_home = self.repo / ".hflow-local"
        local_ledger = Ledger(db_path=local_home / "ledger.db", runs_root=local_home / "runs")
        local_mem = hflow_memory.SharedMemory(local_ledger)
        self_run_id = "run-self-promo"
        local_ledger.create_run(self.spec, run_id=self_run_id, base_sha=self.base)
        local_ledger.update_run_status(self_run_id, "completed")
        src_img = local_ledger.run_dir(self_run_id) / "only-copy.png"
        src_img.parent.mkdir(parents=True, exist_ok=True)
        src_img.write_bytes(b"\x89PNG\r\n\x1a\nONLY-COPY-BYTES")
        manifest = local_mem.publish_artifact(
            self_run_id, "task-self", "att-self", base_sha=self.base, subject_sha=self.base,
            files=[("figure", src_img)],
        )
        artifact_file = Path(manifest.entries[0].uri)
        artifact_rel = artifact_file.relative_to(self.repo).as_posix()
        artifact_parent_rel = artifact_file.parent.parent.relative_to(self.repo).as_posix()
        topic_folder_name = artifact_file.parent.name
        with self.assertRaisesRegex(research.ResearchPathError, "own storage path"):
            research.promote_research(
                self.repo,
                topic_ref=topic_folder_name,
                cli_research_dir=artifact_parent_rel,
                from_run=self_run_id,
                assets_subdir="",
                ledger=local_ledger,
                home=local_home,
            )
        # Even if a legacy/hand-crafted research.promoted event points to the artifact's own path,
        # plan_prune and apply_prune refuse to delete the only surviving copy (distinct inode required).
        local_ledger.append_event(
            self_run_id, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [artifact_rel],
                "sha256s": [manifest.entries[0].sha256],
            },
        )
        old_ts = time.time() - 90 * 86400
        os.utime(artifact_file, (old_ts, old_ts))
        policy_prune_self = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, runs_dir=local_home / "runs",
            include_media=True, include_tmp=False, include_scratch=False,
            include_rule_evidence=False, include_terminals=False, include_finished_terminals=False,
            include_evolve=False,
        )
        plan_self = hflow_prune.plan_prune(policy_prune_self, ledger=local_ledger)
        self.assertEqual([i.path for i in plan_self.items if i.kind == "media"], [])
        self.assertFalse(
            hflow_prune._matches_promoted_destination(
                str(self.repo), artifact_rel, manifest.entries[0].sha256,
                source_dev_ino=(artifact_file.stat().st_dev, artifact_file.stat().st_ino),
            )
        )
        manual_item = hflow_prune.PruneItem(
            kind="media", path=str(artifact_file), size_bytes=artifact_file.stat().st_size,
            age_secs=90 * 86400, reason="media_age", run_id=self_run_id,
        )
        deleted_self, _, errs_self = hflow_prune._apply_run_items(
            [manual_item],
            policy=policy_prune_self,
            research_digests={str(artifact_file): manifest.entries[0].sha256},
            research_destinations={str(artifact_file): [(str(self.repo), artifact_rel)]},
        )
        self.assertEqual(deleted_self, 0)
        self.assertTrue(errs_self)
        self.assertTrue(artifact_file.is_file())

        # P0 #2: Private 0600 INDEX.md preserves 0600 across sync_index AND rule-denied rollback;
        # newly created INDEX.md under umask 077 is 0600 (never widened to 0644).
        if os.sep == "/":
            self.write(
                self.repo / "docs/research/2027-01-01-priv/SUMMARY.md",
                "---\ntopic_id: 2027-01-01-priv\ntitle: Private Mode\ndate: 2027-01-01\nstatus: active\n---\n# P\n",
            )
            priv_idx = self.repo / "docs/research/INDEX.md"
            priv_idx.write_bytes(b"# Secret 0600 Notes\n")
            os.chmod(priv_idx, 0o600)
            snap_priv: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap_priv)
            self.assertEqual(stat.S_IMODE(priv_idx.stat().st_mode), 0o600)
            self.assertEqual(snap_priv["prior_mode"], 0o600)
            rb_priv = research._rollback_index_if_unchanged(
                self.repo, "docs/research",
                written_stat=snap_priv["written_stat"], written_sha256=snap_priv["written_sha256"],
                had_before=snap_priv["had_before"], prior_bytes=snap_priv["prior_bytes"],
                index_name=snap_priv["index_name"], prior_mode=snap_priv["prior_mode"],
            )
            self.assertTrue(rb_priv)
            self.assertEqual(stat.S_IMODE(priv_idx.stat().st_mode), 0o600)

            priv_idx.unlink()
            old_umask = os.umask(0o077)
            try:
                research.sync_index(self.repo)
            finally:
                os.umask(old_umask)
            self.assertEqual(stat.S_IMODE(priv_idx.stat().st_mode), 0o600)
            priv_idx.unlink()
        # and bare unquoted markers separated by U+2028 raise ResearchError instead of wiping prose.
        u2028_code = (
            f"# Guide\n\nInline `{research.INDEX_START_MARKER}\u2028keep prose\u2028{research.INDEX_END_MARKER}`.\n"
        )
        self.assertIsNone(research._validate_index_sentinels(u2028_code))
        u2028_bare = (
            f"# Guide\n\n{research.INDEX_START_MARKER}\u2028handwritten prose\u2028{research.INDEX_END_MARKER}\n"
        )
        with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
            research._validate_index_sentinels(u2028_bare)

        # P0 #4 + P1 #6 (lowercase rollback) + P1 #9 (event index_path):
        # Tracked lowercase docs/research/index.md MISSING from working tree -> sync writes lowercase
        # index.md (not uppercase INDEX.md), closeout commits it cleanly, emits lowercase index_path in
        # research.indexed event, and rule denial rolls back cleanly on lowercase index.md.
        wt_lc_miss = self._branch_worktree("hf-lc-missing")
        self.write(
            wt_lc_miss / "docs/research/index.md",
            "# Lowercase Baseline\n\n"
            + research.INDEX_START_MARKER + "\nold\n" + research.INDEX_END_MARKER + "\n",
        )
        self.git("add", "-f", "docs/research/index.md", cwd=wt_lc_miss)
        self.git("commit", "-qm", "Track lowercase index.md", cwd=wt_lc_miss)
        self.write(
            wt_lc_miss / "docs/research/2027-01-03-lcmiss/SUMMARY.md",
            "---\ntopic_id: 2027-01-03-lcmiss\ntitle: Missing LC\ndate: 2027-01-03\nstatus: active\n---\n# M\n",
        )
        self.git("add", "-f", "docs/research/2027-01-03-lcmiss/SUMMARY.md", cwd=wt_lc_miss)
        self.git("commit", "-qm", "Add lcmiss topic", cwd=wt_lc_miss)
        # Delete the working-tree lowercase index.md before closeout
        (wt_lc_miss / "docs/research/index.md").unlink()
        lc_miss_run = self.record_run("run-lc-missing")["run_id"]
        lc_miss_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "LC missing", "Regenerate index.md",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        # First verify rule denial rolls back the recreated lowercase index.md back to missing!
        def deny_lc_index(_repo, **kwargs):
            if (Path(kwargs["work_dir"]) / "docs/research/index.md").exists():
                return SimpleNamespace(
                    stage=kwargs.get("stage", ""), passed=False, blocked=True,
                    summary="deny recreated lowercase index.md", matched_packs=[], results=[],
                )
            return SimpleNamespace(
                stage=kwargs.get("stage", ""), passed=True, blocked=False,
                summary="ok", matched_packs=[], results=[],
            )
        with patch.object(repo_rules, "evaluate_repo_rules", side_effect=deny_lc_index):
            rb_lc_res = run_closeout(
                lc_miss_spec, repo_path=str(self.repo), work_dir=str(wt_lc_miss),
                work_branch="hf-lc-missing", target_branch="main", apply=True,
                run_id=lc_miss_run, ledger=self.ledger,
            )
        self.assertFalse(rb_lc_res.ok)
        self.assertFalse((wt_lc_miss / "docs/research/index.md").exists())
        self.assertNotIn("INDEX.md", os.listdir(wt_lc_miss / "docs/research"))

        # Now run closeout cleanly -> writes lowercase index.md, emits lowercase index_path, commits clean!
        ok_lc_res = run_closeout(
            lc_miss_spec, repo_path=str(self.repo), work_dir=str(wt_lc_miss),
            work_branch="hf-lc-missing", target_branch="main", apply=True,
            run_id=lc_miss_run, ledger=self.ledger,
        )
        self.assertTrue(ok_lc_res.ok, ok_lc_res.summary)
        self.assertIn("index.md", os.listdir(wt_lc_miss / "docs/research"))
        self.assertEqual(self.git("status", "--porcelain", cwd=wt_lc_miss), "")
        idx_events = self.ledger.list_events(lc_miss_run, event_types=["research.indexed"])
        self.assertTrue(idx_events)
        self.assertEqual(idx_events[-1].payload["index_path"], "docs/research/index.md")

        # P1 #5: O(N) leading-blank normalization + moved prose across sentinel block detected as edit.
        t0 = time.monotonic()
        big_blank = ("\n" * 100_000) + "keep\n"
        self.assertEqual(research._normalize_outer_region(big_blank), "keep")
        self.assertLess(time.monotonic() - t0, 0.5)
        moved_before = f"Alpha\n\n{research.INDEX_START_MARKER}\nx\n{research.INDEX_END_MARKER}\n\n---\nBeta\n"
        moved_after = f"Alpha\n---\n{research.INDEX_START_MARKER}\nx\n{research.INDEX_END_MARKER}\n\nBeta\n"
        self.assertNotEqual(
            research._extract_index_custom_outer(moved_before),
            research._extract_index_custom_outer(moved_after),
        )

        # P1 #6 (sync_index post-read descriptor check) + P1 #7 (apply_prune source replaced during dest hash):
        # (a) In-place same-size/same-mtime edit DURING os.read inside sync_index._read_existing_index
        # triggers ResearchConflictError retry and preserves the edit.
        sync_idx = self.repo / "docs/research/INDEX.md"
        sync_idx.write_bytes(b"# ReadRace 1111\n")
        rr_st = sync_idx.stat()
        real_read = os.read
        did_rr = {"done": False}
        rr_reads = {"n": 0}

        def edit_during_sync_read(fd, n):
            data = real_read(fd, n)
            if data and b"ReadRace 1111" in data and not did_rr["done"]:
                did_rr["done"] = True
                rr_reads["n"] += 1
                time.sleep(0.002)
                with sync_idx.open("r+b") as h:
                    h.seek(0)
                    h.write(b"# ReadRace 2222\n")
                os.utime(sync_idx, ns=(rr_st.st_atime_ns, rr_st.st_mtime_ns))
            return data

        snap_rr: dict[str, Any] = {}
        with (
            patch.object(os, "read", side_effect=edit_during_sync_read),
            patch.object(
                research,
                "_atomic_write_contained_with_stat",
                wraps=research._atomic_write_contained_with_stat,
            ) as atomic_spy,
        ):
            research.sync_index(self.repo, snapshot_out=snap_rr)
        self.assertTrue(did_rr["done"])
        # Immediate post-read fstat/ctime check inside _read_existing_index retried BEFORE calling
        # _atomic_write_contained_with_stat, so the writer ran exactly once!
        self.assertEqual(atomic_spy.call_count, 1)
        self.assertEqual(snap_rr["prior_bytes"], b"# ReadRace 2222\n")
        self.assertIn(b"# ReadRace 2222", sync_idx.read_bytes())

        # (b) apply_prune end-to-end refuses deletion when destination changes in-place (same size/mtime)
        # during destination hash OR when source is replaced during destination hash.
        ext_home = self.root / "ext-prune-home"
        ext_ledger = Ledger(db_path=ext_home / "ledger.db", runs_root=ext_home / "runs")
        ext_mem = hflow_memory.SharedMemory(ext_ledger)
        ext_run = "run-ext-prune-race"
        ext_ledger.create_run(self.spec, run_id=ext_run, base_sha=self.base)
        ext_ledger.update_run_status(ext_run, "completed")
        raw_png = ext_ledger.run_dir(ext_run) / "race-fig.png"
        raw_png.parent.mkdir(parents=True, exist_ok=True)
        raw_png.write_bytes(b"\x89PNG\r\n\x1a\nRACE-FIG-AAAA")
        ext_man = ext_mem.publish_artifact(
            ext_run, "task-race", "att-race", base_sha=self.base, subject_sha=self.base,
            files=[("figure", raw_png)],
        )
        src_art = Path(ext_man.entries[0].uri)
        dest_rel = "docs/research/2027-01-01-priv/race-fig.png"
        dest_file = self.repo / dest_rel
        dest_file.parent.mkdir(parents=True, exist_ok=True)
        dest_file.write_bytes(src_art.read_bytes())
        orig_dest_st = dest_file.stat()
        ext_sha = ext_man.entries[0].sha256
        ext_ledger.append_event(
            ext_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [dest_rel],
                "sha256s": [ext_sha],
            },
        )
        os.utime(src_art, (old_ts, old_ts))
        policy_prune_ext = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, runs_dir=ext_home / "runs",
            include_media=True, include_tmp=False, include_scratch=False,
            include_rule_evidence=False, include_terminals=False, include_finished_terminals=False,
            include_evolve=False,
        )
        ext_item = hflow_prune.PruneItem(
            kind="media", path=str(src_art), size_bytes=src_art.stat().st_size,
            age_secs=90 * 86400, reason="media_age", run_id=ext_run,
        )

        # Case 1 (via public run_prune): destination mutated in-place (same size/mtime) AFTER hashing
        # completes (right before st_after_open fstat check during apply!) so ordinary digest matching
        # ALREADY passed and ONLY the post-hash st_ctime_ns check can block deletion.
        real_match = hflow_prune._matches_promoted_destination
        real_fstat = os.fstat
        mutated_dest = {"done": False}
        in_apply_dest_check = {"active": False}
        apply_dest_fstats = {"n": 0}
        dest_check_seq = {"n": 0}

        def track_apply_dest_check(*args, **kwargs):
            if kwargs.get("source_dev_ino") is not None:
                dest_check_seq["n"] += 1
                if dest_check_seq["n"] == 2:
                    in_apply_dest_check["active"] = True
                    try:
                        return real_match(*args, **kwargs)
                    finally:
                        in_apply_dest_check["active"] = False
            return real_match(*args, **kwargs)

        def mutate_dest_after_hash_before_ctime_recheck(fd):
            st_val = real_fstat(fd)
            if in_apply_dest_check["active"] and (st_val.st_dev, st_val.st_ino) == (
                orig_dest_st.st_dev, orig_dest_st.st_ino,
            ):
                apply_dest_fstats["n"] += 1
                # Call 1 = open_regular_contained_nofollow, Call 2 = st_open (pre-hash),
                # Call 3 = st_after_open (POST-hash, AFTER stream.read() hashed original bytes!).
                if apply_dest_fstats["n"] == 3 and not mutated_dest["done"]:
                    mutated_dest["done"] = True
                    time.sleep(0.002)
                    with dest_file.open("r+b") as h:
                        h.seek(0)
                        h.write(b"\x89PNG\r\n\x1a\nRACE-FIG-BBBB")
                    os.utime(dest_file, ns=(orig_dest_st.st_atime_ns, orig_dest_st.st_mtime_ns))
                    return real_fstat(fd)
            return st_val

        real_open_contained = research.open_regular_contained_nofollow
        apply_dest_opens = {"n": 0}

        def count_apply_dest_opens(*args, **kwargs):
            if in_apply_dest_check["active"]:
                apply_dest_opens["n"] += 1
            return real_open_contained(*args, **kwargs)

        with (
            patch.object(hflow_prune, "_matches_promoted_destination", side_effect=track_apply_dest_check),
            patch.object(research, "open_regular_contained_nofollow", side_effect=count_apply_dest_opens),
            patch.object(os, "fstat", side_effect=mutate_dest_after_hash_before_ctime_recheck),
        ):
            rep_c1 = hflow_prune.run_prune(policy_prune_ext, ledger=ext_ledger, apply=True)
        self.assertTrue(mutated_dest["done"])
        self.assertEqual(dest_check_seq["n"], 2)
        # Immediate post-hash descriptor check (st_after_open) returned False BEFORE reaching the
        # second open_regular_contained_nofollow pathname re-open, so apply opened dest exactly once!
        self.assertEqual(apply_dest_opens["n"], 1)
        self.assertEqual(rep_c1.deleted_count, 0)
        self.assertTrue(rep_c1.errors)
        self.assertTrue(src_art.is_file())

        # Case 2: source replaced DURING destination hash inside _verify_and_unlink_research_media
        # -> run_prune(apply=True) refuses to unlink the new source!
        dest_file.write_bytes(src_art.read_bytes())
        src_check_calls = {"n": 0}

        def replace_source_during_dest_check(*args, **kwargs):
            ok = real_match(*args, **kwargs)
            if kwargs.get("source_dev_ino") is not None:
                src_check_calls["n"] += 1
                # Call 1 is _scan_media (planning); call 2 is _verify_and_unlink_research_media (apply).
                if src_check_calls["n"] == 2:
                    tmp_src = src_art.with_name(".replaced-src.png")
                    tmp_src.write_bytes(b"\x89PNG\r\n\x1a\nNEW-UNPROMOTED")
                    os.replace(tmp_src, src_art)
            return ok

        with patch.object(hflow_prune, "_matches_promoted_destination", side_effect=replace_source_during_dest_check):
            rep_c2 = hflow_prune.run_prune(policy_prune_ext, ledger=ext_ledger, apply=True)
        self.assertEqual(src_check_calls["n"], 2)
        self.assertEqual(rep_c2.deleted_count, 0)
        self.assertTrue(any("changed during verification" in e for e in rep_c2.errors), rep_c2.errors)
        self.assertEqual(src_art.read_bytes(), b"\x89PNG\r\n\x1a\nNEW-UNPROMOTED")

        # P1 #8 + vrd-7b67 P0 #1: On macOS/Linux exclusive write uses single-syscall _rename_exclusive_at
        # (no os.link, no post-link os.unlink). In the fallback os.link path, if staging unlink fails:
        # it NEVER unlinks `leaf` by name (protecting concurrent replacements!) and raises
        # ResearchStagingCleanupError so closeout/delivery abort instead of committing an unvetted file.
        excl_target = self.repo / "docs/research/2027-01-01-priv/excl-fail.md"
        if excl_target.exists():
            excl_target.unlink()
        if os.sep == "/" and (sys.platform == "darwin" or sys.platform.startswith("linux")):
            with patch.object(os, "link", side_effect=AssertionError("rename_exclusive_at must avoid os.link")):
                research._atomic_write_contained_with_stat(
                    self.repo, ("docs", "research", "2027-01-01-priv", "excl-native.md"),
                    b"# Native Exclusive Rename\n", exclusive=True,
                )
            self.assertEqual(
                (self.repo / "docs/research/2027-01-01-priv/excl-native.md").read_bytes(),
                b"# Native Exclusive Rename\n",
            )
            with self.assertRaises(research.ResearchConflictError):
                research._atomic_write_contained_with_stat(
                    self.repo, ("docs", "research", "2027-01-01-priv", "excl-native.md"),
                    b"# Duplicate\n", exclusive=True,
                )

        real_unlink = os.unlink
        fail_staging_unlink = {"done": False}

        def replace_leaf_and_fail_staging(path_arg, *args, **kwargs):
            if str(path_arg).startswith(".hflow-research-") and not fail_staging_unlink["done"]:
                fail_staging_unlink["done"] = True
                # Concurrent writer atomically replaces excl_target right before staging unlink fails!
                tmp_conc = excl_target.with_name(".conc-replace.md")
                tmp_conc.write_bytes(b"# Concurrent Replacement Must Survive\n")
                os.replace(tmp_conc, excl_target)
                raise PermissionError("simulated staging unlink failure")
            return real_unlink(path_arg, *args, **kwargs)

        with (
            patch.object(research, "_rename_exclusive_at", return_value=False),
            patch.object(os, "unlink", side_effect=replace_leaf_and_fail_staging),
        ):
            with self.assertRaisesRegex(research.ResearchStagingCleanupError, "staging hardlink"):
                research._atomic_write_contained_with_stat(
                    self.repo, ("docs", "research", "2027-01-01-priv", "excl-fail.md"),
                    b"# Exclusive\n", exclusive=True,
                )
        # Concurrent replacement survived intact (never unlinked by name)!
        self.assertEqual(excl_target.read_bytes(), b"# Concurrent Replacement Must Survive\n")

    def test_vrd_ea3f_all_six_defects(self):
        import stat
        import time
        from hflow import memory as hflow_memory, prune as hflow_prune

        # P0 #2: Single prune run MUST NOT delete both a research artifact AND its distinct promoted
        # destination when the configured research root overlaps project-local run storage as loose media.
        overlap_home = self.repo / ".hflow-overlap"
        ov_ledger = Ledger(db_path=overlap_home / "ledger.db", runs_root=overlap_home / "runs")
        ov_mem = hflow_memory.SharedMemory(ov_ledger)
        ov_run1 = "run-ov-source"
        ov_run2 = "run-ov-loose"
        ov_ledger.create_run(self.spec, run_id=ov_run1, base_sha=self.base)
        ov_ledger.update_run_status(ov_run1, "completed")
        ov_ledger.create_run(self.spec, run_id=ov_run2, base_sha=self.base)
        ov_ledger.update_run_status(ov_run2, "completed")
        src_p = ov_ledger.run_dir(ov_run1) / "chart.png"
        src_p.parent.mkdir(parents=True, exist_ok=True)
        src_p.write_bytes(b"\x89PNG\r\n\x1a\nOVERLAP-DEST-BYTES")
        ov_man = ov_mem.publish_artifact(
            ov_run1, "task-ov", "att-ov", base_sha=self.base, subject_sha=self.base,
            files=[("figure", src_p)],
        )
        ov_src = Path(ov_man.entries[0].uri)
        # Put the distinct promoted destination inside run2's artifacts dir (looks like loose media!)
        loose_dest_dir = ov_ledger.run_dir(ov_run2) / "artifacts" / "loose-bucket"
        loose_dest_dir.mkdir(parents=True, exist_ok=True)
        ov_dest = loose_dest_dir / "chart.png"
        ov_dest.write_bytes(ov_src.read_bytes())
        ov_dest_rel = ov_dest.relative_to(self.repo).as_posix()
        ov_ledger.append_event(
            ov_run1, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [ov_dest_rel],
                "sha256s": [ov_man.entries[0].sha256],
            },
        )
        old_src_ts = time.time() - 90 * 86400
        old_dest_ts = time.time() - 80 * 86400
        os.utime(ov_src, (old_src_ts, old_src_ts))
        os.utime(ov_dest, (old_dest_ts, old_dest_ts))
        ov_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, runs_dir=overlap_home / "runs",
            include_media=True, include_tmp=False, include_scratch=False,
            include_rule_evidence=False, include_terminals=False, include_finished_terminals=False,
            include_evolve=False,
        )
        ov_rep = hflow_prune.run_prune(ov_pol, ledger=ov_ledger, apply=True)
        # Source IS pruned once destination is verified, and destination MUST survive!
        self.assertEqual(ov_rep.deleted_count, 1)
        self.assertFalse(ov_src.exists())
        self.assertTrue(ov_dest.is_file())
        self.assertEqual(ov_dest.read_bytes(), b"\x89PNG\r\n\x1a\nOVERLAP-DEST-BYTES")
        self.assertNotIn(str(ov_dest), [i.path for i in ov_rep.items])

        # P0 #3: CommonMark Type 1 raw HTML block (<pre>, <script>, <style>, <textarea>) and multi-line
        # HTML comments containing sentinel markers are ignored (handwritten prose is NEVER erased).
        pre_doc = (
            "# Docs\n\n<pre>\n"
            f"{research.INDEX_START_MARKER}\n"
            "handwritten inside pre\n"
            f"{research.INDEX_END_MARKER}\n"
            "</pre>\n"
        )
        self.assertIsNone(research._validate_index_sentinels(pre_doc))
        pre_warnings: list[str] = []
        spliced_pre = research._splice_index_document(pre_doc, f"{research.INDEX_START_MARKER}\nrow\n{research.INDEX_END_MARKER}", pre_warnings)
        self.assertIn("handwritten inside pre", spliced_pre)

        # P0 #4: Malformed lowercase index.md is caught during init_topic and promote_research preflight
        # BEFORE dry_run succeeds or any files are written/overwritten (simulate case-sensitive FS via patch).
        wt_mal = self._branch_worktree("hf-malformed-lc-preflight")
        mal_dir = wt_mal / "docs/research"
        mal_dir.mkdir(parents=True, exist_ok=True)
        mal_lc = mal_dir / "index.md"
        mal_lc.write_text(f"Broken {research.INDEX_START_MARKER} inline\n", encoding="utf-8")
        # Force case-sensitive behavior: uppercase INDEX.md raises FileNotFoundError, lowercase index.md succeeds!
        real_read_contained = research.read_regular_contained

        def case_sensitive_read(root_arg, parts_arg, **kwargs):
            if tuple(parts_arg)[-1] == "INDEX.md":
                raise FileNotFoundError("case-sensitive miss for uppercase INDEX.md")
            return real_read_contained(root_arg, parts_arg, **kwargs)

        with patch.object(research, "read_regular_contained", side_effect=case_sensitive_read):
            with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
                research.init_topic(wt_mal, slug="mal-init", date="2027-01-01", dry_run=True)
            existing_target = self.write(wt_mal / "docs/research/2027-01-01-ov/note.md", "ORIGINAL-BEFORE-OVERWRITE\n")
            src_note = self.write(self.root / "new-note.md", "REPLACEMENT-BYTES\n")
            with self.assertRaisesRegex(research.ResearchError, "Malformed research index sentinel"):
                research.promote_research(
                    wt_mal, topic_ref="2027-01-01-ov", from_paths=[src_note],
                    target_name="note.md", on_conflict="overwrite",
                )
            self.assertEqual(existing_target.read_text(encoding="utf-8"), "ORIGINAL-BEFORE-OVERWRITE\n")

        # P1 #6: Existing-file overwrite and rollback stage at 0o000 on POSIX (never granting extra
        # owner bits absent from 0400/0200) and preserve final mode 0o400 cleanly.
        if os.sep == "/":
            ro_idx = self.repo / "docs/research/INDEX.md"
            ro_idx.parent.mkdir(parents=True, exist_ok=True)
            ro_idx.write_bytes(b"# Read-Only 0400 Notes\n")
            os.chmod(ro_idx, 0o400)
            opened_modes: list[int] = []
            real_os_open = os.open

            def spy_open(path_arg, flags, mode=0o777, **kwargs):
                if (flags & os.O_CREAT) and str(path_arg).startswith((".hflow-research-", ".hflow-rollback-")):
                    opened_modes.append(mode)
                return real_os_open(path_arg, flags, mode, **kwargs)

            snap_ro: dict[str, Any] = {}
            with patch.object(os, "open", side_effect=spy_open):
                research.sync_index(self.repo, snapshot_out=snap_ro)
                self.assertEqual(stat.S_IMODE(ro_idx.stat().st_mode), 0o400)
                rb_ro = research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap_ro["written_stat"], written_sha256=snap_ro["written_sha256"],
                    had_before=snap_ro["had_before"], prior_bytes=snap_ro["prior_bytes"],
                    index_name=snap_ro["index_name"], prior_mode=snap_ro["prior_mode"],
                )
            self.assertTrue(rb_ro)
            self.assertEqual(stat.S_IMODE(ro_idx.stat().st_mode), 0o400)
            self.assertTrue(opened_modes and all(m == 0o000 for m in opened_modes), opened_modes)
            os.chmod(ro_idx, 0o644)

    def test_vrd_7b67_all_six_defects(self):
        import shutil
        import stat
        import time
        from hflow import contracts, memory as hflow_memory, prune as hflow_prune

        # P0 #1: ResearchStagingCleanupError in fallback exclusive sync_index aborts closeout
        # instead of being swallowed and committing an unvetted file.
        wt_sc = self._branch_worktree("hf-staging-cleanup-abort")
        self.write(
            wt_sc / "docs/research/2027-01-04-sc/SUMMARY.md",
            "---\ntopic_id: 2027-01-04-sc\ntitle: Staging Abort\ndate: 2027-01-04\nstatus: active\n---\n# S\n",
        )
        self.git("add", "-f", "docs/research/2027-01-04-sc/SUMMARY.md", cwd=wt_sc)
        self.git("commit", "-qm", "Add sc topic", cwd=wt_sc)
        sc_spec = ExecutionSpec(
            self.spec.task_id, self.spec.project, str(self.repo), "SC abort", "Abort on staging err",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        with patch.object(
            research, "sync_index", side_effect=research.ResearchStagingCleanupError("simulated unlink err"),
        ):
            sc_res = run_closeout(
                sc_spec, repo_path=str(self.repo), work_dir=str(wt_sc),
                work_branch="hf-staging-cleanup-abort", target_branch="main", apply=True,
                run_id=self.record_run("run-sc-abort")["run_id"], ledger=self.ledger,
            )
        self.assertFalse(sc_res.ok)
        self.assertIn("staging cleanup failed", sc_res.summary)

        # P0 #2: Public sync_index preserves handwritten prose in:
        # (a) list-contained <pre> block, (b) two list-contained multiline HTML comments with markers on
        # closing lines, and (c) CommonMark Type 1 mismatched closing tag (<pre>...</script>) followed
        # by a real generated sentinel block (which MUST be found and spliced, not hidden!).
        self.write(
            self.repo / "docs/research/2027-01-04-html/SUMMARY.md",
            "---\ntopic_id: 2027-01-04-html\ntitle: HTML Blocks\ndate: 2027-01-04\nstatus: active\n---\n# H\n",
        )
        idx_h = self.repo / "docs/research/INDEX.md"
        # (a) List-contained <pre>
        idx_h.write_text(
            "# Guide\n\n- <pre>\n"
            f"  {research.INDEX_START_MARKER}\n"
            "  list-pre handwritten prose\n"
            f"  {research.INDEX_END_MARKER}\n"
            "  </pre>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_a = idx_h.read_text(encoding="utf-8")
        self.assertIn("list-pre handwritten prose", out_a)
        self.assertIn("2027-01-04-html", out_a)

        # (b) Two list-contained multiline HTML comments with sentinel examples on their closing lines
        idx_h.write_text(
            "# Guide\n\n- <!-- example start\n"
            f"  {research.INDEX_START_MARKER}\n"
            "  between-comments prose\n"
            "- <!-- example end\n"
            f"  {research.INDEX_END_MARKER}\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_b = idx_h.read_text(encoding="utf-8")
        self.assertIn("between-comments prose", out_b)
        self.assertIn("2027-01-04-html", out_b)

        # (c) CommonMark Type 1 mismatched closing tag (<pre> closed by </script>) followed by real block
        idx_h.write_text(
            "# Guide\n\n<pre>\nraw html\n</script>\n\n"
            f"{research.INDEX_START_MARKER}\nstale-old-row\n{research.INDEX_END_MARKER}\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_c = idx_h.read_text(encoding="utf-8")
        self.assertNotIn("stale-old-row", out_c)
        self.assertEqual(out_c.count(research.INDEX_START_MARKER), 1)
        self.assertIn("2027-01-04-html", out_c)

        # P0 #3: Single run_prune(apply=True) MUST NOT delete promoted destination topic dir under
        # project-local rule-evidence/pack/ after deleting the source artifact!
        re_home = self.repo / ".hflow-re-overlap"
        re_ledger = Ledger(db_path=re_home / "ledger.db", runs_root=re_home / "runs")
        re_mem = hflow_memory.SharedMemory(re_ledger)
        re_run = "run-re-src"
        re_ledger.create_run(self.spec, run_id=re_run, base_sha=self.base)
        re_ledger.update_run_status(re_run, "completed")
        re_src_p = re_ledger.run_dir(re_run) / "fig.png"
        re_src_p.parent.mkdir(parents=True, exist_ok=True)
        re_src_p.write_bytes(b"\x89PNG\r\n\x1a\nRULE-EV-PROTECTED")
        re_man = re_mem.publish_artifact(
            re_run, "task-re", "att-re", base_sha=self.base, subject_sha=self.base,
            files=[("figure", re_src_p)],
        )
        re_src = Path(re_man.entries[0].uri)
        re_dest_dir = re_home / "rule-evidence" / "pack" / "2027-01-04-topic"
        re_dest_dir.mkdir(parents=True, exist_ok=True)
        re_dest = re_dest_dir / "fig.png"
        re_dest.write_bytes(re_src.read_bytes())
        re_dest_rel = re_dest.relative_to(self.repo).as_posix()
        re_ledger.append_event(
            re_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [re_dest_rel],
                "sha256s": [re_man.entries[0].sha256],
            },
        )
        old_ts = time.time() - 90 * 86400
        os.utime(re_src, (old_ts, old_ts))
        os.utime(re_dest, (old_ts, old_ts))
        os.utime(re_dest_dir, (old_ts, old_ts))
        re_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, rule_evidence_max_age_days=0.0, rule_evidence_max_total_mb=0.0,
            runs_dir=re_home / "runs", include_media=True, include_rule_evidence=True,
            include_tmp=False, include_scratch=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        re_rep = hflow_prune.run_prune(re_pol, ledger=re_ledger, apply=True)
        self.assertTrue(re_rep.ok, re_rep.errors)
        self.assertFalse(re_src.exists())
        self.assertTrue(re_dest.is_file())
        self.assertEqual(re_dest.read_bytes(), b"\x89PNG\r\n\x1a\nRULE-EV-PROTECTED")

        # P0 #4 + P1 #6: (a) Edited promoted copy (changed SHA-256) in overlapping run storage stays
        # protected from loose-media deletion; (b) active-run promotion whose run_dir is absent on
        # disk still protects its destination; (c) apply-time _apply_run_items enforces protection.
        ed_home = self.repo / ".hflow-ed-overlap"
        ed_ledger = Ledger(db_path=ed_home / "ledger.db", runs_root=ed_home / "runs")
        ed_run_active = "run-ed-active-nodir"
        ed_run_loose = "run-ed-loose"
        ed_ledger.create_run(self.spec, run_id=ed_run_active, base_sha=self.base)
        ed_ledger.update_run_status(ed_run_active, "running")  # Active run, NO run_dir created on disk!
        ed_ledger.create_run(self.spec, run_id=ed_run_loose, base_sha=self.base)
        ed_ledger.update_run_status(ed_run_loose, "completed")
        loose_dir = ed_ledger.run_dir(ed_run_loose) / "artifacts" / "bucket"
        loose_dir.mkdir(parents=True, exist_ok=True)
        edited_dest = loose_dir / "edited.png"
        orig_bytes = b"\x89PNG\r\n\x1a\nBEFORE-USER-EDIT"
        edited_bytes = b"\x89PNG\r\n\x1a\nAFTER-USER-EDIT!"
        edited_dest.write_bytes(edited_bytes)  # Digest differs from recorded promotion SHA!
        os.utime(edited_dest, (old_ts, old_ts))
        ed_dest_rel = edited_dest.relative_to(self.repo).as_posix()
        ed_ledger.append_event(
            ed_run_active, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [ed_dest_rel],
                "sha256s": [hashlib.sha256(orig_bytes).hexdigest()],
            },
        )
        # Remove the active run's on-disk directory so this truly exercises a directory-less active run!
        shutil.rmtree(ed_ledger.run_dir(ed_run_active))
        self.assertFalse(ed_ledger.run_dir(ed_run_active).exists())
        ed_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, runs_dir=ed_home / "runs",
            include_media=True, include_tmp=False, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        ed_rep = hflow_prune.run_prune(ed_pol, ledger=ed_ledger, apply=True)
        self.assertEqual(ed_rep.deleted_count, 0)
        self.assertTrue(edited_dest.is_file())
        self.assertEqual(edited_dest.read_bytes(), edited_bytes)
        # Apply-time direct check refuses deleting protected inode too!
        ed_st = edited_dest.stat()
        forged_media = hflow_prune.PruneItem(
            kind="media", path=str(edited_dest), size_bytes=len(edited_bytes),
            age_secs=90 * 86400, reason="age_expired", run_id=ed_run_loose,
        )
        d_cnt, _, d_errs = hflow_prune._apply_run_items(
            [forged_media], policy=ed_pol,
            protected_dest_paths={edited_dest.resolve()},
            protected_dest_inodes={(ed_st.st_dev, ed_st.st_ino)},
        )
        self.assertEqual(d_cnt, 0)
        self.assertTrue(d_errs)
        self.assertTrue(edited_dest.is_file())

        # P0 #5: Host coding-CLI homes (.grok, .omp, CODEX_HOME pointing to docs/research) rejected
        # during resolve_research_root / init_topic (even in dry_run!).
        self.assertIn(".grok", contracts.FORBIDDEN_RESEARCH_ROOTS)
        self.assertIn(".omp", contracts.FORBIDDEN_RESEARCH_ROOTS)
        for bad_cli_dir in (".grok", ".omp", "nested/.grok/notes", "nested/.omp/notes"):
            with self.assertRaises(research.ResearchPathError):
                research.init_topic(self.repo, slug="nope", cli_research_dir=bad_cli_dir, dry_run=True)
        with self.assertRaisesRegex(research.ResearchPathError, "host coding-CLI home"):
            research.init_topic(
                self.repo, slug="codex-overlap", dry_run=True,
                env={"CODEX_HOME": str(self.repo / "docs/research")},
            )
        with self.assertRaisesRegex(research.ResearchPathError, "host coding-CLI home"):
            research.init_topic(
                self.repo, slug="omp-overlap", dry_run=True,
                env={"OMP_CODING_AGENT_DIR": str(self.repo / "docs/research/agent")},
            )

        # P1 #6: 0o200 write-only file also stages at 0o000 and preserves final 0o200 mode.
        if os.sep == "/":
            wo_path = self.repo / "docs/research/2027-01-04-html/wo-file.md"
            wo_path.write_bytes(b"old\n")
            os.chmod(wo_path, 0o200)
            wo_modes: list[int] = []
            real_open_fn = os.open

            def spy_wo_open(path_arg, flags, mode=0o777, **kwargs):
                if str(path_arg).startswith(".hflow-research-"):
                    wo_modes.append(mode)
                return real_open_fn(path_arg, flags, mode, **kwargs)

            try:
                with patch.object(os, "open", side_effect=spy_wo_open):
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "2027-01-04-html", "wo-file.md"),
                        b"new\n", preserve_mode=0o200,
                    )
                self.assertEqual(wo_modes, [0o000])
                self.assertEqual(stat.S_IMODE(wo_path.stat().st_mode), 0o200)
            finally:
                os.chmod(wo_path, 0o644)

    def test_vrd_a666_all_nine_defects(self):
        import json
        import time
        from hflow import contracts, delivery as hflow_delivery, memory as hflow_memory, prune as hflow_prune

        # P0 #1: Public sync_index preserves handwritten prose in:
        # (a) ordered list-contained <pre> with 4-space continuation indent (`10. item\n    <pre>`),
        # (b) list-contained multiline comment with continuation-indented opener (`- item\n    <!--`),
        # (c) lowercase CommonMark 0.31.2 Type 4 declarations (`<!doctype ...`),
        # (d) unclosed <pre> inside a list item DOES NOT leak past the end of the list item
        #     (real generated block below is updated in place with zero duplicate appends).
        self.write(
            self.repo / "docs/research/2027-01-05-cm/SUMMARY.md",
            "---\ntopic_id: 2027-01-05-cm\ntitle: CommonMark 0312\ndate: 2027-01-05\nstatus: active\n---\n# CM\n",
        )
        idx_cm = self.repo / "docs/research/INDEX.md"

        # (a) 10. item + 4-space continuation-indented <pre>
        idx_cm.write_text(
            "# Guide\n\n10. Example item\n    <pre>\n"
            f"    {research.INDEX_START_MARKER}\n"
            "    keep-10-pre-prose\n"
            f"    {research.INDEX_END_MARKER}\n"
            "    </pre>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_10 = idx_cm.read_text(encoding="utf-8")
        self.assertIn("keep-10-pre-prose", out_10)
        self.assertIn("2027-01-05-cm", out_10)

        # (b) Continuation-indented multiline HTML comment inside list item
        idx_cm.write_text(
            "# Guide\n\n- Example item\n    <!-- multiline opener with 4-space continuation\n"
            f"  {research.INDEX_START_MARKER}\n"
            "  keep-cont-comment-prose\n"
            f"  {research.INDEX_END_MARKER}\n"
            "  -->\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_cont = idx_cm.read_text(encoding="utf-8")
        self.assertIn("keep-cont-comment-prose", out_cont)
        self.assertIn("2027-01-05-cm", out_cont)

        # (c) Lowercase Type 4 declaration (`<!doctype`)
        idx_cm.write_text(
            "# Guide\n\n<!doctype html\n"
            f"{research.INDEX_START_MARKER}\n"
            "keep-doctype-prose\n"
            "<!doctype\n"
            f"{research.INDEX_END_MARKER}\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_dt = idx_cm.read_text(encoding="utf-8")
        self.assertIn("keep-doctype-prose", out_dt)
        self.assertIn("2027-01-05-cm", out_dt)

        # (d) Unclosed <pre> inside list item ends when list item ends; repeated sync_index does not duplicate
        idx_cm.write_text(
            "# Guide\n\n- <pre>\n  unclosed inside list item\n\n"
            f"{research.INDEX_START_MARKER}\nold-generated-row\n{research.INDEX_END_MARKER}\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        research.sync_index(self.repo)
        out_leak = idx_cm.read_text(encoding="utf-8")
        self.assertIn("unclosed inside list item", out_leak)
        self.assertNotIn("old-generated-row", out_leak)
        self.assertEqual(out_leak.count(research.INDEX_START_MARKER), 1)
        self.assertEqual(out_leak.count(research.INDEX_END_MARKER), 1)

        # P0 #2 + P0 #8: Real DeliveryEngine.deliver attempt 1 (fallback staging cleanup failure, NO
        # sync_index mock!) + resume attempt 2 fails closed despite cached same-SHA 'ship' decision
        # when a blocking closeout repository rule rejects the leftover INDEX.md.
        wt_dlv = self._branch_worktree("hf-dlv-resume-block")
        self.write(
            wt_dlv / "docs/research/2027-01-05-dlv/SUMMARY.md",
            "---\ntopic_id: 2027-01-05-dlv\ntitle: Delivery Block\ndate: 2027-01-05\nstatus: active\n---\n# D\n",
        )
        self.git("add", "-f", "docs/research/2027-01-05-dlv/SUMMARY.md", cwd=wt_dlv)
        self.git("commit", "-qm", "Add dlv topic", cwd=wt_dlv)
        head_before = self.git("rev-parse", "HEAD", cwd=wt_dlv)

        dlv_home = self.root / "dlv-rule-home"
        rule_dir = dlv_home / "rules" / "no-index-pack"
        rule_dir.mkdir(parents=True, exist_ok=True)
        (rule_dir / "rule.json").write_text(
            json.dumps({
                "match": {"repo_names": [self.repo.name]},
                "stages": {
                    "closeout": {
                        "commands": [
                            "python3 -c \"import os, sys; sys.exit(1 if os.path.exists('docs/research/INDEX.md') else 0)\""
                        ]
                    }
                },
            }),
            encoding="utf-8",
        )
        dlv_ledger = Ledger(db_path=dlv_home / "ledger.db", runs_root=dlv_home / "runs")
        dlv_spec = ExecutionSpec(
            "task-dlv-resume", "proj", str(self.repo), "Deliver research", "Check resume fail-closed",
            target_branch="main",
            delivery=contracts.DeliveryPolicy.from_dict({
                "autonomy": "judge",
                "target": "local_commit",
                "required_gates": ["closeout"],
            }),
        )
        dlv_run_id = "run-dlv-resume"
        dlv_ledger.create_run(dlv_spec, run_id=dlv_run_id, base_sha=self.base)

        def _ship_judge(*_args, **_kwargs):
            return json.dumps({
                "decision": "ship",
                "confidence": 0.95,
                "rationale": "Looks good before index generation",
                "dirty_tree_isolation": "clean",
                "escalation_reasons": [],
            })

        real_unlink = os.unlink
        injected_staging_err = {"done": False}

        def fail_fallback_staging_unlink(path_arg, *args, **kwargs):
            if str(path_arg).startswith(".hflow-research-") and not injected_staging_err["done"]:
                injected_staging_err["done"] = True
                raise PermissionError("simulated fallback staging unlink error")
            return real_unlink(path_arg, *args, **kwargs)

        engine = hflow_delivery.DeliveryEngine(
            ledger=dlv_ledger,
            invoke_judge_fn=_ship_judge,
            send_inbox_fn=lambda _r: {"ok": True, "message_id": "msg-dlv"},
        )
        with (
            patch.dict(os.environ, {"HFLOW_HOME": str(dlv_home)}),
            patch.object(research, "_rename_exclusive_at", return_value=False),
            patch.object(os, "unlink", side_effect=fail_fallback_staging_unlink),
        ):
            res1 = engine.deliver(
                dlv_spec,
                repo_path=str(self.repo),
                work_dir=str(wt_dlv),
                work_branch="hf-dlv-resume-block",
                target_branch="main",
                subject_sha=head_before,
                run_id=dlv_run_id,
                available_runners=["claude"],
            )
        self.assertTrue(injected_staging_err["done"])
        self.assertFalse(res1.ok)
        self.assertEqual(res1.status, "failed")
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=wt_dlv), head_before)
        self.assertTrue((wt_dlv / "docs/research/INDEX.md").is_file())
        self.assertIn("judged", res1.completed_steps)

        # Resume attempt 2: MUST fail closed and MUST NOT commit the already-published INDEX.md!
        with patch.dict(os.environ, {"HFLOW_HOME": str(dlv_home)}):
            res2 = engine.deliver(
                dlv_spec,
                repo_path=str(self.repo),
                work_dir=str(wt_dlv),
                work_branch="hf-dlv-resume-block",
                target_branch="main",
                subject_sha=head_before,
                run_id=dlv_run_id,
                resume_delivery_id=res1.delivery_id,
                available_runners=["claude"],
            )
        self.assertFalse(res2.ok)
        self.assertEqual(res2.status, "needs_human")
        self.assertEqual(res2.decision, "ask_human")
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=wt_dlv), head_before)
        # Direct _commit_worktree also refuses to commit the leftover dirty INDEX.md when blocked by rule.
        with patch.dict(os.environ, {"HFLOW_HOME": str(dlv_home)}):
            ok_cw, err_cw = engine._commit_worktree(dlv_spec, str(wt_dlv), res2, rule_stages=("closeout",))
        self.assertFalse(ok_cw)
        self.assertTrue(err_cw)
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=wt_dlv), head_before)

        # P0 #3: Concurrent saves injected right at the swap/rename boundary are NEVER lost in:
        # (a) sync_index overwrite (had_before=True),
        # (b) _rollback_index_if_unchanged restore branch (had_before=True),
        # (c) _rollback_index_if_unchanged unlink branch (had_before=False).
        if os.sep == "/" and (sys.platform == "darwin" or sys.platform.startswith("linux")):
            # (a) Intervening save right before _rename_swap_at inside sync_index overwrite
            idx_cm.write_text("# Initial Handwritten\n", encoding="utf-8")
            real_swap = research._rename_swap_at
            raced_sync = {"done": False}

            def race_before_sync_swap(dfd, src, dst):
                if dst == "INDEX.md" and not raced_sync["done"]:
                    raced_sync["done"] = True
                    tmp_u = idx_cm.with_name(".user-concurrent-save.md")
                    tmp_u.write_text("# Concurrent User Edit Must Survive\n", encoding="utf-8")
                    os.replace(tmp_u, idx_cm)
                return real_swap(dfd, src, dst)

            with patch.object(research, "_rename_swap_at", side_effect=race_before_sync_swap):
                research.sync_index(self.repo)
            self.assertTrue(raced_sync["done"])
            final_synced = idx_cm.read_text(encoding="utf-8")
            self.assertIn("# Concurrent User Edit Must Survive", final_synced)
            self.assertIn("2027-01-05-cm", final_synced)

            # (b) Intervening save right before _rename_swap_at inside rollback restore (had_before=True)
            idx_cm.write_text("# Before Rollback\n", encoding="utf-8")
            snap_rb1: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap_rb1)
            raced_rb1 = {"done": False}

            def race_before_rb_swap(dfd, src, dst):
                if dst == "INDEX.md" and not raced_rb1["done"]:
                    raced_rb1["done"] = True
                    tmp_u = idx_cm.with_name(".user-rb1-save.md")
                    tmp_u.write_text("# Intervening Save During Rollback Restore\n", encoding="utf-8")
                    os.replace(tmp_u, idx_cm)
                return real_swap(dfd, src, dst)

            with patch.object(research, "_rename_swap_at", side_effect=race_before_rb_swap):
                ok_rb1 = research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap_rb1["written_stat"], written_sha256=snap_rb1["written_sha256"],
                    had_before=True, prior_bytes=snap_rb1["prior_bytes"],
                    index_name=snap_rb1["index_name"], prior_mode=snap_rb1["prior_mode"],
                )
            self.assertTrue(raced_rb1["done"])
            self.assertFalse(ok_rb1)
            self.assertEqual(idx_cm.read_text(encoding="utf-8"), "# Intervening Save During Rollback Restore\n")

            # (c) Intervening save right before _rename_exclusive_at inside rollback unlink (had_before=False)
            idx_cm.unlink()
            snap_rb2: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap_rb2)
            real_excl = research._rename_exclusive_at
            raced_rb2 = {"done": False}

            def race_before_rb_unlink(dfd, src, dst):
                if src == "INDEX.md" and dst.startswith(".hflow-rollback-trash-") and not raced_rb2["done"]:
                    raced_rb2["done"] = True
                    tmp_u = idx_cm.with_name(".user-rb2-save.md")
                    tmp_u.write_text("# Intervening Save During Rollback Unlink\n", encoding="utf-8")
                    os.replace(tmp_u, idx_cm)
                return real_excl(dfd, src, dst)

            with patch.object(research, "_rename_exclusive_at", side_effect=race_before_rb_unlink):
                ok_rb2 = research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap_rb2["written_stat"], written_sha256=snap_rb2["written_sha256"],
                    had_before=False, prior_bytes=None,
                    index_name=snap_rb2["index_name"],
                )
            self.assertTrue(raced_rb2["done"])
            self.assertFalse(ok_rb2)
            self.assertTrue(idx_cm.is_file())
            self.assertEqual(idx_cm.read_text(encoding="utf-8"), "# Intervening Save During Rollback Unlink\n")

        # P0 #4: Host CLI home guard rejects BOTH case aliases on APFS/Windows AND explicit override == HOME
        with self.assertRaisesRegex(research.ResearchPathError, "host coding-CLI home"):
            research.init_topic(
                self.repo, slug="home-override", dry_run=True,
                env={"HOME": str(self.root), "CODEX_HOME": str(self.root)},
            )
        if sys.platform in ("darwin", "win32"):
            with self.assertRaisesRegex(research.ResearchPathError, "host coding-CLI home"):
                research.init_topic(
                    self.repo, slug="apfs-case-alias", cli_research_dir="DOCS/NEW_CASE_RESEARCH", dry_run=True,
                    env={"CODEX_HOME": str(self.repo / "docs/new_case_research")},
                )

        # P0 #5: Recursive prune and cleanup_orphaned_tmp protect promoted destinations across APFS
        # case-variant ancestor spellings via ancestor inodes + case-folded overlap keys.
        if sys.platform == "darwin":
            case_home = self.repo / ".hflow-case-prune"
            case_ledger = Ledger(db_path=case_home / "ledger.db", runs_root=case_home / "runs")
            case_run = "run-case-promo"
            case_ledger.create_run(self.spec, run_id=case_run, base_sha=self.base)
            case_ledger.update_run_status(case_run, "completed")
            ev_dest_dir = case_home / "rule-evidence" / "pack" / "2027-01-05-topic"
            ev_dest_dir.mkdir(parents=True, exist_ok=True)
            ev_dest_file = ev_dest_dir / "fig.png"
            ev_bytes = b"\x89PNG\r\n\x1a\nCASE-ALIAS-PROTECTED"
            ev_dest_file.write_bytes(ev_bytes)
            ev_dest_rel_upper = ".HFLOW-CASE-PRUNE/RULE-EVIDENCE/PACK/2027-01-05-TOPIC/fig.png"
            case_ledger.append_event(
                case_run, "research.promoted", "coordinator",
                payload={
                    "repo_root": str(self.repo),
                    "promoted_files": [ev_dest_rel_upper],
                    "sha256s": [hashlib.sha256(ev_bytes).hexdigest()],
                },
            )
            prot_paths, prot_inodes = hflow_prune._collect_protected_research_destinations(case_ledger, {})
            self.assertTrue(hflow_prune._overlaps_protected_research(ev_dest_dir, prot_paths, prot_inodes))

            # Also verify cleanup_orphaned_tmp skips a temp dir whose active_paths entry uses uppercase spelling
            tmp_scan_root = self.root / "case-tmp-root"
            tmp_child = tmp_scan_root / "hflow-case-dir"
            (tmp_child / "sub").mkdir(parents=True, exist_ok=True)
            prot_in_tmp = tmp_scan_root / "HFLOW-CASE-DIR" / "SUB" / "report.png"
            prot_in_tmp.write_bytes(ev_bytes)
            old_ts = time.time() - 72 * 3600
            os.utime(prot_in_tmp, (old_ts, old_ts))
            os.utime(tmp_child, (old_ts, old_ts))
            tmp_res = hflow_prune.cleanup_orphaned_tmp(
                tmp_dirs=[tmp_scan_root], max_age_hours=0.0, dry_run=False,
                active_paths={str(prot_in_tmp)},
            )
            self.assertTrue(tmp_child.is_dir())
            self.assertTrue(prot_in_tmp.is_file())
            self.assertFalse(tmp_res["removed"])

        # P0 #6: Batch of 25 long paths (>18 KiB total when unchunked) chunks by UTF-8 JSON byte
        # budget so ZERO research.promoted ledger events are truncated and ALL 25 remain protected.
        long_home = self.root / ("long-home-" + "h" * 120) / ("sub-" + "s" * 120)
        long_ledger = Ledger(db_path=long_home / "ledger.db", runs_root=long_home / "runs")
        long_mem = hflow_memory.SharedMemory(long_ledger)
        long_run = "run-long-promo"
        long_ledger.create_run(self.spec, run_id=long_run, base_sha=self.base)
        long_ledger.update_run_status(long_run, "completed")
        long_src_root = long_ledger.run_dir(long_run) / "long-src"
        long_src_root.mkdir(parents=True, exist_ok=True)
        art_files: list[tuple[str, Path]] = []
        for idx_i in range(25):
            fp = long_src_root / f"finding-{idx_i:02d}-{'x' * 150}.md"
            fp.write_text(f"# Finding {idx_i}\nUnique body {idx_i}\n", encoding="utf-8")
            art_files.append(("report", fp))
        long_mem.publish_artifact(
            long_run, "task-long", "att-long", base_sha=self.base, subject_sha=self.base,
            files=art_files,
        )
        promo_long = research.promote_research(
            self.repo, topic_ref="long-batch", create_topic=True, date="2027-01-05",
            cli_research_dir=f"docs/research/{'nested-' + 'n' * 80}/{'tier-' + 't' * 80}",
            from_run=long_run, ledger=long_ledger, home=long_home,
        )
        self.assertTrue(promo_long["ok"])
        self.assertGreaterEqual(len(promo_long["event_ids"]), 2)
        promo_evts = long_ledger.list_events(long_run, event_types=["research.promoted"], limit=-1)
        self.assertEqual(len(promo_evts), len(promo_long["event_ids"]))
        parsed_targets = []
        for ev in promo_evts:
            self.assertFalse(ev.payload.get("truncated"), ev.payload)
            parsed_targets.extend(hflow_prune._parse_promotion_payload(ev.payload, fallback_repo=str(self.repo)))
        self.assertEqual(len(parsed_targets), 25)
        long_prot_paths, long_prot_inodes = hflow_prune._collect_protected_research_destinations(long_ledger, {})
        self.assertGreaterEqual(len(long_prot_paths), 25)
        self.assertTrue(len(long_prot_inodes) >= 25)

        # P0 #7: Applying prune to unrelated media in a directory whose pruned.json is a protected
        # promoted research destination MUST NOT overwrite pruned.json!
        pj_home = self.repo / ".hflow-pruned-json-prot"
        pj_ledger = Ledger(db_path=pj_home / "ledger.db", runs_root=pj_home / "runs")
        pj_run_promo = "run-pj-promo"
        pj_run_media = "run-pj-media"
        pj_ledger.create_run(self.spec, run_id=pj_run_promo, base_sha=self.base)
        pj_ledger.update_run_status(pj_run_promo, "completed")
        pj_ledger.create_run(self.spec, run_id=pj_run_media, base_sha=self.base)
        pj_ledger.update_run_status(pj_run_media, "completed")
        pj_bucket = pj_ledger.run_dir(pj_run_media) / "artifacts" / "loose-dir"
        pj_bucket.mkdir(parents=True, exist_ok=True)
        unrelated_png = pj_bucket / "old-shot.png"
        unrelated_png.write_bytes(b"\x89PNG\r\n\x1a\nUNRELATED-MEDIA")
        protected_pj = pj_bucket / "pruned.json"
        user_pj_bytes = b'{"research_result": "precious user content", "count": 42}\n'
        protected_pj.write_bytes(user_pj_bytes)
        old_ts_pj = time.time() - 90 * 86400
        os.utime(unrelated_png, (old_ts_pj, old_ts_pj))
        os.utime(protected_pj, (old_ts_pj, old_ts_pj))
        pj_ledger.append_event(
            pj_run_promo, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [protected_pj.relative_to(self.repo).as_posix()],
                "sha256s": [hashlib.sha256(user_pj_bytes).hexdigest()],
            },
        )
        pj_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, runs_dir=pj_home / "runs",
            include_media=True, include_tmp=False, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        pj_rep = hflow_prune.run_prune(pj_pol, ledger=pj_ledger, apply=True)
        self.assertTrue(pj_rep.ok, pj_rep.errors)
        self.assertFalse(unrelated_png.exists())
        self.assertTrue(protected_pj.is_file())
        self.assertEqual(protected_pj.read_bytes(), user_pj_bytes)

    def test_vrd_dbfe_all_nine_defects(self):
        import json
        import stat
        import threading
        import time
        from hflow import (
            contracts,
            delivery as hflow_delivery,
            evolve_loop as hflow_evolve,
            ledger as hflow_ledger_mod,
            memory as hflow_memory,
            prune as hflow_prune,
            worktree_gc as hflow_wt_gc,
        )

        # P0 #1 + vrd-0804 P0 #1 & #6:
        # (a) Setext heading followed immediately by ordered list starting at 10 with 4-space <pre>
        #     (4 spaces ONLY opens <pre> if Setext closed paragraph so `10.` opened a list!),
        # (b) Single-line top-level HTML comment closing paragraph before `10. Item\n    <pre>`,
        # (c) Arabic-Indic digit (`٢. <pre>` followed immediately by 2-space real sentinels) MUST NOT
        #     open an ordered list or hide the real generated block,
        # (d) CommonMark §4.6 Type 7 custom HTML tag (`<custom-widget>`) preserves prose,
        # (e) Link reference definition + `===` is NOT a Setext heading so `<custom-widget>` below
        #     cannot interrupt the `===` paragraph and real sentinels are updated in place (count == 1).
        self.write(
            self.repo / "docs/research/2027-01-06-stx/SUMMARY.md",
            "---\ntopic_id: 2027-01-06-stx\ntitle: Setext Check\ndate: 2027-01-06\nstatus: active\n---\n# S\n",
        )
        idx_stx = self.repo / "docs/research/INDEX.md"
        idx_stx.write_text(
            "Heading Title\n=============\n"
            "2. Item after setext\n"
            "    <pre>\n"
            f"   {research.INDEX_START_MARKER}\n"
            "   keep-setext-ordered-pre-prose\n"
            f"   {research.INDEX_END_MARKER}\n"
            "   </pre>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_stx = idx_stx.read_text(encoding="utf-8")
        self.assertIn("keep-setext-ordered-pre-prose", out_stx)
        self.assertIn("2027-01-06-stx", out_stx)

        # (b) Single-line top-level HTML comment closes paragraph before `2.` list + 4-space `<pre>`
        idx_stx.write_text(
            "<!-- standalone comment -->\n"
            "2. Item after comment\n"
            "    <pre>\n"
            f"   {research.INDEX_START_MARKER}\n"
            "   keep-after-single-comment-prose\n"
            f"   {research.INDEX_END_MARKER}\n"
            "   </pre>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_cmt = idx_stx.read_text(encoding="utf-8")
        self.assertIn("keep-after-single-comment-prose", out_cmt)
        self.assertIn("2027-01-06-stx", out_cmt)

        # (c) Arabic-Indic digit ٢. MUST NOT open an ordered list container (no blank line before 2-space sentinels!)
        idx_stx.write_text(
            "٢. <pre>\n"
            f"  {research.INDEX_START_MARKER}\n"
            "  old-row\n"
            f"  {research.INDEX_END_MARKER}\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        research.sync_index(self.repo)
        out_arab = idx_stx.read_text(encoding="utf-8")
        self.assertNotIn("old-row", out_arab)
        self.assertEqual(out_arab.count(research.INDEX_START_MARKER), 1)
        self.assertEqual(out_arab.count(research.INDEX_END_MARKER), 1)

        # (d) CommonMark §4.6 Type 7 custom HTML tag preserves handwritten prose inside it
        idx_stx.write_text(
            "# Guide\n\n<custom-widget data-x=\"1\">\n"
            f"{research.INDEX_START_MARKER}\n"
            "keep-type7-widget-prose\n"
            f"{research.INDEX_END_MARKER}\n"
            "</custom-widget>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_t7 = idx_stx.read_text(encoding="utf-8")
        self.assertIn("keep-type7-widget-prose", out_t7)
        self.assertIn("2027-01-06-stx", out_t7)

        # (e) Link reference definition followed by === is a paragraph (NOT Setext heading), so
        # `<custom-widget>` on next line does not open Type 7 and real sentinels are spliced cleanly
        idx_stx.write_text(
            "[ref]: https://example.com\n"
            "===\n"
            "<custom-widget>\n"
            f"{research.INDEX_START_MARKER}\n"
            "old-linkref-row\n"
            f"{research.INDEX_END_MARKER}\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        research.sync_index(self.repo)
        out_lr = idx_stx.read_text(encoding="utf-8")
        self.assertNotIn("old-linkref-row", out_lr)
        self.assertEqual(out_lr.count(research.INDEX_START_MARKER), 1)
        self.assertEqual(out_lr.count(research.INDEX_END_MARKER), 1)

        # P0 #2: Disabling auto_index_on_closeout MUST NOT bypass commit-time repository rule check
        # for an already-dirty root INDEX.md in _commit_worktree.
        wt_noauto = self._branch_worktree("hf-noauto-dirty-idx")
        self.write(wt_noauto / "docs/research/INDEX.md", "# Dirty Root Index\n")
        noauto_home = self.root / "noauto-rule-home"
        noauto_rdir = noauto_home / "rules" / "no-index-pack"
        noauto_rdir.mkdir(parents=True, exist_ok=True)
        (noauto_rdir / "rule.json").write_text(
            json.dumps({
                "match": {"repo_names": [self.repo.name]},
                "stages": {
                    "closeout": {
                        "commands": [
                            "python3 -c \"import os, sys; sys.exit(1 if os.path.exists('docs/research/INDEX.md') else 0)\""
                        ]
                    }
                },
            }),
            encoding="utf-8",
        )
        noauto_spec = ExecutionSpec(
            "task-noauto", "proj", str(self.repo), "Commit check", "Block dirty index when auto_index=False",
            target_branch="main",
            research=contracts.ResearchPolicy(auto_index_on_closeout=False),
        )
        head_noauto = self.git("rev-parse", "HEAD", cwd=wt_noauto)
        eng_noauto = hflow_delivery.DeliveryEngine()
        dlv_res_noauto = hflow_delivery.DeliveryResult(
            delivery_id="dlv-noauto", run_id="", repo_path=str(self.repo),
            subject_sha=head_noauto, branch="hf-noauto-dirty-idx", target_branch="main",
        )
        with patch.dict(os.environ, {"HFLOW_HOME": str(noauto_home)}):
            ok_na, err_na = eng_noauto._commit_worktree(
                noauto_spec, str(wt_noauto), dlv_res_noauto, rule_stages=("closeout",),
            )
        self.assertFalse(ok_na)
        self.assertTrue(err_na)
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=wt_noauto), head_noauto)

        # P0 #3: When atomic exchange is unsupported (_rename_swap_at returns False), sync_index
        # fails closed with ResearchPathError instead of falling back to racy lstat + os.replace.
        idx_stx.write_text("# Preserve On Unsupported Exchange\n", encoding="utf-8")
        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "Atomic exchange unavailable"):
                research.sync_index(self.repo)
        self.assertEqual(idx_stx.read_text(encoding="utf-8"), "# Preserve On Unsupported Exchange\n")

        # P0 #4 + vrd-0804 P0 #2 & #3:
        # (a) Boundary chmod 0644 -> 0600 right before _rename_swap_at is caught, restored, retried,
        #     and final INDEX.md keeps 0600;
        # (b) Post-exchange chmod 0644 -> 0600 AFTER swap and BEFORE final pub_st lstat marks
        #     written_stat[4] == -1 so closeout rollback refuses to undo the chmod;
        # (c) Sustained 260-save probe exceeding the 256-iteration loop bound STILL installs the
        #     newest save at INDEX.md with ZERO stranded staging files;
        # (d) Two concurrent stale hflow writers + 1 successful save serialize via _target_cas_lock
        #     (never mistaking another tentative inode for a user save or restoring stale bytes!).
        if os.sep == "/" and (sys.platform == "darwin" or sys.platform.startswith("linux")):
            idx_stx.write_text("# Chmod Boundary Test\n", encoding="utf-8")
            os.chmod(idx_stx, 0o644)
            real_swap = research._rename_swap_at
            chmod_raced = {"done": False}

            def chmod_before_swap(dfd, src, dst):
                if dst == "INDEX.md" and not chmod_raced["done"]:
                    chmod_raced["done"] = True
                    os.chmod(idx_stx, 0o600)
                return real_swap(dfd, src, dst)

            with patch.object(research, "_rename_swap_at", side_effect=chmod_before_swap):
                research.sync_index(self.repo)
            self.assertTrue(chmod_raced["done"])
            self.assertEqual(stat.S_IMODE(idx_stx.stat().st_mode), 0o600)
            os.chmod(idx_stx, 0o644)

            # (b) Post-exchange chmod AFTER swap and BEFORE post-pub lstat prevents rollback from undoing 0600
            idx_stx.write_text("# Post-Swap Chmod Base\n", encoding="utf-8")
            os.chmod(idx_stx, 0o644)
            post_chmod_done = {"done": False}

            def chmod_right_after_swap(dfd, src, dst):
                ok_sw = real_swap(dfd, src, dst)
                if ok_sw and dst == "INDEX.md" and not post_chmod_done["done"]:
                    post_chmod_done["done"] = True
                    os.chmod(idx_stx, 0o600)
                return ok_sw

            snap_post_ch: dict[str, Any] = {}
            with patch.object(research, "_rename_swap_at", side_effect=chmod_right_after_swap):
                research.sync_index(self.repo, snapshot_out=snap_post_ch)
            self.assertTrue(post_chmod_done["done"])
            self.assertEqual(stat.S_IMODE(idx_stx.stat().st_mode), 0o600)
            self.assertEqual(snap_post_ch["written_stat"][4], -1)
            self.assertFalse(research._rollback_index_if_unchanged(
                self.repo, "docs/research",
                written_stat=snap_post_ch["written_stat"], written_sha256=snap_post_ch["written_sha256"],
                had_before=True, prior_bytes=snap_post_ch["prior_bytes"],
                index_name=snap_post_ch["index_name"], prior_mode=snap_post_ch["prior_mode"],
            ))
            self.assertEqual(stat.S_IMODE(idx_stx.stat().st_mode), 0o600)
            os.chmod(idx_stx, 0o644)

            # (c) 260-save sustained race exceeding loop bound installs Save 260 with ZERO leftovers
            idx_stx.write_text("# Base Before 260 Saves\n", encoding="utf-8")
            base_st = idx_stx.stat()
            base_stat5 = (base_st.st_dev, base_st.st_ino, base_st.st_size, base_st.st_mtime_ns, base_st.st_ctime_ns)
            base_sha = hashlib.sha256(idx_stx.read_bytes()).hexdigest()
            swap_calls = {"n": 0}

            def sustained_260_saves_swap(dfd, src, dst):
                if dst == "INDEX.md":
                    swap_calls["n"] += 1
                    n = swap_calls["n"]
                    if n <= 260:
                        tmp_s = idx_stx.with_name(f".conc-save-{n}.md")
                        tmp_s.write_text(f"# Concurrent Save {n}\n", encoding="utf-8")
                        os.replace(tmp_s, idx_stx)
                return real_swap(dfd, src, dst)

            with patch.object(research, "_rename_swap_at", side_effect=sustained_260_saves_swap):
                with self.assertRaises(research.ResearchConflictError):
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "INDEX.md"),
                        b"# Staged Generated\n",
                        expected_prior_stat=base_stat5,
                        expected_prior_sha256=base_sha,
                        preserve_mode=0o644,
                    )
            self.assertEqual(swap_calls["n"], 261)
            self.assertEqual(idx_stx.read_text(encoding="utf-8"), "# Concurrent Save 260\n")
            leftovers = [p.name for p in idx_stx.parent.iterdir() if p.name.startswith(".hflow-research-")]
            self.assertEqual(leftovers, [])

            # (d) Two concurrent stale writers + third successful save: _target_cas_lock serializes
            # stale writers so the third writer's save is NEVER unlinked or replaced by stale bytes.
            idx_stx.write_text("# Common Ancestor\n", encoding="utf-8")
            anc_st = idx_stx.stat()
            anc_stat5 = (anc_st.st_dev, anc_st.st_ino, anc_st.st_size, anc_st.st_mtime_ns, anc_st.st_ctime_ns)
            anc_sha = hashlib.sha256(idx_stx.read_bytes()).hexdigest()
            w1_entered_swap = threading.Event()
            w2_started = threading.Event()
            w3_saved = {"done": False}
            results_3w: list[str] = []

            def three_writer_swap_hook(dfd, src, dst):
                if dst == "INDEX.md" and not w3_saved["done"]:
                    w3_saved["done"] = True
                    # Writer 3 saves successfully right before Writer 1's swap!
                    tmp_w3 = idx_stx.with_name(".writer3-save.md")
                    tmp_w3.write_text("# Writer 3 Winning Save\n", encoding="utf-8")
                    os.replace(tmp_w3, idx_stx)
                    w1_entered_swap.set()
                    w2_started.wait(timeout=2.0)
                return real_swap(dfd, src, dst)

            def run_stale_writer(tag: str) -> None:
                try:
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "INDEX.md"),
                        f"# Stale {tag}\n".encode("utf-8"),
                        expected_prior_stat=anc_stat5,
                        expected_prior_sha256=anc_sha,
                        preserve_mode=0o644,
                    )
                    results_3w.append(f"{tag}:ok")
                except research.ResearchConflictError:
                    results_3w.append(f"{tag}:conflict")

            with patch.object(research, "_rename_swap_at", side_effect=three_writer_swap_hook):
                t1 = threading.Thread(target=run_stale_writer, args=("W1",))
                t1.start()
                self.assertTrue(w1_entered_swap.wait(timeout=5.0))
                t2 = threading.Thread(target=run_stale_writer, args=("W2",))
                t2.start()
                time.sleep(0.05)
                w2_started.set()
                t1.join(timeout=5.0)
                t2.join(timeout=5.0)
            self.assertCountEqual(results_3w, ["W1:conflict", "W2:conflict"])
            self.assertEqual(idx_stx.read_text(encoding="utf-8"), "# Writer 3 Winning Save\n")
            leftovers_3w = [p.name for p in idx_stx.parent.iterdir() if p.name.startswith(".hflow-research-")]
            self.assertEqual(leftovers_3w, [])

        # P0 #5: Host CLI home guard rejects explicit override at filesystem root (HOME=/, CODEX_HOME=/)
        with self.assertRaisesRegex(research.ResearchPathError, "host coding-CLI home"):
            research.init_topic(
                self.repo, slug="root-codex-home", dry_run=True,
                env={"HOME": "/", "CODEX_HOME": "/"},
            )

        # P0 #6 + vrd-0804 P0 #6: Ledger-backed run_prune AND apply_run_git_gc apply-time
        # revalidation protect a clean merged checkout containing an ignored promotion outside
        # docs/research even under an APFS uppercase case alias.
        wt_case = self._branch_worktree("hf-case-ignored-promo")
        self.write(wt_case / ".gitignore", "ignored-out/\n")
        self.git("add", ".gitignore", cwd=wt_case)
        self.git("commit", "-qm", "Add gitignore", cwd=wt_case)
        self.git("merge", "--ff-only", "hf-case-ignored-promo", cwd=self.repo)
        ign_file = wt_case / "ignored-out" / "report.md"
        ign_file.parent.mkdir(parents=True, exist_ok=True)
        ign_bytes = b"# Ignored Promoted Report Outside Research Dir\n"
        ign_file.write_bytes(ign_bytes)
        upper_wt_repo = str(wt_case.parent / wt_case.name.upper()) if sys.platform == "darwin" else str(wt_case)
        upper_rel = "IGNORED-OUT/report.md" if sys.platform == "darwin" else "ignored-out/report.md"

        # (a) Full ledger-backed run_prune(apply=True) with include_tmp=True MUST keep the checkout
        wt_home = self.root / "wt-case-prune-home"
        wt_ledger = Ledger(db_path=wt_home / "ledger.db", runs_root=wt_home / "runs")
        wt_run = "run-wt-case-done"
        wt_ledger.create_run(self.spec, run_id=wt_run, base_sha=self.base)
        wt_ledger.register_attempt(
            wt_run, "task-wt", "att-wt", runner="codex", role="worker",
            work_dir=str(wt_case), branch="hf-case-ignored-promo", status="completed",
        )
        wt_ledger.update_run_status(
            wt_run, "completed",
            summary={"work_dir": str(wt_case), "work_branch": "hf-case-ignored-promo"},
        )
        wt_ledger.append_event(
            wt_run, "research.promoted", "coordinator",
            payload={
                "repo_root": upper_wt_repo,
                "promoted_files": [upper_rel],
                "sha256s": [hashlib.sha256(ign_bytes).hexdigest()],
            },
        )
        wt_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[self.root], runs_dir=wt_home / "runs",
            include_media=False, include_tmp=True, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        wt_rep = hflow_prune.run_prune(wt_pol, ledger=wt_ledger, apply=True)
        self.assertTrue(wt_rep.ok, wt_rep.errors)
        self.assertTrue(wt_case.is_dir())
        self.assertTrue(ign_file.is_file())

        # (b) Apply-time revalidation on a remove plan blocks git worktree remove when _active_paths
        # carries the APFS case alias of the promoted file inside the worktree!
        remove_plans = hflow_wt_gc.plan_run_git_gc(
            self.repo, [], target_branch="main", base_sha=self.base, discard_unmerged=False,
            extra_worktrees=[(str(wt_case), "hf-case-ignored-promo")],
        )
        self.assertEqual(len(remove_plans), 1)
        self.assertEqual(remove_plans[0].action, "remove")
        remove_plans[0]._active_paths = (str(Path(upper_wt_repo) / upper_rel),)
        reval_rep = hflow_wt_gc.apply_run_git_gc(remove_plans)
        self.assertEqual(reval_rep.removed_worktrees, [])
        self.assertTrue(any("active_path" in e for e in reval_rep.errors), reval_rep.errors)
        self.assertTrue(ign_file.is_file())

        # P0 #7 + vrd-0804 P0 #4 & #6:
        # (a) Real retros/<valid-bundle-name> with retro_keep_last=0 is protected in both run_prune
        #     AND direct _apply_run_items (asserting the exact research-protection error, not a path error!);
        # (b) Pruning an expired evolve backup MUST NOT rewrite a protected promoted evolve/queue.json!
        rb_home = self.repo / ".hflow-retro-prot"
        rb_ledger = Ledger(db_path=rb_home / "ledger.db", runs_root=rb_home / "runs")
        rb_run = "run-rb-promo"
        rb_ledger.create_run(self.spec, run_id=rb_run, base_sha=self.base)
        rb_ledger.update_run_status(rb_run, "completed")
        retro_bundle_dir = rb_home / "retros" / "retro-20270101-120000-deadbeef"
        retro_bundle_dir.mkdir(parents=True, exist_ok=True)
        rb_report = retro_bundle_dir / "report.md"
        rb_bytes = b"# Promoted Report Inside Real Retro Bundle\n"
        rb_report.write_bytes(rb_bytes)
        old_rb_ts = time.time() - 90 * 86400
        os.utime(rb_report, (old_rb_ts, old_rb_ts))
        os.utime(retro_bundle_dir, (old_rb_ts, old_rb_ts))
        # Expired evolve backup + promoted evolve/queue.json with custom user field!
        ev_dir = hflow_evolve.evolve_dir(rb_home)
        ev_backup_dir = ev_dir / hflow_evolve.EVOLVE_BACKUPS_DIRNAME / "op-expired-backup"
        ev_backup_dir.mkdir(parents=True, exist_ok=True)
        ev_bak_file = ev_backup_dir / "old.txt"
        ev_bak_file.write_text("old backup\n", encoding="utf-8")
        os.utime(ev_bak_file, (old_rb_ts, old_rb_ts))
        os.utime(ev_backup_dir, (old_rb_ts, old_rb_ts))
        ev_queue_path = ev_dir / hflow_evolve.EVOLVE_QUEUE_FILENAME
        user_queue_bytes = json.dumps({
            "schema_version": 1,
            "custom_research_field": "must-survive-backup-prune",
            "proposals": [],
            "applied_ops": [{"op_id": "op-expired-backup", "status": "applied", "backup_pruned": False}],
        }, indent=2).encode("utf-8") + b"\n"
        ev_queue_path.write_bytes(user_queue_bytes)
        rb_ledger.append_event(
            rb_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(self.repo),
                "promoted_files": [
                    rb_report.relative_to(self.repo).as_posix(),
                    ev_queue_path.relative_to(self.repo).as_posix(),
                ],
                "sha256s": [
                    hashlib.sha256(rb_bytes).hexdigest(),
                    hashlib.sha256(user_queue_bytes).hexdigest(),
                ],
            },
        )
        rb_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0,
            retro_max_age_days=0.0, retro_max_total_mb=0.0, retro_keep_last=0,
            evolve_queue_keep_last=0, evolve_queue_max_age_days=0.0,
            runs_dir=rb_home / "runs", include_media=False, include_tmp=False,
            include_scratch=False, include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=True,
        )
        rb_rep = hflow_prune.run_prune(rb_pol, ledger=rb_ledger, apply=True)
        self.assertTrue(rb_rep.ok, rb_rep.errors)
        # Expired backup IS pruned, while protected retro_bundle AND promoted evolve/queue.json survive intact!
        self.assertFalse(ev_backup_dir.exists())
        self.assertTrue(rb_report.is_file())
        self.assertEqual(ev_queue_path.read_bytes(), user_queue_bytes)

        # Direct _apply_run_items rejects the valid retro bundle specifically due to promoted research protection!
        rb_prot_paths, rb_prot_inodes = hflow_prune._collect_protected_research_destinations(rb_ledger, {})
        forged_rb = hflow_prune.PruneItem(
            kind="retro_bundle", path=str(retro_bundle_dir), size_bytes=len(rb_bytes),
            age_secs=90 * 86400, reason="retro_expired",
        )
        rb_del, _, rb_errs = hflow_prune._apply_run_items(
            [forged_rb], evolve_homes=(rb_home.resolve(),), policy=rb_pol,
            protected_dest_paths=rb_prot_paths, protected_dest_inodes=rb_prot_inodes,
        )
        self.assertEqual(rb_del, 0)
        self.assertTrue(
            any("containing promoted research destination" in e for e in rb_errs),
            rb_errs,
        )
        self.assertTrue(rb_report.is_file())

        # P0 #8 + vrd-0804 P0 #5 & #6:
        # (a) Singleton > 12 KiB budget fails closed BEFORE creating topic or touching INDEX.md;
        # (b) Ledger shrink_event_payload truncation preflight (when ledger cap < 12 KiB) ALSO fails
        #     closed BEFORE creating topic or touching INDEX.md;
        # (c) Filesystem without atomic exchange (_rename_swap_at -> False) fails closed BEFORE
        #     writing or overwriting any topic files when existing INDEX.md would be refreshed.
        ov_home = self.root / "oversize-event-home"
        ov_ledger = Ledger(db_path=ov_home / "ledger.db", runs_root=ov_home / "runs")
        ov_mem = hflow_memory.SharedMemory(ov_ledger)
        ov_run = "run-ov-12k"
        ov_ledger.create_run(self.spec, run_id=ov_run, base_sha=self.base)
        ov_ledger.update_run_status(ov_run, "completed")
        ov_src = ov_ledger.run_dir(ov_run) / "tiny.md"
        ov_src.parent.mkdir(parents=True, exist_ok=True)
        ov_src.write_text("# Tiny\n", encoding="utf-8")
        ov_mem.publish_artifact(
            ov_run, "task-ov", "att-ov", base_sha=self.base, subject_sha=self.base,
            files=[("report", ov_src)],
        )
        idx_before_ov = idx_stx.read_bytes()
        with patch.object(research, "_PROMOTE_EVENT_MAX_PAYLOAD_BYTES", 64):
            with self.assertRaisesRegex(research.ResearchError, "12 KiB promotion event payload budget"):
                research.promote_research(
                    self.repo, topic_ref="must-not-write-ov", create_topic=True, date="2027-01-06",
                    from_run=ov_run, ledger=ov_ledger, home=ov_home,
                )
        self.assertFalse((self.repo / "docs/research/2027-01-06-must-not-write-ov").exists())
        self.assertEqual(idx_stx.read_bytes(), idx_before_ov)

        # (b) Ledger shrink_event_payload truncation preflight catches truncation BEFORE any writes!
        with patch.object(hflow_ledger_mod, "MAX_EVENT_PAYLOAD_BYTES", 128):
            with self.assertRaisesRegex(research.ResearchError, "would be truncated"):
                research.promote_research(
                    self.repo, topic_ref="must-not-write-trunc", create_topic=True, date="2027-01-06",
                    from_run=ov_run, ledger=ov_ledger, home=ov_home,
                )
        self.assertFalse((self.repo / "docs/research/2027-01-06-must-not-write-trunc").exists())
        self.assertEqual(idx_stx.read_bytes(), idx_before_ov)

        # (c) Unsupported atomic exchange fails closed BEFORE writing/overwriting topic files!
        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "Atomic exchange unavailable"):
                research.promote_research(
                    self.repo, topic_ref="must-not-write-noswap", create_topic=True, date="2027-01-06",
                    from_run=ov_run, ledger=ov_ledger, home=ov_home,
                )
        self.assertFalse((self.repo / "docs/research/2027-01-06-must-not-write-noswap").exists())
        self.assertEqual(idx_stx.read_bytes(), idx_before_ov)

    def test_vrd_ed87_all_six_defects(self):
        import threading
        import time
        from hflow import memory as hflow_memory, prune as hflow_prune, worktree_gc as hflow_wt_gc

        self.write(
            self.repo / "docs/research/2027-01-07-ed87/SUMMARY.md",
            "---\ntopic_id: 2027-01-07-ed87\ntitle: ED87 Topic\ndate: 2027-01-07\nstatus: active\n---\n# ED87\n",
        )
        idx = self.repo / "docs/research/INDEX.md"

        # P0 #1: (a) NBSP (U+00A0) inside an unquoted Type 7 custom-tag attribute value preserves prose;
        # (b) backslash + space in an invalid bare link destination is NOT stripped as a link ref def,
        # so === closes the paragraph as a Setext heading and <custom-widget> opens Type 7!
        idx.write_text(
            "# Guide\n\n<custom-widget data-x=a\u00a0b>\n"
            f"{research.INDEX_START_MARKER}\n"
            "keep-nbsp-type7-prose\n"
            f"{research.INDEX_END_MARKER}\n"
            "</custom-widget>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_nbsp = idx.read_text(encoding="utf-8")
        self.assertIn("keep-nbsp-type7-prose", out_nbsp)
        self.assertIn("2027-01-07-ed87", out_nbsp)

        idx.write_text(
            "[ref]: foo\\ bar\n"
            "===\n"
            "<custom-widget>\n"
            f"{research.INDEX_START_MARKER}\n"
            "keep-bs-space-setext-type7-prose\n"
            f"{research.INDEX_END_MARKER}\n"
            "</custom-widget>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_bs = idx.read_text(encoding="utf-8")
        self.assertIn("keep-bs-space-setext-type7-prose", out_bs)
        self.assertIn("2027-01-07-ed87", out_bs)

        # P0 #2: (a) 260 consecutive concurrent saves converge via atomic swap (never os.replace!)
        # leaving Save 260 at INDEX.md with zero stranded staging files; (b) missing-file restore
        # branch when another writer creates INDEX.md before exclusive rename leaves the new save
        # intact AND unlinks the superseded staging file (zero leftovers!).
        if os.sep == "/" and (sys.platform == "darwin" or sys.platform.startswith("linux")):
            idx.write_text("# Base Before 260 Saves\n", encoding="utf-8")
            base_st = idx.stat()
            base_stat5 = (base_st.st_dev, base_st.st_ino, base_st.st_size, base_st.st_mtime_ns, base_st.st_ctime_ns)
            base_sha = hashlib.sha256(idx.read_bytes()).hexdigest()
            real_swap = research._rename_swap_at
            swap_n = {"n": 0}

            def race_260_saves(dfd, src, dst):
                if dst == "INDEX.md":
                    swap_n["n"] += 1
                    n = swap_n["n"]
                    if n <= 260:
                        tmp_s = idx.with_name(f".race-save-{n}.md")
                        tmp_s.write_text(f"# Save {n}\n", encoding="utf-8")
                        os.replace(tmp_s, idx)
                return real_swap(dfd, src, dst)

            # Clean replay: assert Save 260 lands at INDEX.md (no loop cap, zero os.replace!) and zero leftovers
            real_os_replace = os.replace
            os_replace_on_staging = {"called": False}

            def spy_replace(src, dst, *args, **kwargs):
                if str(src).startswith(".hflow-research-") and dst == "INDEX.md":
                    os_replace_on_staging["called"] = True
                return real_os_replace(src, dst, *args, **kwargs)

            with (
                patch.object(research, "_rename_swap_at", side_effect=race_260_saves),
                patch.object(os, "replace", side_effect=spy_replace),
            ):
                with self.assertRaises(research.ResearchConflictError):
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "INDEX.md"),
                        b"# Staged\n",
                        expected_prior_stat=base_stat5,
                        expected_prior_sha256=base_sha,
                        preserve_mode=0o644,
                    )
            self.assertFalse(os_replace_on_staging["called"])
            self.assertEqual(swap_n["n"], 261)
            self.assertEqual(idx.read_text(encoding="utf-8"), "# Save 260\n")
            self.assertEqual([p.name for p in idx.parent.iterdir() if p.name.startswith(".hflow-research-")], [])

            # (b) Missing-file branch during restore where another writer creates INDEX.md before exclusive rename
            idx.write_text("# Base Before Missing Branch\n", encoding="utf-8")
            m_st = idx.stat()
            m_stat5 = (m_st.st_dev, m_st.st_ino, m_st.st_size, m_st.st_mtime_ns, m_st.st_ctime_ns)
            m_sha = hashlib.sha256(idx.read_bytes()).hexdigest()
            real_excl = research._rename_exclusive_at
            m_step = {"swaps": 0}

            def swap_then_unlink_leaf(dfd, src, dst):
                if dst == "INDEX.md":
                    m_step["swaps"] += 1
                    if m_step["swaps"] == 1:
                        tmp_1 = idx.with_name(".save-before-swap1.md")
                        tmp_1.write_text("# Save 1 Before Swap1\n", encoding="utf-8")
                        real_os_replace(tmp_1, idx)
                        ok = real_swap(dfd, src, dst)
                        # Unlink INDEX.md right after swap1 so restore hits FileNotFoundError!
                        os.unlink(idx)
                        return ok
                return real_swap(dfd, src, dst)

            def create_before_excl_restore(dfd, src, dst):
                if dst == "INDEX.md" and src.startswith(".hflow-research-"):
                    # Another writer creates a brand-new INDEX.md right before exclusive rename!
                    idx.write_text("# Brand New Concurrent Creation\n", encoding="utf-8")
                return real_excl(dfd, src, dst)

            with (
                patch.object(research, "_rename_swap_at", side_effect=swap_then_unlink_leaf),
                patch.object(research, "_rename_exclusive_at", side_effect=create_before_excl_restore),
            ):
                with self.assertRaises(research.ResearchConflictError):
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "INDEX.md"),
                        b"# Staged Missing\n",
                        expected_prior_stat=m_stat5,
                        expected_prior_sha256=m_sha,
                        preserve_mode=0o644,
                    )
            self.assertEqual(idx.read_text(encoding="utf-8"), "# Brand New Concurrent Creation\n")
            self.assertEqual([p.name for p in idx.parent.iterdir() if p.name.startswith(".hflow-research-")], [])

            # P0 #3: (a) Fail closed when cross-process directory flock raises OSError (never
            # fall back to a process-local-only lock!), including on rollback while written_stat is
            # STILL valid (unmodified on disk!), then verify rollback succeeds once flock works;
            # (b) genuine serialization test proving W2 reaches _target_cas_lock and blocks while
            # W1 is paused mid-recovery with W1_staged at INDEX.md.
            idx.write_text("# Lock Fail Closed\n", encoding="utf-8")
            snap_lfc: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap_lfc)
            synced_bytes = idx.read_bytes()
            # First test rollback fail-closed while idx still has exact written_stat!
            with patch.object(research.fcntl, "flock", side_effect=OSError("flock denied")):
                self.assertFalse(research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap_lfc["written_stat"], written_sha256=snap_lfc["written_sha256"],
                    had_before=True, prior_bytes=snap_lfc["prior_bytes"],
                ))
                self.assertEqual(idx.read_bytes(), synced_bytes)
            # Once flock is healthy, the exact same written_stat rolls back cleanly!
            self.assertTrue(research._rollback_index_if_unchanged(
                self.repo, "docs/research",
                written_stat=snap_lfc["written_stat"], written_sha256=snap_lfc["written_sha256"],
                had_before=True, prior_bytes=snap_lfc["prior_bytes"],
            ))
            self.assertEqual(idx.read_bytes(), snap_lfc["prior_bytes"])
            # sync_index also fails closed when flock is denied
            with patch.object(research.fcntl, "flock", side_effect=OSError("flock denied")):
                idx.write_text("# Dirty Under Denied Lock\n", encoding="utf-8")
                with self.assertRaisesRegex(research.ResearchError, "flock denied"):
                    research.sync_index(self.repo)
                self.assertEqual(idx.read_text(encoding="utf-8"), "# Dirty Under Denied Lock\n")

            # Genuine serialization proof: pause W1 mid-recovery (after Swap 1 placed W1_staged at INDEX.md!)
            import contextlib

            idx.write_text("# Shared Ancestor\n", encoding="utf-8")
            sa_st = idx.stat()
            sa_stat5 = (sa_st.st_dev, sa_st.st_ino, sa_st.st_size, sa_st.st_mtime_ns, sa_st.st_ctime_ns)
            sa_sha = hashlib.sha256(idx.read_bytes()).hexdigest()
            w1_mid_recovery = threading.Event()
            allow_w1_finish = threading.Event()
            w2_at_lock = threading.Event()
            w2_entered_cs = threading.Event()
            w2_finished = threading.Event()
            w_outcomes: list[str] = []
            w1_swap1 = {"done": False}
            real_cas_lock = research._target_cas_lock

            @contextlib.contextmanager
            def spy_cas_lock(*args, **kwargs):
                is_w2 = threading.current_thread().name == "w2-cas"
                if is_w2:
                    w2_at_lock.set()
                with real_cas_lock(*args, **kwargs):
                    if is_w2:
                        w2_entered_cs.set()
                    yield

            def pause_w1_after_swap1(dfd, src, dst):
                if dst == "INDEX.md" and not w1_swap1["done"]:
                    w1_swap1["done"] = True
                    # External Writer 3 saves right before W1's Swap 1
                    tmp_w3 = idx.with_name(".w3-save.md")
                    tmp_w3.write_text("# External Writer 3 Save\n", encoding="utf-8")
                    real_os_replace(tmp_w3, idx)
                    ok = real_swap(dfd, src, dst)
                    # Now INDEX.md temporarily holds W1's tentative inode while W3's save is in src!
                    w1_mid_recovery.set()
                    allow_w1_finish.wait(timeout=5.0)
                    return ok
                return real_swap(dfd, src, dst)

            def run_w1():
                try:
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "INDEX.md"),
                        b"# W1 Tentative\n",
                        expected_prior_stat=sa_stat5,
                        expected_prior_sha256=sa_sha,
                        preserve_mode=0o644,
                    )
                    w_outcomes.append("W1:ok")
                except research.ResearchConflictError:
                    w_outcomes.append("W1:conflict")

            def run_w2():
                try:
                    research._atomic_write_contained_with_stat(
                        self.repo, ("docs", "research", "INDEX.md"),
                        b"# W2 Tentative\n",
                        expected_prior_stat=sa_stat5,
                        expected_prior_sha256=sa_sha,
                        preserve_mode=0o644,
                    )
                    w_outcomes.append("W2:ok")
                except research.ResearchConflictError:
                    w_outcomes.append("W2:conflict")
                finally:
                    w2_finished.set()

            with (
                patch.object(research, "_rename_swap_at", side_effect=pause_w1_after_swap1),
                patch.object(research, "_target_cas_lock", side_effect=spy_cas_lock),
            ):
                t1 = threading.Thread(target=run_w1, name="w1-cas")
                t1.start()
                self.assertTrue(w1_mid_recovery.wait(timeout=5.0))
                t2 = threading.Thread(target=run_w2, name="w2-cas")
                t2.start()
                # Deterministically prove W2 actually reached _target_cas_lock and stayed blocked!
                self.assertTrue(w2_at_lock.wait(timeout=2.0))
                self.assertFalse(w2_entered_cs.wait(timeout=0.15))
                self.assertFalse(w2_finished.is_set())
                allow_w1_finish.set()
                t1.join(timeout=5.0)
                t2.join(timeout=5.0)
            self.assertTrue(w2_entered_cs.is_set())
            self.assertCountEqual(w_outcomes, ["W1:conflict", "W2:conflict"])
            self.assertEqual(idx.read_text(encoding="utf-8"), "# External Writer 3 Save\n")
            self.assertEqual([p.name for p in idx.parent.iterdir() if p.name.startswith(".hflow-research-")], [])

        # P0 #4: Promotion recorded AFTER plan_run_git_gc (and BEFORE apply_run_git_gc) for an
        # ignored file under a custom directory inside a clean merged worktree MUST block
        # git worktree remove via live ledger reload inside prune._apply_git_gc!
        wt_late = self._branch_worktree("hf-late-promo-wt")
        self.write(wt_late / ".gitignore", "custom-out/\n")
        self.git("add", ".gitignore", cwd=wt_late)
        self.git("commit", "-qm", "Add custom-out gitignore", cwd=wt_late)
        self.git("merge", "--ff-only", "hf-late-promo-wt", cwd=self.repo)
        late_file = wt_late / "custom-out" / "findings.md"
        late_file.parent.mkdir(parents=True, exist_ok=True)
        late_bytes = b"# Late Promoted Findings Outside Research Root\n"
        late_file.write_bytes(late_bytes)

        late_home = self.root / "late-promo-home"
        late_ledger = Ledger(db_path=late_home / "ledger.db", runs_root=late_home / "runs")
        late_run = "run-late-wt"
        late_ledger.create_run(self.spec, run_id=late_run, base_sha=self.base)
        late_ledger.register_attempt(
            late_run, "task-late", "att-late", runner="codex", role="worker",
            work_dir=str(wt_late), branch="hf-late-promo-wt", status="completed",
        )
        late_ledger.update_run_status(
            late_run, "completed",
            summary={"work_dir": str(wt_late), "work_branch": "hf-late-promo-wt"},
        )
        late_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[self.root], runs_dir=late_home / "runs",
            include_media=False, include_tmp=True, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        real_apply_gc = hflow_wt_gc.apply_run_git_gc
        injected_late = {"done": False}

        def record_promo_after_plan_before_apply(plans, **kwargs):
            if plans and not injected_late["done"]:
                injected_late["done"] = True
                # Promotion hits SQLite AFTER plan_run_git_gc already planned action='remove'!
                late_ledger.append_event(
                    late_run, "research.promoted", "coordinator",
                    payload={
                        "repo_root": str(wt_late),
                        "promoted_files": ["custom-out/findings.md"],
                        "sha256s": [hashlib.sha256(late_bytes).hexdigest()],
                    },
                )
            return real_apply_gc(plans, **kwargs)

        # Pass ledger=None so run_prune opens a real _LedgerView from disk (proving reload_from_disk!)
        with patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=record_promo_after_plan_before_apply):
            late_rep = hflow_prune.run_prune(late_pol, ledger=None, apply=True)
        self.assertTrue(injected_late["done"])
        self.assertTrue(wt_late.is_dir())
        self.assertTrue(late_file.is_file())
        self.assertEqual(late_file.read_bytes(), late_bytes)
        self.assertTrue(any("active_path" in e for e in late_rep.errors), late_rep.errors)

        # P0 #5: Valid POSIX workspace whose basename ends in a space ('hflow-trailspace ') keeps
        # its exact path (never .strip()ped) in prune protection so tmp cleanup cannot delete it!
        if os.sep == "/":
            ts_scan_root = self.root / "trailspace-tmp"
            ts_ws = ts_scan_root / "hflow-trailspace "
            ts_doc = ts_ws / "docs" / "research" / "2027-01-07-ts" / "note.md"
            ts_doc.parent.mkdir(parents=True, exist_ok=True)
            ts_bytes = b"# Workspace With Trailing Space\n"
            ts_doc.write_bytes(ts_bytes)
            old_ts_sp = time.time() - 72 * 3600
            os.utime(ts_doc, (old_ts_sp, old_ts_sp))
            os.utime(ts_ws, (old_ts_sp, old_ts_sp))

            ts_home = self.root / "ts-prune-home"
            ts_ledger = Ledger(db_path=ts_home / "ledger.db", runs_root=ts_home / "runs")
            ts_run = "run-ts-space"
            ts_ledger.create_run(self.spec, run_id=ts_run, base_sha=self.base)
            ts_ledger.update_run_status(ts_run, "completed")
            ts_ledger.append_event(
                ts_run, "research.promoted", "coordinator",
                payload={
                    "repo_root": str(ts_ws),
                    "promoted_files": ["docs/research/2027-01-07-ts/note.md"],
                    "sha256s": [hashlib.sha256(ts_bytes).hexdigest()],
                },
            )
            ts_prot_paths, ts_prot_inodes = hflow_prune._collect_protected_research_destinations(ts_ledger, {})
            self.assertTrue(ts_prot_paths)
            self.assertTrue(ts_prot_inodes)
            ts_pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[ts_scan_root], runs_dir=ts_home / "runs",
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            ts_rep = hflow_prune.run_prune(ts_pol, ledger=ts_ledger, apply=True)
            self.assertTrue(ts_rep.ok, ts_rep.errors)
            self.assertTrue(ts_ws.is_dir())
            self.assertTrue(ts_doc.is_file())
            self.assertEqual(ts_doc.read_bytes(), ts_bytes)

        # P1 #6: (a) On unsupported atomic exchange, init_topic(reuse=True) and idempotent promote
        # SUCCEED when INDEX.md is already current; (b) init_topic creating a new topic and promote
        # overwriting an existing file when INDEX.md WOULD change fail closed BEFORE writing;
        # (c) When sync_index fails after topic files are written, research.promoted is ALREADY in SQLite!
        research.sync_index(self.repo)
        # (a1) Idempotent init_topic --reuse succeeds on unsupported FS when INDEX.md is already current
        with patch.object(research, "_rename_swap_at", return_value=False):
            reuse_ok = research.init_topic(
                self.repo, slug="ed87", date="2027-01-07", title="ED87 Topic", reuse=True,
            )
            self.assertTrue(reuse_ok["ok"])
            # (b1) init_topic creating a brand-new topic fails closed BEFORE creating directory
            with self.assertRaisesRegex(research.ResearchPathError, "Atomic exchange unavailable"):
                research.init_topic(self.repo, slug="ed87-new-noswap", date="2027-01-07")
            self.assertFalse((self.repo / "docs/research/2027-01-07-ed87-new-noswap").exists())

        # (a2) Idempotent promote succeeds on unsupported FS when INDEX.md is already current
        idem_src = self.write(self.root / "idem-note.md", "# Idempotent Note\n")
        research.promote_research(
            self.repo, topic_ref="2027-01-07-ed87", from_paths=[idem_src], target_name="idem-note.md",
        )
        with patch.object(research, "_rename_swap_at", return_value=False):
            idem_res = research.promote_research(
                self.repo, topic_ref="2027-01-07-ed87", from_paths=[idem_src], target_name="idem-note.md",
            )
            self.assertTrue(idem_res["ok"])

        # (b2) Existing-topic overwrite when INDEX.md WILL change (new run_id!) fails closed BEFORE overwrite
        ev_home = self.root / "ed87-ev-home"
        ev_ledger = Ledger(db_path=ev_home / "ledger.db", runs_root=ev_home / "runs")
        ev_mem = hflow_memory.SharedMemory(ev_ledger)
        ev_run = "run-ed87-ow"
        ev_ledger.create_run(self.spec, run_id=ev_run, base_sha=self.base)
        ev_ledger.update_run_status(ev_run, "completed")
        ow_src = ev_ledger.run_dir(ev_run) / "idem-note.md"
        ow_src.parent.mkdir(parents=True, exist_ok=True)
        ow_src.write_text("# Overwritten Payload\n", encoding="utf-8")
        ev_mem.publish_artifact(
            ev_run, "task-ow", "att-ow", base_sha=self.base, subject_sha=self.base,
            files=[("report", ow_src)],
        )
        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "Atomic exchange unavailable"):
                research.promote_research(
                    self.repo, topic_ref="2027-01-07-ed87", from_run=ev_run,
                    on_conflict="overwrite", ledger=ev_ledger, home=ev_home,
                )
        self.assertEqual(
            (self.repo / "docs/research/2027-01-07-ed87/idem-note.md").read_text(encoding="utf-8"),
            "# Idempotent Note\n",
        )

        # (c) When sync_index raises after topic files are written, research.promoted is ALREADY recorded!
        with patch.object(research, "sync_index", side_effect=research.ResearchConflictError("simulated sync conflict")):
            with self.assertRaises(research.ResearchConflictError):
                research.promote_research(
                    self.repo, topic_ref="2027-01-07-ed87", from_run=ev_run,
                    on_conflict="overwrite", ledger=ev_ledger, home=ev_home,
                )
        self.assertEqual(
            (self.repo / "docs/research/2027-01-07-ed87/idem-note.md").read_text(encoding="utf-8"),
            "# Overwritten Payload\n",
        )
        recorded_after_sync_fail = ev_ledger.list_events(ev_run, event_types=["research.promoted"], limit=-1)
        self.assertEqual(len(recorded_after_sync_fail), 1)
        self.assertIn(
            "docs/research/2027-01-07-ed87/idem-note.md",
            recorded_after_sync_fail[0].payload.get("promoted_files", []),
        )

    def test_vrd_3bc5_all_eight_defects(self):
        from hflow import (
            memory as hflow_memory,
            prune as hflow_prune,
            shadow_sandbox as hflow_shadow,
            worktree_gc as hflow_wt_gc,
        )

        # P0 #1: Replacing a summary-less topic's sole note (<256 KiB) with an oversized (>256 KiB)
        # note changes INDEX.md (since _scan_topics skips >256 KiB excerpts) and MUST fail closed
        # BEFORE overwriting note.md when atomic exchange is unsupported!
        os_topic = self.repo / "docs/research/2027-01-08-oversize"
        os_note = self.write(os_topic / "note.md", "# Old Heading\nOld excerpt paragraph.\n")
        research.sync_index(self.repo)
        idx = self.repo / "docs/research/INDEX.md"
        idx_before_os = idx.read_text(encoding="utf-8")
        self.assertIn("Old Heading", idx_before_os)
        self.assertIn("Old excerpt paragraph.", idx_before_os)

        big_src = self.write(
            self.root / "oversize-replacement.md",
            "# Old Heading\nOld excerpt paragraph.\n" + ("padding-data " * 25000) + "\n",
        )
        self.assertGreater(big_src.stat().st_size, 256 * 1024)
        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "Atomic exchange unavailable"):
                research.promote_research(
                    self.repo,
                    topic_ref="2027-01-08-oversize",
                    from_paths=[big_src],
                    target_name="note.md",
                    on_conflict="overwrite",
                )
        self.assertEqual(os_note.read_text(encoding="utf-8"), "# Old Heading\nOld excerpt paragraph.\n")

        # P0 #2: Late promotion recorded AFTER _apply_git_plan's plan_run_git_gc replan AND AFTER
        # _registrations(repo) (right before git worktree remove) MUST still be caught by the final
        # live SQLite reload and block git worktree remove!
        wt_reg = self._branch_worktree("hf-late-reg-wt")
        self.write(wt_reg / ".gitignore", "custom-late/\n")
        self.git("add", ".gitignore", cwd=wt_reg)
        self.git("commit", "-qm", "Add custom-late gitignore", cwd=wt_reg)
        self.git("merge", "--ff-only", "hf-late-reg-wt", cwd=self.repo)
        reg_file = wt_reg / "custom-late" / "findings.md"
        reg_file.parent.mkdir(parents=True, exist_ok=True)
        reg_bytes = b"# Late Reg-Window Promoted Findings\n"
        reg_file.write_bytes(reg_bytes)

        reg_home = self.root / "late-reg-home"
        reg_ledger = Ledger(db_path=reg_home / "ledger.db", runs_root=reg_home / "runs")
        reg_run = "run-late-reg"
        reg_ledger.create_run(self.spec, run_id=reg_run, base_sha=self.base)
        reg_ledger.register_attempt(
            reg_run, "task-reg", "att-reg", runner="codex", role="worker",
            work_dir=str(wt_reg), branch="hf-late-reg-wt", status="completed",
        )
        reg_ledger.update_run_status(
            reg_run, "completed",
            summary={"work_dir": str(wt_reg), "work_branch": "hf-late-reg-wt"},
        )
        reg_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[self.root], runs_dir=reg_home / "runs",
            include_media=False, include_tmp=True, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        real_apply_gc = hflow_wt_gc.apply_run_git_gc
        real_regs = hflow_wt_gc._registrations
        apply_state = {"in_apply": False, "reg_calls": 0, "injected": False}

        def wrapped_apply_gc(*args, **kwargs):
            apply_state["in_apply"] = True
            try:
                return real_apply_gc(*args, **kwargs)
            finally:
                apply_state["in_apply"] = False

        def wrapped_regs(repo_arg):
            res = real_regs(repo_arg)
            if apply_state["in_apply"]:
                apply_state["reg_calls"] += 1
                # Call #1 is inside _apply_git_plan's plan_run_git_gc; call #2 is right before
                # git worktree remove — inject the promotion right after call #2!
                if apply_state["reg_calls"] == 2 and not apply_state["injected"]:
                    apply_state["injected"] = True
                    reg_ledger.append_event(
                        reg_run, "research.promoted", "coordinator",
                        payload={
                            "repo_root": str(wt_reg),
                            "promoted_files": ["custom-late/findings.md"],
                            "sha256s": [hashlib.sha256(reg_bytes).hexdigest()],
                        },
                    )
            return res

        with (
            patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=wrapped_apply_gc),
            patch.object(hflow_wt_gc, "_registrations", side_effect=wrapped_regs),
        ):
            reg_rep = hflow_prune.run_prune(reg_pol, ledger=None, apply=True)
        self.assertTrue(apply_state["injected"])
        self.assertTrue(wt_reg.is_dir())
        self.assertTrue(reg_file.is_file())
        self.assertEqual(reg_file.read_bytes(), reg_bytes)
        self.assertTrue(any("active_path" in e for e in reg_rep.errors), reg_rep.errors)

        # P0 #3: Non-Git workspace cross-process flock(dir_fd) serializes across completely
        # different HFLOW_HOME and TMPDIR values (and APFS case-variant path aliases on macOS).
        if os.sep == "/" and research.fcntl is not None:
            nongit_ws = self.root / "nongit-cas-ws"
            nongit_res = nongit_ws / "docs" / "research"
            nongit_res.mkdir(parents=True)
            child_script = (
                "import fcntl, os, sys\n"
                "fd = os.open(sys.argv[1], os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))\n"
                "try:\n"
                "    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                "    fcntl.flock(fd, fcntl.LOCK_UN)\n"
                "    sys.exit(0)\n"
                "except BlockingIOError:\n"
                "    sys.exit(42)\n"
                "finally:\n"
                "    os.close(fd)\n"
            )
            child_env = {
                **os.environ,
                "HFLOW_HOME": str(self.root / "different-hflow-home-b"),
                "TMPDIR": str(self.root / "different-tmpdir-b"),
            }
            dfd = os.open(nongit_res, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                with research._target_cas_lock(
                    dfd, "INDEX.md", nongit_ws, eff_home=self.root / "different-hflow-home-a",
                ):
                    proc = subprocess.run(
                        [sys.executable, "-c", child_script, str(nongit_res)],
                        env=child_env, capture_output=True, text=True,
                        stdin=subprocess.DEVNULL, timeout=15,
                    )
                    self.assertEqual(proc.returncode, 42, proc.stderr)
                    if sys.platform == "darwin":
                        alias_path = nongit_ws / "DOCS" / "RESEARCH"
                        try:
                            if alias_path.exists() and os.path.samestat(os.stat(alias_path), os.stat(nongit_res)):
                                proc_alias = subprocess.run(
                                    [sys.executable, "-c", child_script, str(alias_path)],
                                    env=child_env, capture_output=True, text=True,
                                    stdin=subprocess.DEVNULL, timeout=15,
                                )
                                self.assertEqual(proc_alias.returncode, 42, proc_alias.stderr)
                        except OSError:
                            pass
                # Released after context exit -> subprocess acquires cleanly
                proc_after = subprocess.run(
                    [sys.executable, "-c", child_script, str(nongit_res)],
                    env=child_env, capture_output=True, text=True,
                    stdin=subprocess.DEVNULL, timeout=15,
                )
                self.assertEqual(proc_after.returncode, 0, proc_after.stderr)
            finally:
                os.close(dfd)

        # P0 #4: NBSP-only line (U+00A0) is non-blank in CommonMark §2.2, so a following === forms
        # a Setext heading and <custom-widget> opens a Type 7 HTML block protecting sentinels inside!
        idx.write_text(
            "\u00a0\n"
            "===\n"
            "<custom-widget>\n"
            f"{research.INDEX_START_MARKER}\n"
            "keep-nbsp-setext-prose\n"
            f"{research.INDEX_END_MARKER}\n"
            "</custom-widget>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_nbsp_setext = idx.read_text(encoding="utf-8")
        self.assertIn("keep-nbsp-setext-prose", out_nbsp_setext)
        self.assertIn("2027-01-08-oversize", out_nbsp_setext)

        # P0 #5: Trailing-space CODEX_HOME / HOME paths are preserved verbatim (never .strip()ped)
        # AND custom executor-manifest isolation.home_env overrides are also blocked!
        if os.sep == "/":
            ws_sp = self.root / "ws-trail "
            (ws_sp / "docs" / "research").mkdir(parents=True)
            with self.assertRaisesRegex(research.ResearchPathError, "CODEX_HOME"):
                research.init_topic(
                    ws_sp, slug="trail-codex", date="2027-01-08", dry_run=True,
                    env={**os.environ, "CODEX_HOME": str(ws_sp)},
                )
            with self.assertRaisesRegex(research.ResearchPathError, "CODEX_HOME"):
                research.init_topic(
                    ws_sp, slug="trail-tilde", date="2027-01-08", dry_run=True,
                    env={**os.environ, "HOME": str(ws_sp), "CODEX_HOME": "~/docs/research"},
                )

        custom_home = self.root / "custom-exec-manifest-home"
        (custom_home / "executors").mkdir(parents=True)
        (custom_home / "executors" / "codex.json").write_text(
            json.dumps({"cli": "codex", "isolation": {"home_env": "MY_CUSTOM_EXEC_HOME"}}),
            encoding="utf-8",
        )
        self.assertIn(
            "MY_CUSTOM_EXEC_HOME",
            hflow_shadow._protected_home_env_vars(hflow_home=custom_home),
        )
        with self.assertRaisesRegex(research.ResearchPathError, "MY_CUSTOM_EXEC_HOME"):
            research.init_topic(
                self.repo, slug="custom-env-home", date="2027-01-08", dry_run=True,
                home=custom_home,
                env={**os.environ, "MY_CUSTOM_EXEC_HOME": str(self.repo / "docs/research")},
            )

        # P1 #6: Valid no-ops on unsupported atomic-exchange FS MUST succeed without false failure:
        # (a) init_topic --reuse on a topic whose SUMMARY.md has empty frontmatter summary & body excerpt;
        # (b) run-backed idempotent promote on an existing summary-less topic!
        self.write(
            self.repo / "docs/research/2027-01-08-body-sum/SUMMARY.md",
            "---\nschema_version: 1\ntopic_id: 2027-01-08-body-sum\ntitle: Body Sum\n"
            "date: 2027-01-08\nstatus: active\nsummary: \"\"\n---\n"
            "# Body Sum\n\nDerived body summary paragraph.\n",
        )
        nosum_note = self.write(
            self.repo / "docs/research/2027-01-08-nosum-idem/note.md",
            "# NoSum Idem\nIdempotent summary-less note.\n",
        )
        research.sync_index(self.repo)
        self.assertIn("Derived body summary paragraph.", idx.read_text(encoding="utf-8"))

        with patch.object(research, "_rename_swap_at", return_value=False):
            reuse_body_res = research.init_topic(
                self.repo, slug="body-sum", date="2027-01-08", reuse=True,
            )
            self.assertTrue(reuse_body_res["ok"])

        ev_home2 = self.root / "nosum-idem-home"
        ev_ledger2 = Ledger(db_path=ev_home2 / "ledger.db", runs_root=ev_home2 / "runs")
        ev_mem2 = hflow_memory.SharedMemory(ev_ledger2)
        ev_run2 = "run-nosum-idem"
        ev_ledger2.create_run(self.spec, run_id=ev_run2, base_sha=self.base)
        ev_ledger2.update_run_status(ev_run2, "completed")
        idem_art = ev_ledger2.run_dir(ev_run2) / "note.md"
        idem_art.parent.mkdir(parents=True, exist_ok=True)
        idem_art.write_bytes(nosum_note.read_bytes())
        ev_mem2.publish_artifact(
            ev_run2, "task-ni", "att-ni", base_sha=self.base, subject_sha=self.base,
            files=[("report", idem_art)],
        )
        with patch.object(research, "_rename_swap_at", return_value=False):
            nosum_res = research.promote_research(
                self.repo, topic_ref="2027-01-08-nosum-idem",
                from_run=ev_run2, ledger=ev_ledger2, home=ev_home2,
            )
            self.assertTrue(nosum_res["ok"])

        # P1 #7: (a) Rollback unlink (had_before=False) when an intervening save replaces INDEX.md
        # AFTER _matches_written() (before moving to trash_name) AND a concurrent writer creates
        # INDEX.md before restoring trash_name -> INDEX.md (FileExistsError): brand-new INDEX.md
        # survives and zero trash files remain!
        if os.sep == "/":
            idx.unlink()
            snap_u: dict[str, Any] = {}
            research.sync_index(self.repo, snapshot_out=snap_u)
            self.assertFalse(snap_u["had_before"])

            real_excl = research._rename_exclusive_at
            raced_trash = {"moved": False, "restored": False}

            def race_on_trash_restore(dfd, src, dst):
                if src == "INDEX.md" and dst.startswith(".hflow-rollback-trash-") and not raced_trash["moved"]:
                    raced_trash["moved"] = True
                    # Intervening external save replaces INDEX.md right after _matches_written()
                    tmp_ext = idx.with_name(".ext-save.md")
                    tmp_ext.write_text("# Intervening External Save\n", encoding="utf-8")
                    os.replace(tmp_ext, idx)
                elif src.startswith(".hflow-rollback-trash-") and dst == "INDEX.md" and not raced_trash["restored"]:
                    raced_trash["restored"] = True
                    # Another concurrent writer creates INDEX.md right before trash restore -> FileExistsError!
                    idx.write_text("# Brand New Concurrent Save\n", encoding="utf-8")
                return real_excl(dfd, src, dst)

            with patch.object(research, "_rename_exclusive_at", side_effect=race_on_trash_restore):
                self.assertFalse(research._rollback_index_if_unchanged(
                    self.repo, "docs/research",
                    written_stat=snap_u["written_stat"],
                    written_sha256=snap_u["written_sha256"],
                    had_before=False,
                    prior_bytes=b"",
                ))
            self.assertTrue(raced_trash["moved"])
            self.assertTrue(raced_trash["restored"])
            self.assertEqual(idx.read_text(encoding="utf-8"), "# Brand New Concurrent Save\n")
            self.assertEqual(
                [p.name for p in idx.parent.iterdir() if p.name.startswith(".hflow-rollback-trash-")],
                [],
            )

            # (b) Full Git worktree whose directory basename ends in a trailing space ('hf-trailspace ')
            # survives run_prune(..., include_tmp=True, apply=True) with promoted file intact!
            wt_ts = self.root / "hf-trailspace "
            self.git("worktree", "add", "-b", "hf-trailspace", str(wt_ts), "HEAD")
            self.write(wt_ts / ".gitignore", "custom-ts/\n")
            self.git("add", ".gitignore", cwd=wt_ts)
            self.git("commit", "-qm", "Add custom-ts gitignore", cwd=wt_ts)
            self.git("merge", "--ff-only", "hf-trailspace", cwd=self.repo)
            ts_wt_file = wt_ts / "custom-ts" / "report.md"
            ts_wt_file.parent.mkdir(parents=True, exist_ok=True)
            ts_wt_bytes = b"# Trailing-Space Git Worktree Promoted Report\n"
            ts_wt_file.write_bytes(ts_wt_bytes)

            ts_wt_home = self.root / "ts-git-wt-home"
            ts_wt_ledger = Ledger(db_path=ts_wt_home / "ledger.db", runs_root=ts_wt_home / "runs")
            ts_wt_run = "run-ts-git-wt"
            ts_wt_ledger.create_run(self.spec, run_id=ts_wt_run, base_sha=self.base)
            ts_wt_ledger.register_attempt(
                ts_wt_run, "task-tswt", "att-tswt", runner="codex", role="worker",
                work_dir=str(wt_ts), branch="hf-trailspace", status="completed",
            )
            ts_wt_ledger.update_run_status(
                ts_wt_run, "completed",
                summary={"work_dir": str(wt_ts), "work_branch": "hf-trailspace"},
            )
            ts_wt_ledger.append_event(
                ts_wt_run, "research.promoted", "coordinator",
                payload={
                    "repo_root": str(wt_ts),
                    "promoted_files": ["custom-ts/report.md"],
                    "sha256s": [hashlib.sha256(ts_wt_bytes).hexdigest()],
                },
            )
            ts_wt_pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[self.root], runs_dir=ts_wt_home / "runs",
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            ts_wt_rep = hflow_prune.run_prune(ts_wt_pol, ledger=None, apply=True)
            self.assertTrue(ts_wt_rep.ok, ts_wt_rep.errors)
            self.assertTrue(wt_ts.is_dir())
            self.assertTrue(ts_wt_file.is_file())
            self.assertEqual(ts_wt_file.read_bytes(), ts_wt_bytes)

    def test_vrd_905d_all_six_defects(self):
        import contextlib
        import shutil
        import sqlite3
        import threading
        from hflow import (
            ledger as hflow_ledger,
            prune as hflow_prune,
            worktree_gc as hflow_wt_gc,
        )

        # P0 #1: Replacing an existing SUMMARY.md with an oversized (>16 MiB) SUMMARY.md whose
        # frontmatter/heading match the previous row changes INDEX.md (because _scan_topics skips
        # >16 MiB SUMMARY.md) and MUST fail closed BEFORE overwriting SUMMARY.md on unsupported FS!
        big_topic = self.repo / "docs/research/2027-01-09-bigsum"
        orig_sum_text = (
            "---\nschema_version: 1\ntopic_id: 2027-01-09-bigsum\n"
            "title: Original BigSum Title\ndate: 2027-01-09\nstatus: active\n"
            "summary: Original concise summary.\n---\n# Original BigSum Title\n\nBody.\n"
        )
        big_sum_path = self.write(big_topic / "SUMMARY.md", orig_sum_text)
        research.sync_index(self.repo)
        idx = self.repo / "docs/research/INDEX.md"
        self.assertIn("Original BigSum Title", idx.read_text(encoding="utf-8"))

        huge_src = self.root / "huge-summary.md"
        huge_payload = orig_sum_text + ("x" * (16 * 1024 * 1024 + 4096)) + "\n"
        huge_src.write_text(huge_payload, encoding="utf-8")
        self.assertGreater(huge_src.stat().st_size, research.MAX_TEXT_READ_BYTES)
        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "exceeds .* byte limit"):
                research.promote_research(
                    self.repo,
                    topic_ref="2027-01-09-bigsum",
                    from_paths=[huge_src],
                    target_name="SUMMARY.md",
                    on_conflict="overwrite",
                )
        self.assertEqual(big_sum_path.read_text(encoding="utf-8"), orig_sum_text)

        # P0 #2: (a) CODEX_HOME=~//docs/research resolves under HOME (NOT /docs/research);
        # (b) HFLOW_HOME with significant trailing whitespace preserves whitespace when loading
        # custom executor manifests!
        ws_tilde = self.root / "ws-tilde-double"
        (ws_tilde / "docs" / "research").mkdir(parents=True)
        with self.assertRaisesRegex(research.ResearchPathError, "CODEX_HOME"):
            research.init_topic(
                ws_tilde, slug="dbl-slash", date="2027-01-09", dry_run=True,
                env={**os.environ, "HOME": str(ws_tilde), "CODEX_HOME": "~//docs/research"},
            )
        with self.assertRaisesRegex(research.ResearchPathError, "CODEX_HOME"):
            research.init_topic(
                ws_tilde, slug="triple-slash", date="2027-01-09", dry_run=True,
                env={**os.environ, "HOME": str(ws_tilde), "CODEX_HOME": "~///"},
            )
        if os.sep == "/":
            spaced_hf = self.root / "hf-home-trail "
            (spaced_hf / "executors").mkdir(parents=True)
            (spaced_hf / "executors" / "codex.json").write_text(
                json.dumps({"cli": "codex", "isolation": {"home_env": "MY_SPACED_HOME_ENV"}}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(research.ResearchPathError, "MY_SPACED_HOME_ENV"):
                research.init_topic(
                    self.repo, slug="spaced-hf-env", date="2027-01-09", dry_run=True,
                    home=None,
                    env={
                        **os.environ,
                        "HFLOW_HOME": str(spaced_hf),
                        "MY_SPACED_HOME_ENV": str(self.repo / "docs/research"),
                    },
                )

        # P0 #3: (a) Quiescent WAL snapshot detects a concurrent commit + WAL checkpoint between
        # copying ledger.db and ledger.db-wal, retries cleanly, and returns the committed promotion!
        ckpt_home = self.root / "ckpt-snap-home"
        ckpt_ledger = Ledger(db_path=ckpt_home / "ledger.db", runs_root=ckpt_home / "runs")
        ckpt_run = "run-ckpt-snap"
        ckpt_ledger.create_run(self.spec, run_id=ckpt_run, base_sha=self.base)
        ckpt_ledger.update_run_status(ckpt_run, "completed")
        # Keep a WAL reader open so the -wal/-shm sidecars stay present for the checkpoint test
        hold_con = sqlite3.connect(ckpt_ledger.db_path)
        hold_con.execute("BEGIN")
        hold_con.execute("SELECT COUNT(*) FROM runs").fetchall()
        try:
            real_copyfile = shutil.copyfile
            triggered_ckpt = {"done": False}

            def checkpoint_between_db_and_wal(src, dst, *args, **kwargs):
                res = real_copyfile(src, dst, *args, **kwargs)
                if str(src) == str(ckpt_ledger.db_path) and not triggered_ckpt["done"]:
                    triggered_ckpt["done"] = True
                    hold_con.rollback()
                    hold_con.close()
                    ckpt_ledger.append_event(
                        ckpt_run, "research.promoted", "coordinator",
                        payload={
                            "repo_root": str(self.repo),
                            "promoted_files": ["docs/research/2027-01-09-bigsum/SUMMARY.md"],
                            "sha256s": [hashlib.sha256(orig_sum_text.encode("utf-8")).hexdigest()],
                        },
                    )
                    with contextlib.closing(sqlite3.connect(ckpt_ledger.db_path)) as c2:
                        c2.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
                return res

            with patch.object(shutil, "copyfile", side_effect=checkpoint_between_db_and_wal):
                view, errs, blocked = hflow_prune._read_only_ledger(ckpt_ledger.db_path)
            self.assertTrue(triggered_ckpt["done"])
            self.assertFalse(blocked, errs)
            self.assertIsNotNone(view)
            self.assertIn(ckpt_run, view._promoted_targets)
        finally:
            try:
                hold_con.close()
            except Exception:
                pass

        # P0 #3 (b): Git worktree removal boundary serialization — LOCK_EX spans BOTH final reload
        # AND git worktree remove, blocking a concurrent thread's research.promoted commit until
        # git worktree remove finishes (and conversely waiting for an in-flight promotion before
        # reloading and aborting removal!).
        wt_ser = self._branch_worktree("hf-boundary-ser")
        self.write(wt_ser / ".gitignore", "custom-ser/\n")
        self.git("add", ".gitignore", cwd=wt_ser)
        self.git("commit", "-qm", "Add custom-ser gitignore", cwd=wt_ser)
        self.git("merge", "--ff-only", "hf-boundary-ser", cwd=self.repo)
        ser_file = wt_ser / "custom-ser" / "note.md"
        ser_file.parent.mkdir(parents=True, exist_ok=True)
        ser_bytes = b"# Serialized Boundary Note\n"
        ser_file.write_bytes(ser_bytes)

        ser_home = self.root / "boundary-ser-home"
        ser_ledger = Ledger(db_path=ser_home / "ledger.db", runs_root=ser_home / "runs")
        ser_run = "run-boundary-ser"
        ser_ledger.create_run(self.spec, run_id=ser_run, base_sha=self.base)
        ser_ledger.register_attempt(
            ser_run, "task-ser", "att-ser", runner="codex", role="worker",
            work_dir=str(wt_ser), branch="hf-boundary-ser", status="completed",
        )
        ser_ledger.update_run_status(
            ser_run, "completed",
            summary={"work_dir": str(wt_ser), "work_branch": "hf-boundary-ser"},
        )
        ser_empty_tmp = self.root / "empty-tmp-for-ser"
        ser_empty_tmp.mkdir()
        ser_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[ser_empty_tmp], runs_dir=ser_home / "runs",
            include_media=False, include_tmp=True, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        # Hold LOCK_SH in another thread simulating an in-flight promotion publication window,
        # pause until prune hits remove_guard, commit research.promoted, release LOCK_SH ->
        # prune MUST wait for LOCK_SH, reload live SQLite, and ABORT git worktree remove!
        promo_holding_sh = threading.Event()
        prune_waiting = threading.Event()
        prune_done = threading.Event()
        prune_rep_holder: list[Any] = []

        real_apply_gc = hflow_wt_gc.apply_run_git_gc

        def signal_before_apply(*args, **kwargs):
            prune_waiting.set()
            return real_apply_gc(*args, **kwargs)

        def run_prune_bg():
            with patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=signal_before_apply):
                prune_rep_holder.append(hflow_prune.run_prune(ser_pol, ledger=None, apply=True))
            prune_done.set()

        def run_promo_inflight():
            with hflow_ledger.ledger_io_lock(ser_ledger.db_path, exclusive=False):
                promo_holding_sh.set()
                self.assertTrue(prune_waiting.wait(timeout=5.0))
                # Give prune time to reach remove_guard's LOCK_EX and confirm it stays blocked!
                self.assertFalse(prune_done.wait(timeout=0.15))
                ser_ledger.append_event(
                    ser_run, "research.promoted", "coordinator",
                    payload={
                        "repo_root": str(wt_ser),
                        "promoted_files": ["custom-ser/note.md"],
                        "sha256s": [hashlib.sha256(ser_bytes).hexdigest()],
                    },
                )

        t_promo = threading.Thread(target=run_promo_inflight)
        t_promo.start()
        self.assertTrue(promo_holding_sh.wait(timeout=5.0))
        t_prune = threading.Thread(target=run_prune_bg)
        t_prune.start()
        t_promo.join(timeout=10.0)
        t_prune.join(timeout=10.0)
        self.assertEqual(len(prune_rep_holder), 1)
        self.assertTrue(wt_ser.is_dir())
        self.assertTrue(ser_file.is_file())
        self.assertEqual(ser_file.read_bytes(), ser_bytes)
        self.assertTrue(any("active_path" in e for e in prune_rep_holder[0].errors), prune_rep_holder[0].errors)

        # Reverse direction: while remove_guard holds LOCK_EX during git worktree remove, a
        # concurrent thread committing research.promoted BLOCKS until git worktree remove finishes!
        wt_rev = self._branch_worktree("hf-boundary-rev")
        self.git("merge", "--ff-only", "hf-boundary-rev", cwd=self.repo)
        rev_home = self.root / "boundary-rev-home"
        rev_ledger = Ledger(db_path=rev_home / "ledger.db", runs_root=rev_home / "runs")
        rev_run = "run-boundary-rev"
        rev_ledger.create_run(self.spec, run_id=rev_run, base_sha=self.base)
        rev_ledger.register_attempt(
            rev_run, "task-rev", "att-rev", runner="codex", role="worker",
            work_dir=str(wt_rev), branch="hf-boundary-rev", status="completed",
        )
        rev_ledger.update_run_status(
            rev_run, "completed",
            summary={"work_dir": str(wt_rev), "work_branch": "hf-boundary-rev"},
        )
        rev_empty = self.root / "empty-tmp-for-rev"
        rev_empty.mkdir()
        rev_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[rev_empty], runs_dir=rev_home / "runs",
            include_media=False, include_tmp=True, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        at_git_remove = threading.Event()
        allow_git_remove = threading.Event()
        rev_promo_done = threading.Event()
        real_wt_git = hflow_wt_gc._git

        def pause_inside_git_remove(repo_arg, *gargs):
            if len(gargs) >= 2 and gargs[0] == "worktree" and gargs[1] == "remove":
                at_git_remove.set()
                allow_git_remove.wait(timeout=5.0)
            return real_wt_git(repo_arg, *gargs)

        def concurrent_promo_at_remove():
            rev_ledger.append_event(
                rev_run, "research.promoted", "coordinator",
                payload={
                    "repo_root": str(self.repo),
                    "promoted_files": ["docs/research/2027-01-09-bigsum/SUMMARY.md"],
                    "sha256s": [hashlib.sha256(orig_sum_text.encode("utf-8")).hexdigest()],
                },
            )
            rev_promo_done.set()

        rev_rep_holder: list[Any] = []

        def run_rev_prune():
            with patch.object(hflow_wt_gc, "_git", side_effect=pause_inside_git_remove):
                rev_rep_holder.append(hflow_prune.run_prune(rev_pol, ledger=None, apply=True))

        t_rev_p = threading.Thread(target=run_rev_prune)
        t_rev_p.start()
        self.assertTrue(at_git_remove.wait(timeout=5.0))
        t_rev_w = threading.Thread(target=concurrent_promo_at_remove)
        t_rev_w.start()
        # Concurrent research.promoted MUST stay blocked while remove_guard holds LOCK_EX!
        self.assertFalse(rev_promo_done.wait(timeout=0.15))
        allow_git_remove.set()
        t_rev_p.join(timeout=10.0)
        t_rev_w.join(timeout=10.0)
        self.assertTrue(rev_promo_done.is_set())
        self.assertTrue(rev_rep_holder[0].ok, rev_rep_holder[0].errors)

        # P0 #4: Non-Git prune apply reloads live promoted destinations under LOCK_EX right before
        # deleting (a) orphaned tmp entries and (b) aged ui_scratch directories!
        ng_scan = self.root / "nongit-late-tmp"
        ng_dir = ng_scan / "hflow-late-nongit"
        ng_file = ng_dir / "findings.md"
        ng_file.parent.mkdir(parents=True)
        ng_bytes = b"# Non-Git Late Promoted Destination\n"
        ng_file.write_bytes(ng_bytes)
        old_ts_ng = time.time() - 72 * 3600
        os.utime(ng_file, (old_ts_ng, old_ts_ng))
        os.utime(ng_dir, (old_ts_ng, old_ts_ng))

        ng_home = self.root / "nongit-late-home"
        ng_ledger = Ledger(db_path=ng_home / "ledger.db", runs_root=ng_home / "runs")
        ng_run = "run-nongit-late"
        ng_ledger.create_run(self.spec, run_id=ng_run, base_sha=self.base)
        ng_ledger.update_run_status(ng_run, "completed")
        # Also create an aged ui-verify dir for _apply_run_items late-promotion coverage
        ng_scratch = ng_home / "runs" / ng_run / "ui-verify"
        ng_scratch_file = ng_scratch / "promoted-note.md"
        ng_scratch_file.parent.mkdir(parents=True)
        ng_scratch_bytes = b"# Late Promoted Inside Scratch\n"
        ng_scratch_file.write_bytes(ng_scratch_bytes)
        os.utime(ng_scratch_file, (old_ts_ng, old_ts_ng))
        os.utime(ng_scratch, (old_ts_ng, old_ts_ng))

        ng_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[ng_scan], runs_dir=ng_home / "runs",
            include_media=False, include_tmp=True, include_scratch=True,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        real_scan_once = hflow_prune._scan_tree_once
        ng_injected = {"done": False}

        def inject_nongit_promotions_after_initial_snapshot(path_arg):
            res = real_scan_once(path_arg)
            if path_arg == ng_dir and not ng_injected["done"]:
                ng_injected["done"] = True
                ng_ledger.append_event(
                    ng_run, "research.promoted", "coordinator",
                    payload={
                        "repo_root": str(ng_dir),
                        "promoted_files": ["findings.md"],
                        "sha256s": [hashlib.sha256(ng_bytes).hexdigest()],
                    },
                )
                ng_ledger.append_event(
                    ng_run, "research.promoted", "coordinator",
                    payload={
                        "repo_root": str(ng_scratch),
                        "promoted_files": ["promoted-note.md"],
                        "sha256s": [hashlib.sha256(ng_scratch_bytes).hexdigest()],
                    },
                )
            return res

        with patch.object(hflow_prune, "_scan_tree_once", side_effect=inject_nongit_promotions_after_initial_snapshot):
            ng_rep = hflow_prune.run_prune(ng_pol, ledger=None, apply=True)
        self.assertTrue(ng_injected["done"])
        self.assertTrue(ng_dir.is_dir())
        self.assertEqual(ng_file.read_bytes(), ng_bytes)
        self.assertTrue(ng_scratch.is_dir())
        self.assertEqual(ng_scratch_file.read_bytes(), ng_scratch_bytes)
        self.assertTrue(any("active_research" in e for e in ng_rep.errors), ng_rep.errors)

        # P1 #5: init_topic --reuse explicitly listing an existing hidden document (.hidden.md)
        # MUST NOT mismatch _scan_topics (which skips hidden docs) and MUST succeed on unsupported FS!
        self.write(
            self.repo / "docs/research/2027-01-09-hiddoc/SUMMARY.md",
            "---\nschema_version: 1\ntopic_id: 2027-01-09-hiddoc\ntitle: Hidden Doc Topic\n"
            "date: 2027-01-09\nstatus: active\nsummary: Hidden doc summary.\n---\n# Hidden Doc Topic\n",
        )
        self.write(self.repo / "docs/research/2027-01-09-hiddoc/.hidden.md", "# Secret Scratch\n")
        research.sync_index(self.repo)
        with patch.object(research, "_rename_swap_at", return_value=False):
            hid_res = research.init_topic(
                self.repo, slug="hiddoc", date="2027-01-09", reuse=True, docs=[".hidden.md"],
            )
            self.assertTrue(hid_res["ok"])

        # P1 #6: (a) Late promotion of a trailing-space Git worktree ('hf-trail-late ') arriving
        # AFTER planning AND _registrations (proving final reload preserves trailing whitespace!);
        if os.sep == "/":
            wt_tl = self.root / "hf-trail-late "
            self.git("worktree", "add", "-b", "hf-trail-late", str(wt_tl), "HEAD")
            self.write(wt_tl / ".gitignore", "custom-tl/\n")
            self.git("add", ".gitignore", cwd=wt_tl)
            self.git("commit", "-qm", "Add custom-tl gitignore", cwd=wt_tl)
            self.git("merge", "--ff-only", "hf-trail-late", cwd=self.repo)
            tl_file = wt_tl / "custom-tl" / "final.md"
            tl_file.parent.mkdir(parents=True, exist_ok=True)
            tl_bytes = b"# Late Trailing-Space Final Reload\n"
            tl_file.write_bytes(tl_bytes)

            tl_home = self.root / "tl-final-home"
            tl_ledger = Ledger(db_path=tl_home / "ledger.db", runs_root=tl_home / "runs")
            tl_run = "run-tl-final"
            tl_ledger.create_run(self.spec, run_id=tl_run, base_sha=self.base)
            tl_ledger.register_attempt(
                tl_run, "task-tl", "att-tl", runner="codex", role="worker",
                work_dir=str(wt_tl), branch="hf-trail-late", status="completed",
            )
            tl_ledger.update_run_status(
                tl_run, "completed",
                summary={"work_dir": str(wt_tl), "work_branch": "hf-trail-late"},
            )
            tl_pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[self.root], runs_dir=tl_home / "runs",
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            real_regs_tl = hflow_wt_gc._registrations
            tl_state = {"in_apply": False, "calls": 0, "injected": False}

            def wrap_apply_tl(*args, **kwargs):
                tl_state["in_apply"] = True
                try:
                    return real_apply_gc(*args, **kwargs)
                finally:
                    tl_state["in_apply"] = False

            def wrap_regs_tl(repo_arg):
                res = real_regs_tl(repo_arg)
                if tl_state["in_apply"]:
                    tl_state["calls"] += 1
                    if tl_state["calls"] == 2 and not tl_state["injected"]:
                        tl_state["injected"] = True
                        tl_ledger.append_event(
                            tl_run, "research.promoted", "coordinator",
                            payload={
                                "repo_root": str(wt_tl),
                                "promoted_files": ["custom-tl/final.md"],
                                "sha256s": [hashlib.sha256(tl_bytes).hexdigest()],
                            },
                        )
                return res

            with (
                patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=wrap_apply_tl),
                patch.object(hflow_wt_gc, "_registrations", side_effect=wrap_regs_tl),
            ):
                tl_rep = hflow_prune.run_prune(tl_pol, ledger=None, apply=True)
            self.assertTrue(tl_state["injected"])
            self.assertTrue(wt_tl.is_dir())
            self.assertEqual(tl_file.read_bytes(), tl_bytes)
            self.assertTrue(any("active_path" in e for e in tl_rep.errors), tl_rep.errors)

        # P1 #6 (b): CommonMark 0.31.2 §4.7 NBSP-only link label ([\u00a0]: /url IS valid, so ===
        # is a paragraph, <custom-widget> does NOT open Type 7, and top-level sentinels ARE updated)
        # contrasted with ASCII-whitespace-only link label ([ ]: /url is NOT valid, so === forms a
        # Setext heading, <custom-widget> DOES open Type 7, and sentinels inside ARE preserved!).
        idx.write_text(
            "[\u00a0]: /url\n"
            "===\n"
            "<custom-widget>\n"
            f"{research.INDEX_START_MARKER}\n"
            "stale-nbsp-link-label\n"
            f"{research.INDEX_END_MARKER}\n"
            "</custom-widget>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_nbsp_lbl = idx.read_text(encoding="utf-8")
        self.assertNotIn("stale-nbsp-link-label", out_nbsp_lbl)
        self.assertIn("2027-01-09-hiddoc", out_nbsp_lbl)

        idx.write_text(
            "[ ]: /url\n"
            "===\n"
            "<custom-widget>\n"
            f"{research.INDEX_START_MARKER}\n"
            "keep-ascii-ws-link-label\n"
            f"{research.INDEX_END_MARKER}\n"
            "</custom-widget>\n",
            encoding="utf-8",
        )
        research.sync_index(self.repo)
        out_ascii_lbl = idx.read_text(encoding="utf-8")
        self.assertIn("keep-ascii-ws-link-label", out_ascii_lbl)
        self.assertIn("2027-01-09-hiddoc", out_ascii_lbl)

    def test_vrd_3138_all_six_defects(self):
        import threading
        from hflow import (
            memory as hflow_memory,
            prune as hflow_prune,
            worktree_gc as hflow_wt_gc,
        )

        # P0 #1: promote_research replacing SUMMARY.md with >16 MiB when old frontmatter date
        # (2027-01-05) differs from directory date (2027-01-01): preflight MUST use dir_date
        # (2027-01-01), NOT old frontmatter date (2027-01-05), so a stale INDEX.md with 2027-01-05
        # still triggers the atomic-exchange probe BEFORE overwriting SUMMARY.md!
        dd_topic = self.repo / "docs/research/2027-01-01-datedrift"
        orig_dd_sum = (
            "---\nschema_version: 1\ntopic_id: 2027-01-01-datedrift\n"
            "title: Datedrift\ndate: 2027-01-05\nstatus: active\n"
            "summary: \"\"\n---\n# Datedrift\n"
        )
        dd_sum_path = self.write(dd_topic / "SUMMARY.md", orig_dd_sum)
        # Craft a valid stale INDEX.md whose row matches what a buggy preview with old date
        # 2027-01-05 (and unreadable SUMMARY.md) would render:
        cur_topics, _ = research._scan_topics(research.resolve_research_root(self.repo))
        stale_topics = [t for t in cur_topics if t.topic_id != "2027-01-01-datedrift"]
        stale_topics.append(research.TopicRecord(
            topic_id="2027-01-01-datedrift", slug="datedrift", date="2027-01-05",
            title="Datedrift", status="active", summary="", tags=[], run_ids=[],
            base_sha="", formation="", documents=[], updated_at="",
            relative_path="docs/research/2027-01-01-datedrift",
            has_summary=False, has_frontmatter=False,
        ))
        stale_topics.sort(key=lambda t: t.topic_id)
        stale_topics.sort(key=lambda t: t.date, reverse=True)
        idx = self.repo / "docs/research/INDEX.md"
        idx.write_text("# Research Index\n\n" + research._render_index_block(stale_topics) + "\n", encoding="utf-8")

        huge_dd_src = self.root / "huge-datedrift-summary.md"
        huge_dd_src.write_text(
            orig_dd_sum + ("d" * (16 * 1024 * 1024 + 4096)) + "\n", encoding="utf-8",
        )
        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "exceeds .* byte limit"):
                research.promote_research(
                    self.repo, topic_ref="2027-01-01-datedrift",
                    from_paths=[huge_dd_src], target_name="SUMMARY.md", on_conflict="overwrite",
                )
        self.assertEqual(dd_sum_path.read_text(encoding="utf-8"), orig_dd_sum)

        # P0 #2: init_topic --reuse at the 16 MiB SUMMARY.md boundary with a prospective stub doc
        # (design-notes.md): preflight MUST predict the stub heading ('Design Notes') when
        # SUMMARY.md becomes unreadable (>16 MiB), failing closed BEFORE overwriting SUMMARY.md
        # or creating design-notes.md!
        ib_topic = self.repo / "docs/research/2027-01-10-initbig"
        ib_header = (
            "---\nschema_version: 1\ntopic_id: 2027-01-10-initbig\n"
            "title: Initbig\ndate: 2027-01-10\nstatus: active\nsummary: \"\"\n---\n# Initbig\n\n"
        )
        pad_len = research.MAX_TEXT_READ_BYTES - len(ib_header.encode("utf-8")) - 8
        orig_ib_sum = ib_header + ("p" * pad_len) + "\n"
        ib_sum_path = self.write(ib_topic / "SUMMARY.md", orig_ib_sum)
        self.assertLessEqual(ib_sum_path.stat().st_size, research.MAX_TEXT_READ_BYTES)
        # Craft a stale INDEX.md matching the buggy preview (title='Initbig', docs=1, has_summary=False)
        cur_topics2, _ = research._scan_topics(research.resolve_research_root(self.repo))
        stale_topics2 = [t for t in cur_topics2 if t.topic_id != "2027-01-10-initbig"]
        stale_topics2.append(research.TopicRecord(
            topic_id="2027-01-10-initbig", slug="initbig", date="2027-01-10",
            title="Initbig", status="active", summary="", tags=[], run_ids=[],
            base_sha="", formation="", documents=["design-notes.md"], updated_at="",
            relative_path="docs/research/2027-01-10-initbig",
            has_summary=False, has_frontmatter=False,
        ))
        stale_topics2.sort(key=lambda t: t.topic_id)
        stale_topics2.sort(key=lambda t: t.date, reverse=True)
        idx.write_text("# Research Index\n\n" + research._render_index_block(stale_topics2) + "\n", encoding="utf-8")

        with patch.object(research, "_rename_swap_at", return_value=False):
            with self.assertRaisesRegex(research.ResearchPathError, "exceeds .* byte limit"):
                research.init_topic(
                    self.repo, slug="initbig", date="2027-01-10",
                    reuse=True, docs=["design-notes.md"],
                )
        self.assertEqual(ib_sum_path.stat().st_size, len(orig_ib_sum.encode("utf-8")))
        self.assertFalse((ib_topic / "design-notes.md").exists())

        # Remove huge fixture before remaining tests so index sync stays snappy
        ib_sum_path.unlink()
        ib_topic.rmdir()
        research.sync_index(self.repo)

        # P0 #3: Concurrent init_topic(..., reuse=False) calls MUST NEVER overwrite each other's
        # SUMMARY.md — proven BOTH via _research_repo_lock serialization AND via VFS os.mkdir
        # exclusion when two independent non-Git processes race past the initial existence check!
        import contextlib

        nongit_init_ws = self.root / "nongit-init-race"
        nongit_init_ws.mkdir()
        t1_past_check = threading.Event()
        allow_t1_mkdir = threading.Event()
        real_lstat_exists = research._lstat_contained_exists
        init_outcomes: list[tuple[str, str]] = []

        def pause_t1_after_exists(*args, **kwargs):
            res = real_lstat_exists(*args, **kwargs)
            if threading.current_thread().name == "init-racer-1" and not t1_past_check.is_set():
                t1_past_check.set()
                allow_t1_mkdir.wait(timeout=5.0)
            return res

        def run_init_racer(tag: str, home_dir: Path, slug_val: str):
            try:
                research.init_topic(
                    nongit_init_ws, slug=slug_val, date="2027-01-10",
                    title=f"Winner {tag}", reuse=False, home=home_dir,
                )
                init_outcomes.append((tag, "ok"))
            except research.ResearchConflictError:
                init_outcomes.append((tag, "conflict"))

        # (a) VFS os.mkdir + exclusive SUMMARY.md proof (simulating two non-Git processes with
        # separate HFLOW_HOMEs racing past _lstat_contained_exists simultaneously):
        with (
            patch.object(research, "_research_repo_lock", side_effect=lambda *a, **k: contextlib.nullcontext()),
            patch.object(research, "_lstat_contained_exists", side_effect=pause_t1_after_exists),
        ):
            rt1 = threading.Thread(
                target=run_init_racer, args=("T1", self.root / "init-home-1", "race-vfs"), name="init-racer-1",
            )
            rt1.start()
            self.assertTrue(t1_past_check.wait(timeout=5.0))
            rt2 = threading.Thread(
                target=run_init_racer, args=("T2", self.root / "init-home-2", "race-vfs"), name="init-racer-2",
            )
            rt2.start()
            rt2.join(timeout=10.0)
            allow_t1_mkdir.set()
            rt1.join(timeout=10.0)
        self.assertCountEqual(init_outcomes, [("T2", "ok"), ("T1", "conflict")])
        winner_sum = (nongit_init_ws / "docs/research/2027-01-10-race-vfs/SUMMARY.md").read_text(encoding="utf-8")
        self.assertIn("Winner T2", winner_sum)
        self.assertNotIn("Winner T1", winner_sum)

        # (b) Normal _research_repo_lock serialization proof: exactly one succeeds, other conflicts!
        lock_outcomes: list[str] = []
        bar = threading.Barrier(2)

        def run_locked_racer(tag: str):
            bar.wait(timeout=5.0)
            try:
                research.init_topic(
                    nongit_init_ws, slug="race-locked", date="2027-01-10",
                    title=f"Locked {tag}", reuse=False, home=self.root / "init-home-shared",
                )
                lock_outcomes.append(f"{tag}:ok")
            except research.ResearchConflictError:
                lock_outcomes.append(f"{tag}:conflict")

        lt1 = threading.Thread(target=run_locked_racer, args=("A",))
        lt2 = threading.Thread(target=run_locked_racer, args=("B",))
        lt1.start()
        lt2.start()
        lt1.join(timeout=10.0)
        lt2.join(timeout=10.0)
        self.assertEqual(sum(1 for x in lock_outcomes if x.endswith(":ok")), 1, lock_outcomes)
        self.assertEqual(sum(1 for x in lock_outcomes if x.endswith(":conflict")), 1, lock_outcomes)

        # P0 #4: When a configured HFLOW_HOME ledger parent directory does NOT yet exist, prune's
        # delete guard locks the nearest existing ancestor WITHOUT creating HFLOW_HOME and blocks
        # a concurrent first-time Ledger.__init__ across the destructive OS call!
        anc_parent = self.root / "anc-lock-parent"
        anc_parent.mkdir()
        fresh_home = anc_parent / "never-created-home"
        anc_tmp_scan = self.root / "anc-tmp-scan"
        anc_target = anc_tmp_scan / "hflow-anc-victim"
        anc_target.mkdir(parents=True)
        anc_note = anc_target / "note.txt"
        anc_note.write_text("aged\n", encoding="utf-8")
        old_ts_anc = time.time() - 72 * 3600
        os.utime(anc_note, (old_ts_anc, old_ts_anc))
        os.utime(anc_target, (old_ts_anc, old_ts_anc))

        at_anc_delete = threading.Event()
        allow_anc_delete = threading.Event()
        ledger_init_done = threading.Event()
        real_del_tree = hflow_prune._delete_tree

        def pause_anc_delete(path_arg):
            if path_arg == anc_target:
                at_anc_delete.set()
                allow_anc_delete.wait(timeout=5.0)
            return real_del_tree(path_arg)

        anc_rep_holder: list[Any] = []

        def run_anc_prune():
            pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[anc_tmp_scan], runs_dir=None,
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            with (
                patch.dict(os.environ, {"HFLOW_HOME": str(fresh_home), "HFLOW_LEDGER_DB": ""}),
                patch.object(hflow_prune, "_delete_tree", side_effect=pause_anc_delete),
            ):
                anc_rep_holder.append(hflow_prune.run_prune(pol, ledger=None, apply=True))

        def run_first_ledger_init():
            Ledger(db_path=fresh_home / "ledger.db", runs_root=fresh_home / "runs")
            ledger_init_done.set()

        t_anc_p = threading.Thread(target=run_anc_prune)
        t_anc_p.start()
        self.assertTrue(at_anc_delete.wait(timeout=5.0))
        # Prune did NOT create fresh_home!
        self.assertFalse(fresh_home.exists())
        t_anc_l = threading.Thread(target=run_first_ledger_init)
        t_anc_l.start()
        # First-time Ledger.__init__ MUST block on LOCK_SH(anc_parent) while prune holds LOCK_EX!
        self.assertFalse(ledger_init_done.wait(timeout=0.15))
        self.assertFalse(fresh_home.exists())
        allow_anc_delete.set()
        t_anc_p.join(timeout=10.0)
        t_anc_l.join(timeout=10.0)
        self.assertTrue(ledger_init_done.is_set())
        self.assertTrue(anc_rep_holder[0].ok, anc_rep_holder[0].errors)
        self.assertFalse(anc_target.exists())
        self.assertTrue((fresh_home / "ledger.db").is_file())

        # P0 #5: Trailing-space HFLOW_LEDGER_DB resolves identically in promotion CLI and prune!
        if os.sep == "/":
            ts_db_dir = self.root / "ts-ledger-dir"
            ts_db_dir.mkdir()
            ts_db = ts_db_dir / "ledger-space "
            ts_ledger = Ledger(db_path=ts_db, runs_root=ts_db_dir / "runs")
            ts_run = "run-ts-db-cli"
            ts_ledger.create_run(self.spec, run_id=ts_run, base_sha=self.base)
            ts_ledger.update_run_status(ts_run, "completed")
            ts_art = ts_ledger.run_dir(ts_run) / "findings.md"
            ts_art.parent.mkdir(parents=True, exist_ok=True)
            ts_art.write_text("# Trailing-Space DB Findings\n", encoding="utf-8")
            hflow_memory.SharedMemory(ts_ledger).publish_artifact(
                ts_run, "task-tsdb", "att-tsdb", base_sha=self.base, subject_sha=self.base,
                files=[("report", ts_art)],
            )
            ts_scan = self.root / "ts-db-tmp-scan"
            ts_ws = ts_scan / "hflow-ts-db-ws"
            ts_ws.mkdir(parents=True)
            with patch.dict(os.environ, {"HFLOW_HOME": str(ts_db_dir), "HFLOW_LEDGER_DB": str(ts_db)}):
                self.assertEqual(hflow_prune._default_db_path(), ts_db.resolve())
                buf_out = StringIO()
                with redirect_stdout(buf_out):
                    rc = cli.main([
                        "research", "promote", "--repo", str(ts_ws),
                        "--topic", "tsdb", "--create", "--date", "2027-01-10",
                        "--from-run", ts_run, "--json",
                    ])
                self.assertEqual(rc, EXIT_OK, buf_out.getvalue())
                promoted_ts_file = ts_ws / "docs/research/2027-01-10-tsdb/findings.md"
                self.assertTrue(promoted_ts_file.is_file())
                os.utime(promoted_ts_file, (old_ts_anc, old_ts_anc))
                os.utime(ts_ws, (old_ts_anc, old_ts_anc))
                ts_pol = hflow_prune.PrunePolicy(
                    max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                    tmp_dirs=[ts_scan], runs_dir=None,
                    include_media=False, include_tmp=True, include_scratch=False,
                    include_rule_evidence=False, include_terminals=False,
                    include_finished_terminals=False, include_evolve=False,
                )
                ts_rep = hflow_prune.run_prune(ts_pol, ledger=None, apply=True)
            self.assertTrue(ts_rep.ok, ts_rep.errors)
            self.assertTrue(promoted_ts_file.is_file())
            self.assertEqual(len(ts_ledger.list_events(ts_run, event_types=["research.promoted"])), 1)

        # P1 #6 (a): Real promote_research() <-> Git worktree run_prune() end-to-end lock test!
        # Pause REAL promote_research AFTER atomic_write_contained wrote the destination file and
        # BEFORE _emit_research_event commits research.promoted -> run_prune MUST block on LOCK_EX
        # (proving promote_research's outer promo_lock_cm is active!), then wake up after commit
        # and ABORT git worktree remove!
        wt_e2e = self._branch_worktree("hf-e2e-promo-lock")
        self.write(wt_e2e / ".gitignore", "custom-e2e/\n")
        self.git("add", ".gitignore", cwd=wt_e2e)
        self.git("commit", "-qm", "Add custom-e2e gitignore", cwd=wt_e2e)
        self.git("merge", "--ff-only", "hf-e2e-promo-lock", cwd=self.repo)
        e2e_home = self.root / "e2e-promo-lock-home"
        e2e_ledger = Ledger(db_path=e2e_home / "ledger.db", runs_root=e2e_home / "runs")
        e2e_run = "run-e2e-promo-lock"
        e2e_ledger.create_run(self.spec, run_id=e2e_run, base_sha=self.base)
        e2e_ledger.register_attempt(
            e2e_run, "task-e2e", "att-e2e", runner="codex", role="worker",
            work_dir=str(wt_e2e), branch="hf-e2e-promo-lock", status="completed",
        )
        e2e_ledger.update_run_status(
            e2e_run, "completed",
            summary={"work_dir": str(wt_e2e), "work_branch": "hf-e2e-promo-lock"},
        )
        e2e_art = e2e_ledger.run_dir(e2e_run) / "e2e-report.md"
        e2e_art.parent.mkdir(parents=True, exist_ok=True)
        e2e_art.write_text("# E2E Locked Publication Report\n", encoding="utf-8")
        hflow_memory.SharedMemory(e2e_ledger).publish_artifact(
            e2e_run, "task-e2e", "att-e2e", base_sha=self.base, subject_sha=self.base,
            files=[("report", e2e_art)],
        )
        e2e_empty_tmp = self.root / "e2e-empty-tmp"
        e2e_empty_tmp.mkdir()
        e2e_pol = hflow_prune.PrunePolicy(
            max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
            tmp_dirs=[e2e_empty_tmp], runs_dir=e2e_home / "runs",
            include_media=False, include_tmp=True, include_scratch=False,
            include_rule_evidence=False, include_terminals=False,
            include_finished_terminals=False, include_evolve=False,
        )
        e2e_file_written = threading.Event()
        e2e_prune_entered = threading.Event()
        e2e_prune_done = threading.Event()
        e2e_prune_rep: list[Any] = []
        e2e_promo_res: list[Any] = []
        real_atomic_write = research.atomic_write_contained
        real_apply_gc_e2e = hflow_wt_gc.apply_run_git_gc

        def pause_promo_after_write(root_arg, rel_parts, data, **kwargs):
            res = real_atomic_write(root_arg, rel_parts, data, **kwargs)
            if rel_parts[-1] == "e2e-report.md" and not e2e_file_written.is_set():
                e2e_file_written.set()
                self.assertTrue(e2e_prune_entered.wait(timeout=5.0))
                # Prune MUST stay blocked on LOCK_EX while real promote_research holds promo_lock_cm!
                self.assertFalse(e2e_prune_done.wait(timeout=0.15))
            return res

        def signal_prune_enter(*args, **kwargs):
            e2e_prune_entered.set()
            return real_apply_gc_e2e(*args, **kwargs)

        def run_real_promo():
            e2e_promo_res.append(research.promote_research(
                wt_e2e, topic_ref="e2e-lock", create_topic=True, date="2027-01-10",
                from_run=e2e_run, cli_research_dir="custom-e2e",
                ledger=e2e_ledger, home=e2e_home,
            ))

        def run_e2e_prune():
            e2e_prune_rep.append(hflow_prune.run_prune(e2e_pol, ledger=None, apply=True))
            e2e_prune_done.set()

        with (
            patch.object(research, "atomic_write_contained", side_effect=pause_promo_after_write),
            patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=signal_prune_enter),
        ):
            tp1 = threading.Thread(target=run_real_promo)
            tp1.start()
            self.assertTrue(e2e_file_written.wait(timeout=5.0))
            tp2 = threading.Thread(target=run_e2e_prune)
            tp2.start()
            tp1.join(timeout=15.0)
            tp2.join(timeout=15.0)
        self.assertEqual(len(e2e_promo_res), 1)
        self.assertTrue(e2e_promo_res[0]["ok"])
        self.assertTrue(wt_e2e.is_dir())
        self.assertTrue((wt_e2e / "custom-e2e/2027-01-10-e2e-lock/e2e-report.md").is_file())
        self.assertTrue(any("active_path" in e for e in e2e_prune_rep[0].errors), e2e_prune_rep[0].errors)

        # P1 #6 (b): Non-Git delete_guard holds LOCK_EX across _delete_tree, blocking a concurrent
        # real promote_research() publication until _delete_tree completes!
        ng_l_scan = self.root / "ng-lock-del-scan"
        ng_l_victim = ng_l_scan / "hflow-ng-lock-victim"
        ng_l_victim.mkdir(parents=True)
        ng_l_f = ng_l_victim / "old.txt"
        ng_l_f.write_text("old\n", encoding="utf-8")
        os.utime(ng_l_f, (old_ts_anc, old_ts_anc))
        os.utime(ng_l_victim, (old_ts_anc, old_ts_anc))

        ng_l_home = self.root / "ng-lock-del-home"
        ng_l_ledger = Ledger(db_path=ng_l_home / "ledger.db", runs_root=ng_l_home / "runs")
        ng_l_run = "run-ng-lock-del"
        ng_l_ledger.create_run(self.spec, run_id=ng_l_run, base_sha=self.base)
        ng_l_ledger.update_run_status(ng_l_run, "completed")
        ng_l_art = ng_l_ledger.run_dir(ng_l_run) / "ng-note.md"
        ng_l_art.parent.mkdir(parents=True, exist_ok=True)
        ng_l_art.write_text("# Non-Git Concurrent Promote\n", encoding="utf-8")
        hflow_memory.SharedMemory(ng_l_ledger).publish_artifact(
            ng_l_run, "task-ngl", "att-ngl", base_sha=self.base, subject_sha=self.base,
            files=[("report", ng_l_art)],
        )
        from hflow import ledger as hflow_ledger

        at_ng_del = threading.Event()
        allow_ng_del = threading.Event()
        promo_at_lock = threading.Event()
        promo_entered_lock = threading.Event()
        ng_promo_done = threading.Event()
        real_ledger_io_lock = hflow_ledger.ledger_io_lock

        @contextlib.contextmanager
        def spy_ledger_io_lock(*args, **kwargs):
            is_promo = threading.current_thread().name == "ng-promo-worker"
            if is_promo:
                promo_at_lock.set()
            with real_ledger_io_lock(*args, **kwargs):
                if is_promo:
                    promo_entered_lock.set()
                yield

        def pause_ng_del(path_arg):
            if path_arg == ng_l_victim:
                at_ng_del.set()
                allow_ng_del.wait(timeout=5.0)
            return real_del_tree(path_arg)

        ng_l_rep: list[Any] = []

        def run_ng_l_prune():
            pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[ng_l_scan], runs_dir=ng_l_home / "runs",
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            with patch.object(hflow_prune, "_delete_tree", side_effect=pause_ng_del):
                ng_l_rep.append(hflow_prune.run_prune(pol, ledger=None, apply=True))

        ng_promo_res_holder: list[Any] = []

        def run_ng_l_promo():
            ng_promo_res_holder.append(research.promote_research(
                self.repo, topic_ref="ng-lock-promo", create_topic=True, date="2027-01-10",
                from_run=ng_l_run, ledger=ng_l_ledger, home=ng_l_home,
            ))
            ng_promo_done.set()

        with patch.object(hflow_ledger, "ledger_io_lock", side_effect=spy_ledger_io_lock):
            t_ngp = threading.Thread(target=run_ng_l_prune, name="ng-prune-worker")
            t_ngp.start()
            self.assertTrue(at_ng_del.wait(timeout=5.0))
            t_ngw = threading.Thread(target=run_ng_l_promo, name="ng-promo-worker")
            t_ngw.start()
            # Deterministically confirm promote_research finished preflight and reached promo_lock_cm,
            # and stayed blocked on LOCK_SH while _delete_tree held LOCK_EX!
            self.assertTrue(promo_at_lock.wait(timeout=5.0))
            self.assertFalse(promo_entered_lock.wait(timeout=0.15))
            self.assertFalse(ng_promo_done.is_set())
            allow_ng_del.set()
            t_ngp.join(timeout=10.0)
            t_ngw.join(timeout=10.0)
        self.assertTrue(promo_entered_lock.is_set())
        self.assertTrue(ng_promo_done.is_set())
        self.assertEqual(len(ng_promo_res_holder), 1)
        self.assertTrue(ng_promo_res_holder[0]["ok"])
        self.assertTrue((self.repo / "docs/research/2027-01-10-ng-lock-promo/ng-note.md").is_file())
        self.assertEqual(len(ng_l_ledger.list_events(ng_l_run, event_types=["research.promoted"])), 1)
        self.assertTrue(ng_l_rep[0].ok, ng_l_rep[0].errors)
        self.assertFalse(ng_l_victim.exists())

    def test_vrd_f031_all_seven_defects(self):
        import contextlib
        import threading
        from hflow import (
            ledger as hflow_ledger,
            prune as hflow_prune,
        )

        # P0 #1: Multi-level missing ledger parent dirs (a/b/c/ledger.db where BOTH b and c are
        # initially absent): stepwise hand-over-hand LOCK_SH holds b immediately after creating b,
        # so concurrent prune --apply targeting a/b/c BLOCKS on LOCK_EX(b) until Ledger.__init__
        # creates c and initializes ledger.db, then re-targets c and reloads the initialized DB!
        ml_root = self.root / "ml-root"
        ml_root.mkdir()
        ml_home = ml_root / "mid-b" / "leaf-c"
        ml_scan = self.root / "ml-tmp-scan"
        ml_victim = ml_scan / "hflow-ml-victim"
        ml_victim.mkdir(parents=True)
        ml_note = ml_victim / "note.txt"
        ml_note.write_text("multi-level\n", encoding="utf-8")
        old_ts_ml = time.time() - 72 * 3600
        os.utime(ml_note, (old_ts_ml, old_ts_ml))
        os.utime(ml_victim, (old_ts_ml, old_ts_ml))

        mid_b_locked = threading.Event()
        allow_leaf_c = threading.Event()
        prune_at_lock = threading.Event()
        prune_entered_lock = threading.Event()
        real_io_lock = hflow_ledger.ledger_io_lock

        @contextlib.contextmanager
        def spy_ml_lock(paths, *, exclusive=False):
            is_prune = threading.current_thread().name == "ml-prune"
            if is_prune and exclusive:
                prune_at_lock.set()
            with real_io_lock(paths, exclusive=exclusive):
                if is_prune and exclusive:
                    prune_entered_lock.set()
                # Pause Ledger.__init__ RIGHT AFTER acquiring LOCK_SH on newly created mid-b
                # and BEFORE creating leaf-c!
                if (
                    not exclusive
                    and threading.current_thread().name == "ml-ledger-init"
                    and isinstance(paths, Path)
                    and paths.parent.name == "mid-b"
                    and not mid_b_locked.is_set()
                ):
                    mid_b_locked.set()
                    allow_leaf_c.wait(timeout=5.0)
                yield

        ml_prune_rep: list[Any] = []

        def run_ml_ledger():
            led = Ledger(db_path=ml_home / "ledger.db", runs_root=ml_home / "runs")
            led.create_run(self.spec, run_id="run-ml", base_sha=self.base)
            led.update_run_status("run-ml", "completed")

        def run_ml_prune():
            pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[ml_scan], runs_dir=None,
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            with patch.dict(os.environ, {"HFLOW_HOME": str(ml_home), "HFLOW_LEDGER_DB": ""}):
                ml_prune_rep.append(hflow_prune.run_prune(pol, ledger=None, apply=True))

        with patch.object(hflow_ledger, "ledger_io_lock", side_effect=spy_ml_lock):
            t_init = threading.Thread(target=run_ml_ledger, name="ml-ledger-init")
            t_init.start()
            self.assertTrue(mid_b_locked.wait(timeout=5.0))
            self.assertTrue((ml_root / "mid-b").is_dir())
            self.assertFalse(ml_home.exists())
            t_pr = threading.Thread(target=run_ml_prune, name="ml-prune")
            t_pr.start()
            # Prune MUST reach LOCK_EX(mid-b) and stay BLOCKED while Ledger.__init__ holds LOCK_SH(mid-b)!
            self.assertTrue(prune_at_lock.wait(timeout=5.0))
            self.assertFalse(prune_entered_lock.wait(timeout=0.15))
            allow_leaf_c.set()
            t_init.join(timeout=10.0)
            t_pr.join(timeout=10.0)
        self.assertTrue(prune_entered_lock.is_set())
        self.assertTrue((ml_home / "ledger.db").is_file())
        self.assertTrue(ml_prune_rep[0].ok, ml_prune_rep[0].errors)

        # P0 #2: (a) Publishing >16 MiB SUMMARY.md fails closed upfront in both promote_research
        # and init_topic; (b) A manually placed >16 MiB SUMMARY.md does NOT brick follow-up
        # unrelated note promotions OR smaller --overwrite SUMMARY.md replacements!
        manual_topic = self.repo / "docs/research/2027-01-11-manual-big"
        manual_sum = manual_topic / "SUMMARY.md"
        manual_topic.mkdir(parents=True, exist_ok=True)
        manual_sum.write_bytes(b"# Huge Manual Summary\n" + (b"z" * (16 * 1024 * 1024 + 1024)))
        self.assertGreater(manual_sum.stat().st_size, research.MAX_TEXT_READ_BYTES)
        research.sync_index(self.repo)

        # (b1) Adding an unrelated note succeeds cleanly with a warning (topic NOT bricked!)
        extra_note = self.write(self.root / "extra-note.md", "# Extra Note\nFollow-up finding.\n")
        res_extra = research.promote_research(
            self.repo, topic_ref="2027-01-11-manual-big", from_paths=[extra_note],
        )
        self.assertTrue(res_extra["ok"])
        self.assertTrue((manual_topic / "extra-note.md").is_file())
        self.assertTrue(any("oversized" in w.lower() for w in res_extra.get("warnings", [])), res_extra)
        self.assertGreater(manual_sum.stat().st_size, research.MAX_TEXT_READ_BYTES)

        # (b2) Explicitly replacing the oversized SUMMARY.md with a smaller <=16 MiB summary succeeds!
        small_sum = self.write(
            self.root / "repaired-summary.md",
            "---\nschema_version: 1\ntopic_id: 2027-01-11-manual-big\ntitle: Repaired Topic\n"
            "date: 2027-01-11\nstatus: active\nsummary: Back under 16 MiB.\n---\n# Repaired Topic\n",
        )
        res_repair = research.promote_research(
            self.repo, topic_ref="2027-01-11-manual-big",
            from_paths=[small_sum], target_name="SUMMARY.md", on_conflict="overwrite",
        )
        self.assertTrue(res_repair["ok"])
        self.assertIn("Repaired Topic", (self.repo / "docs/research/INDEX.md").read_text(encoding="utf-8"))

        # P0 #3: On a case-insensitive filesystem, init_topic deduplicates differently cased stub
        # names in preflight and creation so INDEX.md doc counts match disk 1-to-1!
        ci_topic = self.repo / "docs/research/2027-01-11-cistub"
        self.write(
            ci_topic / "SUMMARY.md",
            "---\nschema_version: 1\ntopic_id: 2027-01-11-cistub\ntitle: CI Stub\n"
            "date: 2027-01-11\nstatus: active\nsummary: Case-insensitive stubs.\n---\n# CI Stub\n",
        )
        self.write(ci_topic / "note.md", "# Note\n")
        research.sync_index(self.repo)
        with (
            patch.object(research, "_fs_is_case_insensitive", return_value=True),
            patch.object(research, "_rename_swap_at", return_value=False),
        ):
            ci_reuse = research.init_topic(
                self.repo, slug="cistub", date="2027-01-11",
                reuse=True, docs=["Note.md", "NOTE.md"],
            )
            self.assertTrue(ci_reuse["ok"])
            self.assertEqual(ci_reuse["created_files"], [])
        with patch.object(research, "_fs_is_case_insensitive", return_value=True):
            ci_new = research.init_topic(
                self.repo, slug="cistub-new", date="2027-01-11",
                docs=["Alpha.md", "alpha.md"],
            )
            self.assertTrue(ci_new["ok"])
            # Exactly SUMMARY.md + one Alpha.md stub!
            self.assertEqual(len(ci_new["created_files"]), 2, ci_new["created_files"])

        # P1 #4: Exact 16 MiB SUMMARY.md containing an invalid UTF-8 byte (0xff) MUST NOT inflate
        # past 16 MiB on no-write promotion preflight (raw disk byte count stays <= 16 MiB)!
        raw16_topic = self.repo / "docs/research/2027-01-11-raw16"
        raw16_header = (
            b"---\nschema_version: 1\ntopic_id: 2027-01-11-raw16\ntitle: Raw16 Title\n"
            b"date: 2027-01-11\nstatus: active\nsummary: Exact 16 MiB summary.\n"
            b"documents:\n- same.md\n---\n# Raw16 Title\n\n"
        )
        raw16_body_pad = b"a" * (research.MAX_TEXT_READ_BYTES - len(raw16_header) - 2) + b"\xff\n"
        raw16_bytes = raw16_header + raw16_body_pad
        self.assertEqual(len(raw16_bytes), research.MAX_TEXT_READ_BYTES)
        self.assertGreater(len(raw16_bytes.decode("utf-8", errors="replace").encode("utf-8")), research.MAX_TEXT_READ_BYTES)
        raw16_topic.mkdir(parents=True, exist_ok=True)
        (raw16_topic / "SUMMARY.md").write_bytes(raw16_bytes)
        raw16_note = self.write(raw16_topic / "same.md", "# Same Note\n")
        research.sync_index(self.repo)
        self.assertIn("Raw16 Title", (self.repo / "docs/research/INDEX.md").read_text(encoding="utf-8"))
        with patch.object(research, "_rename_swap_at", return_value=False):
            raw16_res = research.promote_research(
                self.repo, topic_ref="2027-01-11-raw16",
                from_paths=[raw16_note], target_name="same.md",
            )
            self.assertTrue(raw16_res["ok"])
        # Clean up 16 MiB file so subsequent syncs stay fast
        (raw16_topic / "SUMMARY.md").unlink()
        raw16_note.unlink()
        raw16_topic.rmdir()
        research.sync_index(self.repo)

        # P1 #6: Run-backed promotion preserves significant trailing whitespace in recorded attempt work_dir!
        if os.sep == "/":
            wt_sp_run = self.root / "wt-run-space "
            self.git("worktree", "add", "-b", "hf-run-space", str(wt_sp_run), "HEAD")
            self.write(
                wt_sp_run / "docs/research/2027-01-11-tsrun/spaced-finding.md",
                "# Spaced Worktree Finding\nDiscovered without stripping work_dir.\n",
            )
            sp_home = self.root / "ts-run-wt-home"
            sp_ledger = Ledger(db_path=sp_home / "ledger.db", runs_root=sp_home / "runs")
            sp_run = "run-ts-worktree"
            sp_ledger.create_run(self.spec, run_id=sp_run, base_sha=self.base)
            sp_ledger.register_attempt(
                sp_run, "task-spwt", "att-spwt", runner="codex", role="worker",
                work_dir=str(wt_sp_run), branch="hf-run-space", status="completed",
            )
            sp_ledger.update_run_status(sp_run, "completed")
            sp_res = research.promote_research(
                self.repo, topic_ref="tsrun", create_topic=True, date="2027-01-11",
                from_run=sp_run, ledger=sp_ledger, home=sp_home,
            )
            self.assertTrue(sp_res["ok"])
            self.assertTrue(
                (self.repo / "docs/research/2027-01-11-tsrun/spaced-finding.md").is_file()
            )

        # P1 #7: README.md and README.zh-CN.md document the 16 MiB SUMMARY.md cap and keep
        # --discard-unmerged clearly scoped to v3 stop vs --force on legacy v1 close!
        repo_root = Path(__file__).resolve().parent.parent
        for readme_name in ("README.md", "README.zh-CN.md"):
            text = (repo_root / readme_name).read_text(encoding="utf-8")
            self.assertIn("16 MiB", text, readme_name)
            self.assertNotIn("--discard-unmerged` / `--force", text, readme_name)
            self.assertNotIn("--discard-unmerged` 或 `--force", text, readme_name)

    def test_vrd_fe48_all_eight_defects(self):
        import contextlib
        import threading
        from hflow import (
            ledger as hflow_ledger,
            memory as hflow_memory,
            prune as hflow_prune,
            v1_driver as hflow_v1,
            worktree_gc as hflow_wt_gc,
        )

        # P0 #1: Closeout/delivery cleanup preserves trailing whitespace in recorded attempt work_dir
        # so a recorded 'wt-close-target ' NEVER targets the distinct sibling 'wt-close-target'!
        if os.sep == "/":
            wt_plain = self.root / "wt-close-target"
            wt_spaced = self.root / "wt-close-target "
            self.git("worktree", "add", "-b", "hf-close-plain", str(wt_plain), "HEAD")
            self.git("worktree", "add", "-b", "hf-close-spaced", str(wt_spaced), "HEAD")
            self.write(wt_spaced / "docs/research/2027-01-12-sp/note.md", "# Spaced WT Research\n")

            cl_home = self.root / "close-space-home"
            cl_ledger = Ledger(db_path=cl_home / "ledger.db", runs_root=cl_home / "runs")
            cl_run = "run-close-space"
            cl_ledger.create_run(self.spec, run_id=cl_run, base_sha=self.base)
            cl_ledger.register_attempt(
                cl_run, "task-cl", "att-cl", runner="codex", role="worker",
                work_dir=str(wt_spaced), branch="hf-close-spaced", status="completed",
            )
            cl_run_rec = cl_ledger.get_run(cl_run)
            cl_attempts = cl_ledger.list_attempts(cl_run)
            cleanup_fn = cli._build_run_cleanup_fn(
                cl_attempts,
                repo_path=str(self.repo),
                main_work_dir=None,
                ledger=cl_ledger,
                run=cl_run_rec,
                research_policy=ResearchPolicy(),
            )
            self.assertIsNotNone(cleanup_fn)
            cl_res = cleanup_fn()
            self.assertTrue(cl_res["ok"], cl_res)
            # Plain sibling MUST be untouched; spaced worktree was salvaged & removed!
            self.assertTrue(wt_plain.is_dir())
            self.assertFalse(wt_spaced.exists())
            salvaged = cl_ledger.list_manifests(cl_run)
            self.assertTrue(
                any(any(e.kind == "research_salvage" for e in m.entries) for m in salvaged),
                salvaged,
            )

        # P0 #2: Oversized SUMMARY.md recovery:
        # (a) 16,777,259-byte SUMMARY.md with oversized frontmatter comment is NEVER marked 'unchanged'
        # when replaced via --overwrite with a 15-byte summary!
        ov_topic = self.repo / "docs/research/2027-01-12-ovrec"
        ov_topic.mkdir(parents=True, exist_ok=True)
        ov_sum = ov_topic / "SUMMARY.md"
        ov_comment_pad = "# " + ("c" * (research.MAX_TEXT_READ_BYTES - 120)) + "\n"
        ov_big_bytes = (
            "---\nschema_version: 1\ntopic_id: 2027-01-12-ovrec\ntitle: Short\n"
            "date: 2027-01-12\nstatus: active\nsummary: \"\"\n"
            + ov_comment_pad
            + "---\n# Short\n"
        ).encode("utf-8")
        self.assertGreater(len(ov_big_bytes), research.MAX_TEXT_READ_BYTES)
        ov_sum.write_bytes(ov_big_bytes)
        short_rep = self.write(self.root / "short-replacement.md", "# Short\n")
        res_ov = research.promote_research(
            self.repo, topic_ref="2027-01-12-ovrec",
            from_paths=[short_rep], target_name="SUMMARY.md", on_conflict="overwrite",
        )
        self.assertTrue(res_ov["ok"])
        self.assertEqual(res_ov["items"][0]["status"], "overwritten")
        self.assertLess(ov_sum.stat().st_size, 4096)

        # (b) Existing >100 MiB SUMMARY.md (sparse file, zero real disk blocks) does NOT crash
        # destination fingerprinting: on_conflict='fail' raises ResearchConflictError, and
        # on_conflict='overwrite' cleanly replaces it!
        with open(ov_sum, "wb") as fh:
            fh.truncate(research.MAX_RESEARCH_FILE_BYTES + 4096)
        self.assertGreater(ov_sum.stat().st_size, research.MAX_RESEARCH_FILE_BYTES)
        with self.assertRaises(research.ResearchConflictError):
            research.promote_research(
                self.repo, topic_ref="2027-01-12-ovrec",
                from_paths=[short_rep], target_name="SUMMARY.md", on_conflict="fail",
            )
        res_ov100 = research.promote_research(
            self.repo, topic_ref="2027-01-12-ovrec",
            from_paths=[short_rep], target_name="SUMMARY.md", on_conflict="overwrite",
        )
        self.assertTrue(res_ov100["ok"])
        self.assertEqual(res_ov100["items"][0]["status"], "overwritten")
        self.assertLess(ov_sum.stat().st_size, 4096)

        # P0 #3: (a) Exact mkdir -> LOCK_SH handoff gap when 2+ parent dirs are missing:
        # pause Ledger.__init__ AFTER creating mid-b and BEFORE acquiring LOCK_SH(mid-b) (while
        # ONLY holding LOCK_SH(ho_root)!) -> prune MUST block on LOCK_EX(ho_root) instead of
        # slipping into unlocked mid-b!
        ho_root = self.root / "handoff-root"
        ho_root.mkdir()
        ho_home = ho_root / "mid-gap" / "leaf-gap"
        ho_scan = self.root / "handoff-tmp-scan"
        ho_victim = ho_scan / "hflow-ho-victim"
        ho_victim.mkdir(parents=True)
        ho_f = ho_victim / "old.txt"
        ho_f.write_text("old\n", encoding="utf-8")
        old_ts_ho = time.time() - 72 * 3600
        os.utime(ho_f, (old_ts_ho, old_ts_ho))
        os.utime(ho_victim, (old_ts_ho, old_ts_ho))

        mid_created_not_locked = threading.Event()
        allow_mid_lock = threading.Event()
        ho_prune_at_lock = threading.Event()
        ho_prune_entered = threading.Event()
        real_io_lock = hflow_ledger.ledger_io_lock

        @contextlib.contextmanager
        def spy_handoff_lock(paths, *, exclusive=False):
            tname = threading.current_thread().name
            if tname == "ho-prune" and exclusive:
                ho_prune_at_lock.set()
            # Pause BEFORE acquiring LOCK_SH on newly created mid-gap!
            if (
                not exclusive
                and tname == "ho-ledger-init"
                and isinstance(paths, Path)
                and paths.parent.name == "mid-gap"
                and not mid_created_not_locked.is_set()
            ):
                mid_created_not_locked.set()
                allow_mid_lock.wait(timeout=5.0)
            with real_io_lock(paths, exclusive=exclusive):
                if tname == "ho-prune" and exclusive:
                    ho_prune_entered.set()
                yield

        ho_prune_rep: list[Any] = []

        def run_ho_ledger():
            Ledger(db_path=ho_home / "ledger.db", runs_root=ho_home / "runs")

        def run_ho_prune():
            pol = hflow_prune.PrunePolicy(
                max_age_days=0.0, max_total_mb=0.0, tmp_max_age_hours=0.0,
                tmp_dirs=[ho_scan], runs_dir=None,
                include_media=False, include_tmp=True, include_scratch=False,
                include_rule_evidence=False, include_terminals=False,
                include_finished_terminals=False, include_evolve=False,
            )
            with patch.dict(os.environ, {"HFLOW_HOME": str(ho_home), "HFLOW_LEDGER_DB": ""}):
                ho_prune_rep.append(hflow_prune.run_prune(pol, ledger=None, apply=True))

        with patch.object(hflow_ledger, "ledger_io_lock", side_effect=spy_handoff_lock):
            t_hl = threading.Thread(target=run_ho_ledger, name="ho-ledger-init")
            t_hl.start()
            self.assertTrue(mid_created_not_locked.wait(timeout=5.0))
            # mid-gap EXISTS on disk, leaf-gap does NOT, and Ledger has NOT acquired LOCK_SH(mid-gap) yet!
            self.assertTrue((ho_root / "mid-gap").is_dir())
            self.assertFalse(ho_home.exists())
            t_hp = threading.Thread(target=run_ho_prune, name="ho-prune")
            t_hp.start()
            self.assertTrue(ho_prune_at_lock.wait(timeout=5.0))
            # Prune MUST block on LOCK_EX(ho_root) during the mkdir -> LOCK_SH handoff gap!
            self.assertFalse(ho_prune_entered.wait(timeout=0.15))
            allow_mid_lock.set()
            t_hl.join(timeout=10.0)
            t_hp.join(timeout=10.0)
        self.assertTrue(ho_prune_entered.is_set())
        self.assertTrue((ho_home / "ledger.db").is_file())
        self.assertTrue(ho_prune_rep[0].ok, ho_prune_rep[0].errors)

        # (b) Legacy v1 _v1_existing_ledger() delegates directory creation to Ledger.__init__
        # (never calls mkdir outside ledger_io_lock), so it blocks while LOCK_EX holds the ancestor!
        v1_parent = self.root / "v1-lock-parent"
        v1_parent.mkdir()
        v1_db = v1_parent / "v1-mid" / "v1-leaf" / "ledger.db"
        v1_done = threading.Event()

        def run_v1_init():
            with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(v1_db), "HFLOW_HOME": ""}):
                led = hflow_v1._v1_existing_ledger()
                self.assertIsNotNone(led)
            v1_done.set()

        with hflow_ledger.ledger_io_lock(v1_db, exclusive=True):
            tv1 = threading.Thread(target=run_v1_init)
            tv1.start()
            self.assertFalse(v1_done.wait(timeout=0.15))
            self.assertFalse((v1_parent / "v1-mid").exists())
        tv1.join(timeout=10.0)
        self.assertTrue(v1_done.is_set())
        self.assertTrue(v1_db.is_file())

        # P0 #4 + P1 #6: (a) macOS APFS NFC/NFD Unicode stub deduplication ('Café.md' vs 'Cafe\u0301.md');
        # (b) _fs_is_case_insensitive inspects the research subtree's own st_dev mount;
        # (c) File-vs-directory stub conflict ('Notes' vs 'notes/details.md') rejected BEFORE dry_run!
        if sys.platform == "darwin":
            nfc_cafe = "Caf\u00e9.md"
            nfd_cafe = "Cafe\u0301.md"
            dry_cafe = research.init_topic(
                self.repo, slug="apfs-unicode", date="2027-01-12",
                docs=[nfc_cafe, nfd_cafe], dry_run=True,
            )
            self.assertEqual(len(dry_cafe["created_files"]), 2, dry_cafe["created_files"])
            real_cafe = research.init_topic(
                self.repo, slug="apfs-unicode", date="2027-01-12",
                docs=[nfc_cafe, nfd_cafe],
            )
            self.assertTrue(real_cafe["ok"])
            self.assertEqual(len(real_cafe["created_files"]), 2)

        with patch.object(research, "_fs_is_case_insensitive", return_value=True):
            with self.assertRaisesRegex(research.ResearchPathError, "Conflicting file and directory stub paths"):
                research.init_topic(
                    self.repo, slug="stub-dir-conflict", date="2027-01-12",
                    docs=["Notes", "notes/details.md"], dry_run=True,
                )
            self.assertFalse((self.repo / "docs/research/2027-01-12-stub-dir-conflict").exists())

        # Mount-aware _fs_is_case_insensitive: research subtree on a different st_dev than workspace_root
        # uses its own child entry's case semantics instead of workspace_root's parent!
        mount_ws = self.root / "mount-ws"
        mount_res = mount_ws / "docs" / "research"
        mount_res.mkdir(parents=True)
        (mount_res / "Alpha.md").write_text("# A\n", encoding="utf-8")
        real_lstat = os.lstat

        def fake_mount_lstat(p, *args, **kwargs):
            ps = str(p)
            if ps.endswith("/research/aLPHA.MD"):
                raise FileNotFoundError(ps)
            st = real_lstat(p, *args, **kwargs)
            if "/docs/research" in ps:
                # Simulate separate case-sensitive mount (distinct st_dev=99999)
                return os.stat_result((st.st_mode, st.st_ino, 99999, st.st_nlink, st.st_uid, st.st_gid, st.st_size, st.st_atime, st.st_mtime, st.st_ctime))
            return st

        with patch.object(os, "lstat", side_effect=fake_mount_lstat):
            self.assertFalse(research._fs_is_case_insensitive(mount_res))

        # P0 #5: hflow stop --apply (and plan_stop_run) protect Git-ignored, ledger-recorded
        # promoted research written into a worktree via a one-off --research-dir override!
        wt_stop = self._branch_worktree("hf-stop-custom-res")
        self.write(wt_stop / ".gitignore", "custom-stop/\n")
        self.git("add", ".gitignore", cwd=wt_stop)
        self.git("commit", "-qm", "Add custom-stop gitignore", cwd=wt_stop)
        self.git("merge", "--ff-only", "hf-stop-custom-res", cwd=self.repo)

        st_home = self.root / "stop-custom-res-home"
        st_ledger = Ledger(db_path=st_home / "ledger.db", runs_root=st_home / "runs")
        st_run = "run-stop-custom-res"
        st_ledger.create_run(self.spec, run_id=st_run, base_sha=self.base)
        st_ledger.register_attempt(
            st_run, "task-st", "att-st", runner="codex", role="worker",
            work_dir=str(wt_stop), branch="hf-stop-custom-res", status="completed",
        )
        st_ledger.update_run_status(
            st_run, "awaiting_closeout",
            summary={"work_dir": str(wt_stop), "work_branch": "hf-stop-custom-res"},
        )
        st_art = st_ledger.run_dir(st_run) / "oneoff.md"
        st_art.parent.mkdir(parents=True, exist_ok=True)
        st_art.write_text("# One-Off Custom Dir Promoted Report\n", encoding="utf-8")
        hflow_memory.SharedMemory(st_ledger).publish_artifact(
            st_run, "task-st", "att-st", base_sha=self.base, subject_sha=self.base,
            files=[("report", st_art)],
        )
        st_promo = research.promote_research(
            wt_stop, topic_ref="oneoff", create_topic=True, date="2027-01-12",
            from_run=st_run, cli_research_dir="custom-stop",
            ledger=st_ledger, home=st_home,
        )
        self.assertTrue(st_promo["ok"])
        oneoff_dest = wt_stop / "custom-stop/2027-01-12-oneoff/oneoff.md"
        self.assertTrue(oneoff_dest.is_file())

        stop_plan = hflow_wt_gc.plan_stop_run(
            st_ledger, st_run, runs_dirs=[st_home / "runs"], discard_unmerged=False,
        )
        self.assertTrue(stop_plan.ok, stop_plan.errors)
        self.assertTrue(
            any(p.worktree_path == str(wt_stop.resolve()) and p.action == "keep" and p.reason == "active_path"
                for p in stop_plan.git_gc.plans),
            [p.to_dict() for p in stop_plan.git_gc.plans],
        )
        stop_exec = hflow_wt_gc.execute_stop_run(
            st_ledger, st_run, runs_dirs=[st_home / "runs"], discard_unmerged=False,
            list_terminals_fn=lambda: [],
        )
        self.assertTrue(stop_exec.ok, stop_exec.errors)
        self.assertTrue(wt_stop.is_dir())
        self.assertTrue(oneoff_dest.is_file())

        # P1 #8: formal/manifest.json marks DG-05 resolved (18 open, 1 resolved = 19 total)
        # matching both README.md and README.zh-CN.md!
        repo_root = Path(__file__).resolve().parent.parent
        manifest_data = json.loads((repo_root / "formal/manifest.json").read_text(encoding="utf-8"))
        all_findings = [f for s in manifest_data["specs"] for f in s["known_findings"]]
        dg05 = next(f for f in all_findings if f["id"] == "DG-05")
        self.assertEqual(dg05["status"], "resolved")
        self.assertEqual(sum(1 for f in all_findings if f["status"] == "open"), 18)
        self.assertEqual(sum(1 for f in all_findings if f["status"] == "resolved"), 1)
        self.assertIn("`18` open, `1` resolved", (repo_root / "README.md").read_text(encoding="utf-8"))
        self.assertIn("`18` 项待修、`1` 项已解", (repo_root / "README.zh-CN.md").read_text(encoding="utf-8"))

    def test_vrd_b6c8_all_seven_defects(self):
        import contextlib
        import sqlite3
        from hflow import (
            delivery as hflow_delivery,
            memory as hflow_memory,
            prune as hflow_prune,
            qa_closeout as hflow_qa,
            worktree_gc as hflow_wt_gc,
        )

        # P0 #1: (a) A malformed research.promoted envelope in SQLite MUST NOT hide a valid
        # research.promoted event for the same run, and stop --apply MUST fail closed on corrupt
        # promotion rows instead of treating a failed read as empty!
        wt_cor = self._branch_worktree("hf-corrupt-promo-stop")
        self.write(wt_cor / ".gitignore", "custom-cor/\n")
        self.git("add", ".gitignore", cwd=wt_cor)
        self.git("commit", "-qm", "Add custom-cor gitignore", cwd=wt_cor)
        self.git("merge", "--ff-only", "hf-corrupt-promo-stop", cwd=self.repo)

        cor_home = self.root / "corrupt-promo-home"
        cor_ledger = Ledger(db_path=cor_home / "ledger.db", runs_root=cor_home / "runs")
        cor_run = "run-corrupt-promo"
        cor_ledger.create_run(self.spec, run_id=cor_run, base_sha=self.base)
        cor_ledger.register_attempt(
            cor_run, "task-cor", "att-cor", runner="codex", role="worker",
            work_dir=str(wt_cor), branch="hf-corrupt-promo-stop", status="completed",
        )
        cor_ledger.update_run_status(
            cor_run, "awaiting_closeout",
            summary={"work_dir": str(wt_cor), "work_branch": "hf-corrupt-promo-stop"},
        )
        cor_dest = wt_cor / "custom-cor" / "findings.md"
        cor_dest.parent.mkdir(parents=True, exist_ok=True)
        cor_bytes = b"# Valid Promoted Findings Alongside Corrupt Row\n"
        cor_dest.write_bytes(cor_bytes)
        cor_ledger.append_event(
            cor_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(wt_cor),
                "promoted_files": ["custom-cor/findings.md"],
                "sha256s": [hashlib.sha256(cor_bytes).hexdigest()],
            },
        )
        # Inject one malformed JSON envelope for the SAME run!
        with contextlib.closing(sqlite3.connect(cor_ledger.db_path)) as c_bad:
            c_bad.execute(
                "INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (cor_run, 9999, "evt-corrupt-1", "research.promoted", "", "", "", "{not-valid-json"),
            )
            c_bad.commit()
        # Non-strict scan still decodes the valid row (not hidden by corrupt row!)
        non_strict_paths, _ = hflow_prune._collect_protected_research_destinations(
            cor_ledger, {}, raise_on_error=False,
        )
        self.assertIn(cor_dest.resolve(), non_strict_paths)
        # Strict stop --apply FAILS CLOSED and preserves wt_cor + findings.md!
        cor_stop = hflow_wt_gc.execute_stop_run(
            cor_ledger, cor_run, runs_dirs=[cor_home / "runs"], discard_unmerged=False,
            list_terminals_fn=lambda: [],
        )
        self.assertFalse(cor_stop.ok)
        self.assertTrue(wt_cor.is_dir())
        self.assertEqual(cor_dest.read_bytes(), cor_bytes)
        ro_view, ro_errs, ro_blocked = hflow_prune._read_only_ledger(cor_home / "ledger.db")
        self.assertFalse(ro_blocked, ro_errs)
        self.assertGreaterEqual(getattr(ro_view, "_corrupt_promotions", 0), 1)
        with self.assertRaisesRegex(OSError, "corrupt research.promoted"):
            hflow_prune._collect_protected_research_destinations(ro_view, {}, raise_on_error=True)

        # P1 #6 (stop live removal guard): Start with a CLEAN worktree (plan action='remove'),
        # inject a late promotion right after _registrations (before _stop_remove_guard runs),
        # and verify _stop_remove_guard catches it under LOCK_EX and keeps the worktree!
        wt_st_late = self._branch_worktree("hf-stop-live-guard")
        self.write(wt_st_late / ".gitignore", "custom-stlate/\n")
        self.git("add", ".gitignore", cwd=wt_st_late)
        self.git("commit", "-qm", "Add custom-stlate gitignore", cwd=wt_st_late)
        self.git("merge", "--ff-only", "hf-stop-live-guard", cwd=self.repo)
        stl_file = wt_st_late / "custom-stlate" / "late.md"
        stl_file.parent.mkdir(parents=True, exist_ok=True)
        stl_bytes = b"# Late Stop Guard Promotion\n"
        stl_file.write_bytes(stl_bytes)

        stl_home = self.root / "stop-live-guard-home"
        stl_ledger = Ledger(db_path=stl_home / "ledger.db", runs_root=stl_home / "runs")
        stl_run = "run-stop-live-guard"
        stl_ledger.create_run(self.spec, run_id=stl_run, base_sha=self.base)
        stl_ledger.register_attempt(
            stl_run, "task-stl", "att-stl", runner="codex", role="worker",
            work_dir=str(wt_st_late), branch="hf-stop-live-guard", status="completed",
        )
        stl_ledger.update_run_status(
            stl_run, "awaiting_closeout",
            summary={"work_dir": str(wt_st_late), "work_branch": "hf-stop-live-guard"},
        )
        stl_plan = hflow_wt_gc.plan_stop_run(
            stl_ledger, stl_run, runs_dirs=[stl_home / "runs"], discard_unmerged=False,
        )
        self.assertTrue(
            any(p.worktree_path == str(wt_st_late.resolve()) and p.action == "remove" for p in stl_plan.git_gc.plans),
            [p.to_dict() for p in stl_plan.git_gc.plans],
        )
        real_wt_regs = hflow_wt_gc._registrations
        real_apply_run_gc = hflow_wt_gc.apply_run_git_gc
        stl_state = {"in_apply": False, "reg_calls": 0, "injected": False}

        def wrap_stl_apply(*args, **kwargs):
            stl_state["in_apply"] = True
            try:
                return real_apply_run_gc(*args, **kwargs)
            finally:
                stl_state["in_apply"] = False

        def wrap_stl_regs(repo_arg):
            res = real_wt_regs(repo_arg)
            if stl_state["in_apply"]:
                stl_state["reg_calls"] += 1
                if stl_state["reg_calls"] == 2 and not stl_state["injected"]:
                    stl_state["injected"] = True
                    stl_ledger.append_event(
                        stl_run, "research.promoted", "coordinator",
                        payload={
                            "repo_root": str(wt_st_late),
                            "promoted_files": ["custom-stlate/late.md"],
                            "sha256s": [hashlib.sha256(stl_bytes).hexdigest()],
                        },
                    )
            return res

        with (
            patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=wrap_stl_apply),
            patch.object(hflow_wt_gc, "_registrations", side_effect=wrap_stl_regs),
        ):
            stl_exec = hflow_wt_gc.execute_stop_run(
                stl_ledger, stl_run, runs_dirs=[stl_home / "runs"], discard_unmerged=False,
                list_terminals_fn=lambda: [],
            )
        self.assertTrue(stl_state["injected"])
        self.assertTrue(wt_st_late.is_dir())
        self.assertEqual(stl_file.read_bytes(), stl_bytes)
        self.assertTrue(any("active_path" in e for e in stl_exec.errors), stl_exec.errors)

        # P0 #2: Run-scoped closeout --apply preserves BOTH secondary AND primary worktrees
        # containing a ledger-recorded promoted destination under a Git-ignored one-off --research-dir!
        # (a) Secondary worktree via cli._build_run_cleanup_fn:
        wt_sec = self._branch_worktree("hf-close-sec-promo")
        self.write(wt_sec / ".gitignore", "custom-sec/\n")
        self.git("add", ".gitignore", cwd=wt_sec)
        self.git("commit", "-qm", "Add custom-sec gitignore", cwd=wt_sec)
        self.git("merge", "--ff-only", "hf-close-sec-promo", cwd=self.repo)
        sec_home = self.root / "close-sec-promo-home"
        sec_ledger = Ledger(db_path=sec_home / "ledger.db", runs_root=sec_home / "runs")
        sec_run = "run-close-sec-promo"
        sec_ledger.create_run(self.spec, run_id=sec_run, base_sha=self.base)
        sec_ledger.register_attempt(
            sec_run, "task-sec", "att-sec", runner="codex", role="worker",
            work_dir=str(wt_sec), branch="hf-close-sec-promo", status="completed",
        )
        sec_art = sec_ledger.run_dir(sec_run) / "sec-report.md"
        sec_art.parent.mkdir(parents=True, exist_ok=True)
        sec_art.write_text("# Secondary One-Off Promoted Report\n", encoding="utf-8")
        hflow_memory.SharedMemory(sec_ledger).publish_artifact(
            sec_run, "task-sec", "att-sec", base_sha=self.base, subject_sha=self.base,
            files=[("report", sec_art)],
        )
        sec_p = research.promote_research(
            wt_sec, topic_ref="sec-oneoff", create_topic=True, date="2027-01-13",
            from_run=sec_run, cli_research_dir="custom-sec", ledger=sec_ledger, home=sec_home,
        )
        self.assertTrue(sec_p["ok"])
        sec_dest = wt_sec / "custom-sec/2027-01-13-sec-oneoff/sec-report.md"
        # Edit promoted copy after promotion to verify even post-promotion edits are preserved!
        sec_dest.write_text("# Post-Promotion Edited Copy\n", encoding="utf-8")
        sec_cleanup = cli._build_run_cleanup_fn(
            sec_ledger.list_attempts(sec_run),
            repo_path=str(self.repo), main_work_dir=None,
            ledger=sec_ledger, run=sec_ledger.get_run(sec_run),
            research_policy=ResearchPolicy(),
        )
        sec_res = sec_cleanup()
        self.assertTrue(sec_res["ok"], sec_res)
        self.assertIn(str(wt_sec.resolve()), sec_res["preserved_worktrees"])
        self.assertTrue(wt_sec.is_dir())
        self.assertEqual(sec_dest.read_text(encoding="utf-8"), "# Post-Promotion Edited Copy\n")

        # (b) Primary worktree via qa_closeout.run_closeout(..., apply=True):
        wt_pri = self._branch_worktree("hf-close-pri-promo")
        self.write(wt_pri / ".gitignore", "custom-pri/\n")
        self.write(wt_pri / "app_pri.txt", "change\n")
        self.git("add", ".gitignore", "app_pri.txt", cwd=wt_pri)
        self.git("commit", "-qm", "Add primary worktree change and gitignore", cwd=wt_pri)
        pri_home = self.root / "close-pri-promo-home"
        pri_ledger = Ledger(db_path=pri_home / "ledger.db", runs_root=pri_home / "runs")
        pri_run = "run-close-pri-promo"
        pri_ledger.create_run(self.spec, run_id=pri_run, base_sha=self.base)
        pri_ledger.register_attempt(
            pri_run, "task-pri", "att-pri", runner="codex", role="worker",
            work_dir=str(wt_pri), branch="hf-close-pri-promo", status="completed",
        )
        pri_art = pri_ledger.run_dir(pri_run) / "pri-report.md"
        pri_art.parent.mkdir(parents=True, exist_ok=True)
        pri_art.write_text("# Primary One-Off Promoted Report\n", encoding="utf-8")
        hflow_memory.SharedMemory(pri_ledger).publish_artifact(
            pri_run, "task-pri", "att-pri", base_sha=self.base, subject_sha=self.base,
            files=[("report", pri_art)],
        )
        pri_p = research.promote_research(
            wt_pri, topic_ref="pri-oneoff", create_topic=True, date="2027-01-13",
            from_run=pri_run, cli_research_dir="custom-pri", ledger=pri_ledger, home=pri_home,
        )
        self.assertTrue(pri_p["ok"])
        pri_dest = wt_pri / "custom-pri/2027-01-13-pri-oneoff/pri-report.md"
        pri_spec = ExecutionSpec(
            "task-pri", self.spec.project, str(self.repo), "Primary closeout promo shield", "Test",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            target_branch="main",
        )
        pri_close = run_closeout(
            pri_spec, repo_path=str(self.repo), work_dir=str(wt_pri),
            work_branch="hf-close-pri-promo", target_branch="main",
            apply=True, ledger=pri_ledger, run_id=pri_run,
        )
        self.assertTrue(pri_close.ok, pri_close.summary)
        self.assertFalse(pri_close.cleaned_worktrees)
        self.assertTrue(wt_pri.is_dir())
        self.assertTrue(pri_dest.is_file())

        # P1 #6 (qa_closeout trailing-space primary worktree attempt lookup):
        if os.sep == "/":
            wt_qa_sp = self.root / "wt-qa-space "
            self.git("worktree", "add", "-b", "hf-qa-space", str(wt_qa_sp), "HEAD")
            self.write(wt_qa_sp / ".gitignore", "docs/research/2027-01-13-qasp/\n")
            self.write(wt_qa_sp / "qa_code.txt", "ok\n")
            self.git("add", ".gitignore", "qa_code.txt", cwd=wt_qa_sp)
            self.git("commit", "-qm", "Code commit on spaced worktree", cwd=wt_qa_sp)
            # Git-ignored research file inside spaced primary worktree triggers qa_closeout salvage!
            self.write(wt_qa_sp / "docs/research/2027-01-13-qasp/ignored-note.md", "# Ignored QA Spaced\n")
            qasp_home = self.root / "qa-space-home"
            qasp_ledger = Ledger(db_path=qasp_home / "ledger.db", runs_root=qasp_home / "runs")
            qasp_run = "run-qa-space"
            qasp_ledger.create_run(self.spec, run_id=qasp_run, base_sha=self.base)
            qasp_ledger.register_attempt(
                qasp_run, "task-qasp", "att-qasp-exact", runner="codex", role="worker",
                work_dir=str(wt_qa_sp), branch="hf-qa-space", status="completed",
            )
            qasp_spec = ExecutionSpec(
                "task-qasp", self.spec.project, str(self.repo), "QA spaced lookup", "Test",
                closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
                target_branch="main",
            )
            qasp_res = run_closeout(
                qasp_spec, repo_path=str(self.repo), work_dir=str(wt_qa_sp),
                work_branch="hf-qa-space", target_branch="main",
                apply=True, ledger=qasp_ledger, run_id=qasp_run,
            )
            self.assertTrue(qasp_res.ok, qasp_res.summary)
            qasp_manifests = qasp_ledger.list_manifests(qasp_run)
            self.assertTrue(
                any(m.attempt_id == "att-qasp-exact" for m in qasp_manifests),
                [(m.manifest_id, m.attempt_id) for m in qasp_manifests],
            )

        # P0 #3: research init --doc SUMMARY.md/notes.md fails closed BEFORE dry_run and apply!
        for dry_flag in (True, False):
            with self.assertRaisesRegex(research.ResearchPathError, "SUMMARY.md"):
                research.init_topic(
                    self.repo, slug="sum-nest", date="2027-01-13",
                    docs=["SUMMARY.md/notes.md"], dry_run=dry_flag,
                )
        self.assertFalse((self.repo / "docs/research/2027-01-13-sum-nest").exists())

        # P0 #4: Empty research mountpoint on a distinct st_dev MUST NOT query the parent mount's
        # case sensitivity via swapped mountpoint name in parent directory!
        empty_mount_ws = self.root / "empty-mount-ws"
        empty_mount_res = empty_mount_ws / "docs" / "research"
        empty_mount_res.mkdir(parents=True)
        real_lstat_em = os.lstat
        empty_mount_res_str = str(empty_mount_res.resolve())
        probed_paths: list[str] = []

        def spy_empty_mount_lstat(p, *args, **kwargs):
            ps = str(p)
            probed_paths.append(ps)
            st = real_lstat_em(p, *args, **kwargs)
            if ps == empty_mount_res_str:
                # Mountpoint itself has child filesystem st_dev=88888, while parent has host st_dev!
                return os.stat_result((st.st_mode, st.st_ino, 88888, st.st_nlink, st.st_uid, st.st_gid, st.st_size, st.st_atime, st.st_mtime, st.st_ctime))
            return st

        with patch.object(os, "lstat", side_effect=spy_empty_mount_lstat):
            _ = research._fs_is_case_insensitive(empty_mount_res)
        self.assertFalse(
            any(p.endswith("/docs/RESEARCH") for p in probed_paths),
            probed_paths,
        )

        # P0 #5: Bracket-only glob scope ('pkg/feature-[ab].py') matches 'pkg/feature-a.py'
        # (and rejects 'pkg/feature-c.py') in delivery._path_in_allowed AND
        # DeliveryEngine._commit_worktree selective staging (matching baseline delivery),
        # while qa_closeout keeps literal bracket semantics!
        self.assertTrue(hflow_delivery._path_in_allowed("pkg/feature-a.py", ["pkg/feature-[ab].py"]))
        self.assertFalse(hflow_delivery._path_in_allowed("pkg/feature-c.py", ["pkg/feature-[ab].py"]))
        self.assertTrue(hflow_qa._allowed_research_path("web/[id].tsx", ["web/[id].tsx"]))
        self.assertFalse(hflow_qa._allowed_research_path("web/i.tsx", ["web/[id].tsx"]))
        self.assertFalse(hflow_qa._allowed_research_path("web/d.tsx", ["web/[id].tsx"]))

        wt_bg = self._branch_worktree("hf-bracket-glob-deliv")
        base_bg = self.git("rev-parse", "HEAD", cwd=wt_bg).strip()
        self.write(wt_bg / "pkg/feature-a.py", "def a(): return 1\n")
        self.write(wt_bg / "unrelated.txt", "do not commit\n")
        bg_home = self.root / "bracket-glob-home"
        bg_ledger = Ledger(db_path=bg_home / "ledger.db", runs_root=bg_home / "runs")
        bg_eng = hflow_delivery.DeliveryEngine(ledger=bg_ledger)
        bg_spec = ExecutionSpec(
            "task-bg", self.spec.project, str(self.repo), "Bracket glob delivery", "Test",
            paths=["pkg/feature-[ab].py"],
            target_branch="main",
        )
        bg_res = hflow_delivery.DeliveryResult(
            delivery_id="dlv-bg", run_id="run-bg", repo_path=str(self.repo),
        )
        bg_ok, bg_err = bg_eng._commit_worktree(bg_spec, str(wt_bg), bg_res, selective=True)
        self.assertTrue(bg_ok, bg_err)
        new_sha = self.git("rev-parse", "HEAD", cwd=wt_bg).strip()
        self.assertNotEqual(new_sha, base_bg)
        committed_files = self.git("diff", "--name-only", base_bg, new_sha, cwd=wt_bg).splitlines()
        self.assertEqual(committed_files, ["pkg/feature-a.py"])
        self.assertIn("unrelated.txt", self.git("status", "--porcelain", cwd=wt_bg))

        # P2 #7: Both READMEs explicitly name DG-05 as the resolved baseline finding!
        repo_root = Path(__file__).resolve().parent.parent
        self.assertIn("`DG-05`", (repo_root / "README.md").read_text(encoding="utf-8"))
        self.assertIn("`DG-05`", (repo_root / "README.zh-CN.md").read_text(encoding="utf-8"))

    def test_vrd_f3436_all_five_p0_defects(self):
        import contextlib
        import hashlib
        import sqlite3
        import threading
        from hflow import delivery as hflow_delivery, executor as hflow_exec, formations as hflow_form
        from hflow import memory as hflow_memory, prune as hflow_prune, qa_closeout as hflow_qa
        from hflow import worktree_gc as hflow_wt_gc
        from hflow.contracts import CloseoutPolicy, ExecutionSpec

        # P0 #1: Literal bracket path 'web/[id].tsx' MUST NOT authorize sibling 'web/i.tsx' or
        # 'web/d.tsx' in qa_closeout (unconditionally) or in delivery when 'web/[id].tsx' exists!
        self.assertTrue(hflow_qa._allowed_research_path("web/[id].tsx", ["web/[id].tsx"]))
        self.assertFalse(hflow_qa._allowed_research_path("web/i.tsx", ["web/[id].tsx"]))
        self.assertFalse(hflow_qa._allowed_research_path("web/d.tsx", ["web/[id].tsx"]))

        wt_lit = self._branch_worktree("hf-lit-bracket-deliv")
        self.write(wt_lit / "web/[id].tsx", "export default function Page() { return 1; }\n")
        self.git("add", "web/[id].tsx", cwd=wt_lit)
        self.git("commit", "-qm", "Add literal Next.js bracket route", cwd=wt_lit)
        base_lit = self.git("rev-parse", "HEAD", cwd=wt_lit).strip()
        self.write(wt_lit / "web/[id].tsx", "export default function Page() { return 2; }\n")
        self.write(wt_lit / "web/i.tsx", "export const leak = 'i';\n")
        self.write(wt_lit / "web/d.tsx", "export const leak = 'd';\n")
        self.assertTrue(
            hflow_delivery._path_in_allowed("web/[id].tsx", ["web/[id].tsx"], work_dir=wt_lit)
        )
        self.assertFalse(
            hflow_delivery._path_in_allowed("web/i.tsx", ["web/[id].tsx"], work_dir=wt_lit)
        )
        self.assertFalse(
            hflow_delivery._path_in_allowed("web/d.tsx", ["web/[id].tsx"], work_dir=wt_lit)
        )
        lit_home = self.root / "lit-bracket-home"
        lit_ledger = Ledger(db_path=lit_home / "ledger.db", runs_root=lit_home / "runs")
        lit_eng = hflow_delivery.DeliveryEngine(ledger=lit_ledger)
        lit_spec = ExecutionSpec(
            "task-lit", self.spec.project, str(self.repo), "Literal bracket delivery", "Test",
            paths=["web/[id].tsx"], target_branch="main",
        )
        lit_res = hflow_delivery.DeliveryResult(
            delivery_id="dlv-lit", run_id="run-lit", repo_path=str(self.repo),
        )
        lit_ok, lit_err = lit_eng._commit_worktree(lit_spec, str(wt_lit), lit_res, selective=True)
        self.assertTrue(lit_ok, lit_err)
        lit_sha = self.git("rev-parse", "HEAD", cwd=wt_lit).strip()
        self.assertEqual(
            self.git("diff", "--name-only", base_lit, lit_sha, cwd=wt_lit).splitlines(),
            ["web/[id].tsx"],
        )
        lit_porc = self.git("status", "--porcelain", cwd=wt_lit)
        self.assertIn("web/i.tsx", lit_porc)
        self.assertIn("web/d.tsx", lit_porc)

        # P0 #2: Valid JSON with malformed/truncated payloads or mismatched envelope type/run_id
        # MUST fail closed identically across BOTH live Ledger and read-only _LedgerView!
        bad_cases = [
            ("truncated", json.dumps({"run_id": "run-bad", "type": "research.promoted", "payload": {"truncated": True}})),
            ("non_dict_payload", json.dumps({"run_id": "run-bad", "type": "research.promoted", "payload": "corrupt"})),
            ("empty_payload", json.dumps({"run_id": "run-bad", "type": "research.promoted", "payload": {}})),
            ("mismatched_type", json.dumps({"run_id": "run-bad", "type": "other.event", "payload": {"repo_root": str(self.repo), "promoted_files": ["a.md"], "sha256s": ["0" * 64]}})),
            ("mismatched_run_id", json.dumps({"run_id": "run-other", "type": "research.promoted", "payload": {"repo_root": str(self.repo), "promoted_files": ["a.md"], "sha256s": ["0" * 64]}})),
        ]
        for label, bad_env in bad_cases:
            bhome = self.root / f"strict-promo-{label}"
            bledger = Ledger(db_path=bhome / "ledger.db", runs_root=bhome / "runs")
            bledger.create_run(self.spec, run_id="run-bad", base_sha=self.base)
            with contextlib.closing(sqlite3.connect(str(bhome / "ledger.db"))) as con:
                con.execute(
                    "INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    ("run-bad", 99, f"evt-bad-{label}", "research.promoted", "", "", "", bad_env),
                )
                con.commit()
            with self.assertRaisesRegex(OSError, "corrupt research.promoted", msg=f"live {label}"):
                hflow_prune._collect_protected_research_destinations(bledger, {}, raise_on_error=True)
            ro_v, ro_e, ro_blk = hflow_prune._read_only_ledger(bhome / "ledger.db")
            self.assertFalse(ro_blk, ro_e)
            self.assertGreaterEqual(getattr(ro_v, "_corrupt_promotions", 0), 1, f"ro {label}")
            with self.assertRaisesRegex(OSError, "corrupt research.promoted", msg=f"ro {label}"):
                hflow_prune._collect_protected_research_destinations(ro_v, {}, raise_on_error=True)

        # P0 #3(a): Standalone closeout (ledger=None) checks default/env ledger DB and preserves
        # primary worktree holding a Git-ignored ledger-recorded promoted destination!
        wt_sa = self._branch_worktree("hf-standalone-close-promo")
        self.write(wt_sa / ".gitignore", "custom-sa/\n")
        self.write(wt_sa / "app_sa.txt", "standalone change\n")
        self.git("add", ".gitignore", "app_sa.txt", cwd=wt_sa)
        self.git("commit", "-qm", "Standalone closeout fixture", cwd=wt_sa)
        sa_home = self.root / "standalone-close-home"
        sa_ledger = Ledger(db_path=sa_home / "ledger.db", runs_root=sa_home / "runs")
        sa_run = "run-standalone-promo"
        sa_ledger.create_run(self.spec, run_id=sa_run, base_sha=self.base)
        sa_dest = wt_sa / "custom-sa" / "kept.md"
        sa_dest.parent.mkdir(parents=True, exist_ok=True)
        sa_bytes = b"# Standalone Closeout Protected\n"
        sa_dest.write_bytes(sa_bytes)
        sa_ledger.append_event(
            sa_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(wt_sa),
                "promoted_files": ["custom-sa/kept.md"],
                "sha256s": [hashlib.sha256(sa_bytes).hexdigest()],
            },
        )
        sa_dest.write_text("# Standalone Edited After Promotion\n", encoding="utf-8")
        sa_spec = ExecutionSpec(
            "task-sa", self.spec.project, str(self.repo), "Standalone closeout shield", "Test",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=True),
            target_branch="main",
        )
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(sa_home / "ledger.db")}):
            sa_res = run_closeout(
                sa_spec, repo_path=str(self.repo), work_dir=str(wt_sa),
                work_branch="hf-standalone-close-promo", target_branch="main",
                apply=True, ledger=None,
            )
        self.assertTrue(sa_res.ok, sa_res.summary)
        self.assertFalse(sa_res.cleaned_worktrees)
        self.assertTrue(wt_sa.is_dir())
        self.assertEqual(sa_dest.read_text(encoding="utf-8"), "# Standalone Edited After Promotion\n")

        # P0 #3(b): Formation auto-closeout / HerdrFleetWorkerExecutor.cleanup() and
        # _fast_abort_prune_worktrees() preserve secondary worktrees with promoted Git-ignored files!
        wt_ex = self._branch_worktree("hf-exec-cleanup-promo")
        self.write(wt_ex / ".gitignore", "custom-ex/\n")
        self.git("add", ".gitignore", cwd=wt_ex)
        self.git("commit", "-qm", "Executor cleanup fixture", cwd=wt_ex)
        self.git("merge", "--ff-only", "hf-exec-cleanup-promo", cwd=self.repo)
        ex_base = self.git("rev-parse", "HEAD", cwd=wt_ex).strip()
        ex_home = self.root / "exec-cleanup-home"
        ex_ledger = Ledger(db_path=ex_home / "ledger.db", runs_root=ex_home / "runs")
        ex_run = "run-exec-promo"
        ex_ledger.create_run(self.spec, run_id=ex_run, base_sha=ex_base)
        ex_dest = wt_ex / "custom-ex" / "kept.md"
        ex_dest.parent.mkdir(parents=True, exist_ok=True)
        ex_bytes = b"# Executor Protected\n"
        ex_dest.write_bytes(ex_bytes)
        ex_ledger.append_event(
            ex_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(wt_ex),
                "promoted_files": ["custom-ex/kept.md"],
                "sha256s": [hashlib.sha256(ex_bytes).hexdigest()],
            },
        )
        ex_dest.write_text("# Executor Edited After Promotion\n", encoding="utf-8")
        ex_spec = ExecutionSpec(
            "task-ex", self.spec.project, str(self.repo), "Executor cleanup shield", "Test",
            run_id=ex_run, target_branch="main",
        )
        ex_inst = hflow_exec.HerdrFleetWorkerExecutor(
            ex_spec, ledger=ex_ledger, memory=hflow_memory.SharedMemory(ex_ledger),
        )
        ex_inst._worktrees[str(wt_ex)] = str(self.repo)
        ex_inst._worktree_meta[str(wt_ex)] = (str(self.repo), "hf-exec-cleanup-promo", ex_base)
        ex_fast_errs = ex_inst._fast_abort_prune_worktrees()
        self.assertEqual(ex_fast_errs, [])
        self.assertTrue(wt_ex.is_dir())
        ex_clean = ex_inst.cleanup()
        self.assertTrue(ex_clean["ok"], ex_clean)
        self.assertIn(str(wt_ex.resolve()), ex_clean["preserved_worktrees"])
        self.assertTrue(wt_ex.is_dir())
        self.assertEqual(ex_dest.read_text(encoding="utf-8"), "# Executor Edited After Promotion\n")

        # P0 #4: Live coordinator abort handler (_cleanup_aborted_scratch) preserves worktrees
        # holding ledger-recorded promoted Git-ignored research destinations!
        wt_ab = self._branch_worktree("hf-coord-abort-promo")
        self.write(wt_ab / ".gitignore", "custom-ab/\n")
        self.git("add", ".gitignore", cwd=wt_ab)
        self.git("commit", "-qm", "Coordinator abort fixture", cwd=wt_ab)
        self.git("merge", "--ff-only", "hf-coord-abort-promo", cwd=self.repo)
        ab_base = self.git("rev-parse", "HEAD", cwd=wt_ab).strip()
        ab_home = self.root / "coord-abort-home"
        ab_ledger = Ledger(db_path=ab_home / "ledger.db", runs_root=ab_home / "runs")
        ab_run = "run-coord-abort-promo"
        ab_spec = ExecutionSpec(
            "task-ab", self.spec.project, str(self.repo), "Abort GC shield", "Test",
            run_id=ab_run, target_branch="main",
        )
        ab_ledger.create_run(ab_spec, run_id=ab_run, base_sha=ab_base)
        ab_ledger.register_attempt(
            ab_run, "task-ab", "att-ab", runner="codex", role="worker",
            work_dir=str(wt_ab), branch="hf-coord-abort-promo", status="running",
        )
        ab_dest = wt_ab / "custom-ab" / "kept.md"
        ab_dest.parent.mkdir(parents=True, exist_ok=True)
        ab_bytes = b"# Coordinator Abort Protected\n"
        ab_dest.write_bytes(ab_bytes)
        ab_ledger.append_event(
            ab_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(wt_ab),
                "promoted_files": ["custom-ab/kept.md"],
                "sha256s": [hashlib.sha256(ab_bytes).hexdigest()],
            },
        )
        orch = object.__new__(hflow_form.FormationOrchestrator)
        orch.repo = str(self.repo)
        orch.ledger = ab_ledger
        orch.run_id = ab_run
        orch.spec = ab_spec
        orch.base_sha = ab_base
        ab_done = threading.Event()
        ab_observed: dict[str, Any] = {}
        real_apply_ab = hflow_wt_gc.apply_run_git_gc

        def spy_apply_ab(plans_arg, **kwargs):
            ab_observed["plans"] = list(plans_arg)
            ab_observed["has_guard"] = kwargs.get("remove_guard") is not None
            try:
                return real_apply_ab(plans_arg, **kwargs)
            finally:
                ab_done.set()

        with patch.object(hflow_wt_gc, "apply_run_git_gc", side_effect=spy_apply_ab):
            orch._cleanup_aborted_scratch()
            self.assertTrue(ab_done.wait(timeout=10.0), "abort GC thread did not complete")
        self.assertTrue(ab_observed.get("has_guard"))
        self.assertTrue(
            any(p.worktree_path == str(wt_ab.resolve()) and p.action == "keep" for p in ab_observed.get("plans", [])),
            [p.to_dict() for p in ab_observed.get("plans", [])],
        )
        self.assertTrue(wt_ab.is_dir())
        self.assertEqual(ab_dest.read_bytes(), ab_bytes)

        # P0 #5: Empty child mountpoint on Linux fails closed as case-insensitive (rejecting
        # 'Notes' vs 'notes/details.md' on BOTH dry_run and apply without partial topic), AND
        # mid-stub failure during apply rolls back the newly created topic cleanly!
        linux_repo = self.root / "linux-empty-mount-repo"
        linux_res = linux_repo / "docs" / "research"
        linux_res.mkdir(parents=True)
        real_lstat_lnx = os.lstat
        linux_res_str = str(linux_res.resolve())
        lnx_probed: list[str] = []

        def spy_linux_mount_lstat(p, *args, **kwargs):
            ps = str(p)
            lnx_probed.append(ps)
            st = real_lstat_lnx(p, *args, **kwargs)
            if ps == linux_res_str:
                return os.stat_result((st.st_mode, st.st_ino, 77777, st.st_nlink, st.st_uid, st.st_gid, st.st_size, st.st_atime, st.st_mtime, st.st_ctime))
            return st

        with (
            patch.object(sys, "platform", "linux"),
            patch.object(os, "lstat", side_effect=spy_linux_mount_lstat),
        ):
            self.assertTrue(research._fs_is_case_insensitive(linux_res))
            for dry_flag in (True, False):
                with self.assertRaisesRegex(research.ResearchPathError, "Conflicting file and directory stub paths"):
                    research.init_topic(
                        linux_repo, slug="lnx-ci-mount", date="2027-01-14",
                        docs=["Notes", "notes/details.md"], dry_run=dry_flag,
                    )
        self.assertFalse(any(p.endswith("/docs/RESEARCH") for p in lnx_probed), lnx_probed)
        self.assertFalse((linux_res / "2027-01-14-lnx-ci-mount").exists())

        # Atomic rollback on unexpected mid-stub error during non-reuse apply:
        real_atomic_write = research.atomic_write_contained
        write_calls = {"n": 0}

        def fail_second_stub(ws, parts, content, **kwargs):
            write_calls["n"] += 1
            if write_calls["n"] == 3:
                raise OSError("simulated mid-stub write failure")
            return real_atomic_write(ws, parts, content, **kwargs)

        with patch.object(research, "atomic_write_contained", side_effect=fail_second_stub):
            with self.assertRaisesRegex(OSError, "simulated mid-stub write failure"):
                research.init_topic(
                    self.repo, slug="atomic-rollback", date="2027-01-14",
                    docs=["first.md", "second.md"], dry_run=False,
                )
        self.assertFalse((self.repo / "docs/research/2027-01-14-atomic-rollback").exists())

        # P2 #6: Both READMEs document SUMMARY.md/* rejection and closeout/abort promoted retention!
        repo_root = Path(__file__).resolve().parent.parent
        en_readme = (repo_root / "README.md").read_text(encoding="utf-8")
        zh_readme = (repo_root / "README.zh-CN.md").read_text(encoding="utf-8")
        self.assertIn("SUMMARY.md/*", en_readme)
        self.assertIn("SUMMARY.md/*", zh_readme)
        self.assertIn("live-coordinator abort", en_readme)
        self.assertIn("活跃协调器中止清理", zh_readme)

    def test_vrd_c5a9_four_targeted_fixes(self):
        import contextlib
        import hashlib
        import sqlite3
        import threading
        from hflow import delivery as hflow_delivery, executor as hflow_exec
        from hflow import ledger as hflow_ledger, memory as hflow_memory
        from hflow import prune as hflow_prune, qa_closeout as hflow_qa
        from hflow.contracts import CloseoutPolicy, ExecutionSpec

        # 1) P0 #2: delivery bracket-only globs ('pkg/feature-[ab].py') succeed through
        # run_closeout(allow_bracket_globs=True) (used by local_merge & push_branch) while
        # rejecting out-of-scope 'pkg/feature-c.py' and keeping standalone qa_closeout literal!
        wt_lm = self._branch_worktree("hf-bracket-local-merge")
        self.write(wt_lm / "pkg/feature-a.py", "def a(): return 1\n")
        lm_spec = ExecutionSpec(
            "task-lm", self.spec.project, str(self.repo), "Bracket glob closeout", "Test",
            paths=["pkg/feature-[ab].py"],
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            target_branch="main",
        )
        lm_res = run_closeout(
            lm_spec, repo_path=str(self.repo), work_dir=str(wt_lm),
            work_branch="hf-bracket-local-merge", target_branch="main",
            apply=True, allowed_paths=lm_spec.paths, allow_bracket_globs=True,
        )
        self.assertTrue(lm_res.ok, lm_res.summary)
        self.assertTrue((self.repo / "pkg/feature-a.py").is_file())
        self.assertFalse(
            hflow_qa._allowed_research_path("pkg/feature-c.py", ["pkg/feature-[ab].py"], allow_bracket_globs=True)
        )
        self.assertFalse(
            hflow_qa._allowed_research_path("web/i.tsx", ["web/[id].tsx"], allow_bracket_globs=False)
        )
        # Delivery local_merge and push_branch explicitly pass allow_bracket_globs=True
        deliv_src = (Path(__file__).resolve().parent.parent / "src/hflow/delivery.py").read_text(encoding="utf-8")
        self.assertGreaterEqual(deliv_src.count('"allow_bracket_globs": True'), 2)

        # 2) P0 #3: Strict promotion validation rejects slash-only, traversal, NUL destinations,
        # and empty SQLite row run_id with non-empty envelope run_id across live & snapshot readers!
        bad_dest_cases = [
            ("slash_only", "run-badp", json.dumps({"run_id": "run-badp", "type": "research.promoted", "payload": {"repo_root": str(self.repo), "promoted_files": ["///"], "sha256s": ["0" * 64]}})),
            ("dotdot", "run-badp", json.dumps({"run_id": "run-badp", "type": "research.promoted", "payload": {"repo_root": str(self.repo), "promoted_files": ["../escape.md"], "sha256s": ["0" * 64]}})),
            ("dot_seg", "run-badp", json.dumps({"run_id": "run-badp", "type": "research.promoted", "payload": {"repo_root": str(self.repo), "promoted_files": ["a/./b.md"], "sha256s": ["0" * 64]}})),
            ("nul_byte", "run-badp", json.dumps({"run_id": "run-badp", "type": "research.promoted", "payload": {"repo_root": str(self.repo), "promoted_files": ["a\x00b.md"], "sha256s": ["0" * 64]}})),
            ("empty_row_run_id", "", json.dumps({"run_id": "run-other", "type": "research.promoted", "payload": {"repo_root": str(self.repo), "promoted_files": ["docs/a.md"], "sha256s": ["0" * 64]}})),
        ]
        for label, row_rid, bad_env in bad_dest_cases:
            bhome = self.root / f"strict-dest-{label}"
            bledger = Ledger(db_path=bhome / "ledger.db", runs_root=bhome / "runs")
            bledger.create_run(self.spec, run_id="run-badp", base_sha=self.base)
            with contextlib.closing(sqlite3.connect(str(bhome / "ledger.db"))) as con:
                con.execute("PRAGMA foreign_keys = OFF")
                con.execute(
                    "INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (row_rid, 77, f"evt-badp-{label}", "research.promoted", "", "", "", bad_env),
                )
                con.commit()
            with self.assertRaisesRegex(OSError, "corrupt research.promoted", msg=f"live {label}"):
                hflow_prune._collect_protected_research_destinations(bledger, {}, raise_on_error=True)
            ro_v, ro_e, ro_blk = hflow_prune._read_only_ledger(bhome / "ledger.db")
            self.assertFalse(ro_blk, ro_e)
            self.assertGreaterEqual(getattr(ro_v, "_corrupt_promotions", 0), 1, f"ro {label}")
            with self.assertRaisesRegex(OSError, "corrupt research.promoted", msg=f"ro {label}"):
                hflow_prune._collect_protected_research_destinations(ro_v, {}, raise_on_error=True)

        # 3) P0 #4: While _remove_worktree waits for LOCK_EX, path stays tracked in _worktrees
        # so concurrent _cleanup_temp_dirs() cannot delete its parent temp directory!
        temp_parent = self.root / "hflow-concurrent-parent"
        temp_parent.mkdir()
        wt_conc = temp_parent / "wt-conc"
        self.git("worktree", "add", "-b", "hf-conc-lock", str(wt_conc), "HEAD")
        conc_home = self.root / "conc-lock-home"
        conc_ledger = Ledger(db_path=conc_home / "ledger.db", runs_root=conc_home / "runs")
        conc_run = "run-conc-lock"
        conc_ledger.create_run(self.spec, run_id=conc_run, base_sha=self.base)
        conc_dest = wt_conc / "custom-conc" / "keep.md"
        conc_dest.parent.mkdir(parents=True, exist_ok=True)
        conc_bytes = b"# Keep Under Concurrent Cleanup\n"
        conc_dest.write_bytes(conc_bytes)
        conc_ledger.append_event(
            conc_run, "research.promoted", "coordinator",
            payload={
                "repo_root": str(wt_conc),
                "promoted_files": ["custom-conc/keep.md"],
                "sha256s": [hashlib.sha256(conc_bytes).hexdigest()],
            },
        )
        conc_spec = ExecutionSpec(
            "task-conc", self.spec.project, str(self.repo), "Concurrent lock test", "Test",
            run_id=conc_run, target_branch="main",
        )
        conc_exec = hflow_exec.HerdrFleetWorkerExecutor(
            conc_spec, ledger=conc_ledger, memory=hflow_memory.SharedMemory(conc_ledger),
        )
        conc_exec._worktrees[str(wt_conc)] = str(self.repo)
        conc_exec.temp_dirs.append(temp_parent)

        entered_lock = threading.Event()
        release_lock = threading.Event()
        real_guard_cm = hflow_prune.guarded_worktree_remove_lock

        @contextlib.contextmanager
        def delayed_guard(*args, **kwargs):
            entered_lock.set()
            release_lock.wait(timeout=10.0)
            with real_guard_cm(*args, **kwargs) as res:
                yield res

        rem_exc: list[BaseException] = []

        def run_remove():
            try:
                conc_exec._remove_worktree(str(wt_conc), str(self.repo))
            except BaseException as exc:
                rem_exc.append(exc)

        with patch.object(hflow_prune, "guarded_worktree_remove_lock", side_effect=delayed_guard):
            t_rem = threading.Thread(target=run_remove)
            t_rem.start()
            self.assertTrue(entered_lock.wait(timeout=5.0))
            # While _remove_worktree is blocked waiting for LOCK_EX, _cleanup_temp_dirs MUST skip temp_parent!
            self.assertEqual(conc_exec._cleanup_temp_dirs(), [])
            self.assertTrue(temp_parent.is_dir())
            self.assertTrue(conc_dest.is_file())
            release_lock.set()
            t_rem.join(timeout=10.0)
        self.assertEqual(len(rem_exc), 1)
        self.assertIsInstance(rem_exc[0], hflow_exec._PromotedWorktreeProtectedError)
        self.assertIn(str(wt_conc), conc_exec._worktrees)
        self.assertTrue(conc_dest.is_file())

        # 4) P0 #5: init_topic(reuse=False) surgical rollback removes ONLY files written by init
        # and leaves concurrent user files untouched via non-recursive os.rmdir!
        real_aw = research.atomic_write_contained
        rb_calls = {"n": 0}
        concurrent_user_file = self.repo / "docs/research/2027-01-15-surgical-rb/user-concurrent.md"

        def inject_user_file_then_fail(ws, parts, content, **kwargs):
            rb_calls["n"] += 1
            if rb_calls["n"] == 3:
                concurrent_user_file.write_text("# Concurrent User Data\n", encoding="utf-8")
                raise OSError("simulated stub failure with concurrent user file")
            return real_aw(ws, parts, content, **kwargs)

        with patch.object(research, "atomic_write_contained", side_effect=inject_user_file_then_fail):
            with self.assertRaisesRegex(OSError, "simulated stub failure"):
                research.init_topic(
                    self.repo, slug="surgical-rb", date="2027-01-15",
                    docs=["sub/first.md", "sub/second.md"], dry_run=False,
                )
        topic_rb = self.repo / "docs/research/2027-01-15-surgical-rb"
        self.assertTrue(topic_rb.is_dir())
        self.assertFalse((topic_rb / "SUMMARY.md").exists())
        self.assertFalse((topic_rb / "sub/first.md").exists())
        self.assertFalse((topic_rb / "sub").exists())
        self.assertEqual(concurrent_user_file.read_text(encoding="utf-8"), "# Concurrent User Data\n")
