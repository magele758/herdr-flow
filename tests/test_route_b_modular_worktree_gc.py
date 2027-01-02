"""Route B contracts for research modularization and guarded worktree removal."""

from __future__ import annotations

import ast
from contextlib import contextmanager, nullcontext
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, Mock, call, patch

from hflow import contracts, prune, research, research_index, research_io, research_lifecycle, research_ops, worktree_gc


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src" / "hflow"
RESEARCH_DEPENDENCIES = {
    "research_io": set(),
    "research_index": {"research_io"},
    "research_ops": {"research_io", "research_index"},
    "research_lifecycle": {"research_io", "research_index"},
    "research": {"research_io", "research_index", "research_ops", "research_lifecycle"},
}


def parse_source(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def scope_nodes(scope):
    """Yield nodes in a lexical scope without descending into new scopes."""
    for node in ast.iter_child_nodes(scope):
        yield node
        if not isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            yield from scope_nodes(node)


class ResearchModuleContractTests(unittest.TestCase):
    def test_each_module_imports_in_isolation_without_an_eager_facade_import(self):
        script = """
import importlib
import sys

sys.path.insert(0, sys.argv[1])
name = sys.argv[2]
importlib.import_module(f'hflow.{name}')
if name != 'research' and 'hflow.research' in sys.modules:
    raise RuntimeError(f'{name} imported the facade')
"""
        for name in RESEARCH_DEPENDENCIES:
            with self.subTest(module=name):
                result = subprocess.run(
                    [sys.executable, "-I", "-B", "-c", script, str(ROOT / "src"), name],
                    cwd=ROOT, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_direct_imports_form_the_expected_acyclic_graph(self):
        for name, expected in RESEARCH_DEPENDENCIES.items():
            with self.subTest(module=name):
                imports = set()
                for node in ast.walk(parse_source(SOURCE / f"{name}.py")):
                    if isinstance(node, ast.Import):
                        imports.update(alias.name.removeprefix("hflow.") for alias in node.names)
                    elif isinstance(node, ast.ImportFrom):
                        if node.module in (None, "hflow"):
                            imports.update(alias.name for alias in node.names)
                        else:
                            imports.add(node.module.removeprefix("hflow."))
                self.assertEqual(imports & RESEARCH_DEPENDENCIES.keys(), expected)

    def test_facade_is_thin_and_preserves_public_exports(self):
        facade_source = (SOURCE / "research.py").read_text(encoding="utf-8")
        self.assertLess(len(facade_source.splitlines()), 400)
        errors = {
            "ResearchError", "ResearchConfigError", "ResearchConflictError", "ResearchNotFoundError",
            "ResearchPathError", "ResearchPrivacyError", "ResearchStagingCleanupError",
        }
        errors.update(
            name for name, value in vars(research_io).items()
            if name.startswith("Research") and name.endswith("Error") and isinstance(value, type)
        )
        exports = {
            contracts: {"DEFAULT_RESEARCH_DIR", "FORBIDDEN_RESEARCH_ROOTS", "RESEARCH_PRIVACY_MODES"},
            research_io: errors | {
                "RESEARCH_CONFIG_REL", "INDEX_FILENAME", "SUMMARY_FILENAME", "INDEX_START_MARKER", "INDEX_END_MARKER",
                "WORKER_RESEARCH_PERSISTENCE_HEADER", "RESEARCH_CONTEXT_HEADER", "VALID_TOPIC_STATUSES",
                "RESEARCH_ARTIFACT_KINDS", "MAX_RESEARCH_FILE_BYTES", "MAX_PROMOTE_FILES", "MAX_PROMOTE_TOTAL_BYTES",
                "ResearchRootResolution", "TopicRecord", "resolve_research_root", "validate_relative_research_dir",
                "verify_contained_dir_nofollow", "mkdir_contained_nofollow", "open_regular_contained_nofollow",
                "read_regular_contained", "atomic_write_contained",
            },
            research_index: {
                "list_topics", "show_topic", "sync_index", "parse_frontmatter", "render_frontmatter", "normalize_slug",
                "is_root_index_rel", "root_index_has_custom_content", "is_skippable_generated_root_index",
            },
            research_ops: {"init_topic", "promote_research"},
            research_lifecycle: {
                "discover_worktree_research", "audit_run_research", "salvage_worktree_research",
                "build_worker_research_persistence_directive", "format_briefing_research_context",
            },
        }
        for module, names in exports.items():
            for name in sorted(names):
                with self.subTest(export=name):
                    self.assertIn(name, research.__all__)
                    self.assertIs(getattr(research, name), getattr(module, name))
        self.assertIs(research.fcntl, research_io.fcntl)
        self.assertIs(research.json, json)

    def test_build_lists_implementations_before_the_facade(self):
        build = parse_source(ROOT / "scripts" / "build.py")
        assignments = [
            node for node in build.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "MODULES" for target in node.targets)
        ]
        self.assertEqual(len(assignments), 1)
        modules = ast.literal_eval(assignments[0].value)
        for name in RESEARCH_DEPENDENCIES:
            with self.subTest(module=name):
                self.assertEqual(modules.count(name), 1)
                for dependency in RESEARCH_DEPENDENCIES[name]:
                    self.assertLess(modules.index(dependency), modules.index(name))


class ResearchFacadePatchTests(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.repo = Path(workspace.name).resolve() / "repo"
        self.index = self.repo / "docs" / "research" / "INDEX.md"
        self.index.parent.mkdir(parents=True)
        self.original_index = b"# Handwritten index\n"
        self.index.write_bytes(self.original_index)
        self.settings = {"home": self.repo.parent / "hflow-home", "env": {"HOME": str(self.repo.parent / "user")}}

    def test_patched_size_limit_reaches_index_reads(self):
        with patch.object(research, "MAX_RESEARCH_FILE_BYTES", len(self.original_index) - 1):
            with self.assertRaisesRegex(research.ResearchPathError, "Index file exceeds size cap"):
                research_index.sync_index(self.repo, check_only=True, **self.settings)
        self.assertEqual(self.index.read_bytes(), self.original_index)

    def test_patched_rename_swap_reaches_index_write_and_preserves_existing_index(self):
        with patch.object(research, "_rename_swap_at", return_value=False) as swap:
            with self.assertRaisesRegex(research.ResearchPathError, "Atomic exchange unavailable"):
                research_index.sync_index(self.repo, **self.settings)
        swap.assert_called_once()
        self.assertEqual(swap.call_args.args[-1], self.index.name)
        self.assertEqual(self.index.read_bytes(), self.original_index)

    def test_patched_sync_index_reaches_lifecycle_audit(self):
        with patch.object(research, "sync_index", return_value={"stale": True}) as sync_index:
            result = research_lifecycle.audit_run_research(self.repo, **self.settings)
        sync_index.assert_called_once_with(
            self.repo, check_only=True, cli_research_dir="docs/research", spec_policy=None, **self.settings,
        )
        self.assertTrue(result["index_stale"])


class WorktreeRemovalRoutingTests(unittest.TestCase):
    def test_migrated_callers_use_shared_removal(self):
        callers = (
            ("executor", "HerdrFleetWorkerExecutor._remove_worktree", "worktree_gc.safe_remove_worktree"),
            ("formations", "FormationOrchestrator._run_decompose._remove_repair_worktree", "worktree_gc.safe_remove_worktree"),
            ("qa_closeout", "run_closeout.cleanup_git", "_worktree_gc.safe_remove_worktree"),
            ("cli", "_build_run_cleanup_fn.cleanup", "worktree_gc.safe_remove_worktree"),
            ("v1_driver", "close_batch", "worktree_gc.safe_remove_worktree"),
            ("retro", "_cleanup_worktree", "worktree_gc.safe_remove_worktree"),
            ("worktree_gc", "_apply_git_plan", "safe_remove_worktree"),
        )
        for module, scope_path, callee in callers:
            with self.subTest(caller=f"{module}.{scope_path}"):
                scope = parse_source(SOURCE / f"{module}.py")
                for name in scope_path.split("."):
                    definitions = [
                        node for node in scope_nodes(scope)
                        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name
                    ]
                    self.assertEqual(len(definitions), 1, name)
                    scope = definitions[0]
                calls = {ast.unparse(node.func) for node in scope_nodes(scope) if isinstance(node, ast.Call)}
                self.assertIn(callee, calls)

    def test_only_worktree_gc_can_issue_direct_removal_or_acquire_the_promoted_guard(self):
        offenders = []
        guard = "guarded_worktree_remove_lock"
        shell_executors = {"run", "Popen", "system", "check_call", "check_output", "getoutput", "getstatusoutput"}
        for path in sorted(SOURCE.rglob("*.py")):
            if path == SOURCE / "worktree_gc.py":
                continue
            for node in ast.walk(parse_source(path)):
                if isinstance(node, ast.ImportFrom) and any(alias.name == guard for alias in node.names):
                    offenders.append(f"{path.name}:{node.lineno}: imports {guard}")
                if isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Attribute):
                        callee = node.func.attr
                    elif isinstance(node.func, ast.Name):
                        callee = node.func.id
                    else:
                        continue
                    if callee == guard:
                        offenders.append(f"{path.name}:{node.lineno}: calls {guard}")
                    args = node.args
                    if callee in shell_executors:
                        command = args[0] if args else next(
                            (kw.value for kw in node.keywords if kw.arg == "args"), None,
                        )
                        if isinstance(command, ast.JoinedStr) and command.values:
                            command = command.values[0]
                        if isinstance(command, ast.Constant) and isinstance(command.value, str):
                            if re.match(r"\s*(?:\S*/)?git\b.*?\bworktree\s+remove(?:\s|$)", command.value):
                                offenders.append(f"{path.name}:{node.lineno}: shell worktree remove")
                elif isinstance(node, (ast.List, ast.Tuple)):
                    args = node.elts
                else:
                    continue
                tokens = [arg.value if isinstance(arg, ast.Constant) else None for arg in args]
                if ("worktree", "remove") in zip(tokens, tokens[1:]):
                    offenders.append(f"{path.name}:{node.lineno}: direct worktree remove arguments")

        self.assertEqual(offenders, [])


class SafeRemoveWorktreeTests(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.worktree = self.root / "hflow-route-b" / "linked checkout"
        self.worktree.parent.mkdir()
        self.branch = "hf-route-b"
        self.git_env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.git_env.update(
            GIT_CONFIG_NOSYSTEM="1",
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_AUTHOR_NAME="Route B Test",
            GIT_AUTHOR_EMAIL="route-b@example.invalid",
            GIT_COMMITTER_NAME="Route B Test",
            GIT_COMMITTER_EMAIL="route-b@example.invalid",
            LC_ALL="C",
        )
        self.git("init", "-q", "-b", "main", "--template=")
        (self.repo / "evidence.md").write_text("Route B evidence\n", encoding="utf-8")
        self.git("add", "evidence.md")
        self.git("commit", "-qm", "Initial commit")
        self.git("worktree", "add", "-qb", self.branch, str(self.worktree))
        self.evidence = self.worktree / "evidence.md"

    def run_git(self, argv: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            argv, cwd=self.repo, env=self.git_env, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=15,
        )

    def git(self, *args: str) -> str:
        result = self.run_git(["git", *args])
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_removes_linked_worktree_cleans_parent_prunes_and_deletes_branch(self):
        stale = self.root / "stale checkout"
        self.git("worktree", "add", "-q", "--detach", str(stale))
        shutil.rmtree(stale)
        self.assertIn(f"worktree {stale}\0", self.git("worktree", "list", "--porcelain", "-z"))
        run_cmd = Mock(wraps=self.run_git)
        with patch.object(worktree_gc.shutil, "rmtree", wraps=shutil.rmtree) as rmtree:
            result = worktree_gc.safe_remove_worktree(
                self.repo, self.worktree, db_paths=[], run_cmd=run_cmd,
                cleanup_empty_parent=True, prune_after=True, delete_branch=self.branch,
                rmtree_fallback=True,
            )
            rmtree.assert_not_called()

        self.assertEqual(result, worktree_gc.WorktreeRemoveResult(removed=True, returncode=0, pruned=True))
        self.assertFalse(self.worktree.exists())
        self.assertFalse(self.worktree.parent.exists())
        registrations = self.git("worktree", "list", "--porcelain", "-z").split("\0")
        self.assertEqual(
            [entry for entry in registrations if entry.startswith("worktree ")], [f"worktree {self.repo}"],
        )
        self.assertEqual(self.git("branch", "--format=%(refname:short)").splitlines(), ["main"])
        self.assertEqual(run_cmd.call_args_list, [
            call(["git", "worktree", "remove", "--force", "--", str(self.worktree)]),
            call(["git", "worktree", "prune"]),
            call(["git", "branch", "-D", "--", self.branch]),
        ])

    def test_promoted_research_overlap_blocks_git_and_rmtree(self):
        reason = "contains ledger-recorded promoted research destination"
        run_cmd = Mock()
        with patch.object(prune, "guarded_worktree_remove_lock", return_value=nullcontext((False, reason))) as guard:
            with patch.object(worktree_gc.shutil, "rmtree") as rmtree:
                result = worktree_gc.safe_remove_worktree(
                    self.repo, self.worktree, run_cmd=run_cmd, rmtree_fallback=True,
                )
            rmtree.assert_not_called()

        self.assertEqual(result, worktree_gc.WorktreeRemoveResult(removed=False, blocked=True, reason=reason))
        guard.assert_called_once_with(self.worktree, ledger=None, db_paths=None)
        run_cmd.assert_not_called()
        self.assertTrue(self.evidence.is_file())

    def test_promoted_research_guard_oserror_blocks_removal(self):
        guard_context = MagicMock()
        guard_context.__enter__.side_effect = OSError("ledger lock unavailable")
        run_cmd = Mock()
        with patch.object(prune, "guarded_worktree_remove_lock", return_value=guard_context):
            result = worktree_gc.safe_remove_worktree(
                self.repo, self.worktree, run_cmd=run_cmd, rmtree_fallback=True,
            )

        self.assertFalse(result.removed)
        self.assertTrue(result.blocked)
        self.assertEqual(result.reason, "promoted_research_check_failed")
        self.assertIn("ledger lock unavailable", result.error)
        run_cmd.assert_not_called()
        self.assertTrue(self.evidence.is_file())

    def test_repo_root_and_ancestor_are_protected_before_running_git(self):
        for target in (self.repo, self.root):
            with self.subTest(target=target):
                run_cmd = Mock()
                with patch.object(prune, "guarded_worktree_remove_lock") as guard:
                    result = worktree_gc.safe_remove_worktree(
                        self.repo, target, run_cmd=run_cmd, rmtree_fallback=True,
                    )
                self.assertFalse(result.removed)
                self.assertTrue(result.blocked)
                self.assertEqual(result.reason, "main_worktree")
                guard.assert_not_called()
                run_cmd.assert_not_called()
                self.assertTrue((self.repo / ".git").is_dir())

    def test_custom_guard_blocks_if_paths_are_unavailable_or_overlap(self):
        cases = (
            (None, "unable_to_reload_protected_paths"),
            ([str(self.evidence)], "active_path"),
        )
        for protected_paths, reason in cases:
            with self.subTest(reason=reason):
                remove_guard = Mock(return_value=nullcontext(protected_paths))
                run_cmd = Mock()
                with patch.object(prune, "guarded_worktree_remove_lock") as promoted_guard:
                    result = worktree_gc.safe_remove_worktree(
                        self.repo, self.worktree, remove_guard=remove_guard, run_cmd=run_cmd,
                        rmtree_fallback=True,
                    )
                self.assertFalse(result.removed)
                self.assertTrue(result.blocked)
                self.assertEqual(result.reason, reason)
                remove_guard.assert_called_once_with(self.worktree)
                promoted_guard.assert_not_called()
                run_cmd.assert_not_called()
                self.assertTrue(self.evidence.is_file())

    def test_custom_guard_is_held_while_git_runs_and_released_after(self):
        events = []

        @contextmanager
        def remove_guard(path):
            self.assertEqual(path, self.worktree)
            events.append("enter")
            try:
                yield [str(self.repo)]
            finally:
                events.append("exit")

        def run_cmd(argv):
            events.append("git")
            return self.run_git(argv)

        result = worktree_gc.safe_remove_worktree(
            self.repo, self.worktree, remove_guard=remove_guard, run_cmd=run_cmd,
        )
        self.assertTrue(result.removed, result.error)
        self.assertEqual(events, ["enter", "git", "exit"])
        self.assertFalse(self.worktree.exists())

    def test_skip_promoted_guard_bypasses_it_explicitly(self):
        with patch.object(prune, "guarded_worktree_remove_lock", side_effect=OSError("unavailable")) as guard:
            result = worktree_gc.safe_remove_worktree(
                self.repo, self.worktree, skip_promoted_guard=True, run_cmd=self.run_git,
            )

        guard.assert_not_called()
        self.assertEqual(result, worktree_gc.WorktreeRemoveResult(removed=True, returncode=0))
        self.assertFalse(self.worktree.exists())

    def test_check_registered_returns_already_absent_without_git_remove(self):
        unregistered = self.root / "unregistered"
        unregistered.mkdir()
        marker = unregistered / "keep.txt"
        marker.touch()
        run_cmd = Mock(wraps=self.run_git)
        result = worktree_gc.safe_remove_worktree(
            self.repo, unregistered, db_paths=[], check_registered=True, run_cmd=run_cmd,
        )

        self.assertEqual(result, worktree_gc.WorktreeRemoveResult(removed=True, already_absent=True))
        run_cmd.assert_called_once_with(["git", "worktree", "list", "--porcelain", "-z"])
        self.assertTrue(marker.is_file())

    def test_rmtree_fallback_removes_checkout_after_failed_git_remove(self):
        list_command = ["git", "worktree", "list", "--porcelain", "-z"]
        remove_command = ["git", "worktree", "remove", "--force", "--", str(self.worktree)]

        def run_git_with_failed_remove(argv):
            if argv == list_command:
                return self.run_git(argv)
            self.assertEqual(argv, remove_command)
            self.assertTrue(self.evidence.is_file())
            return subprocess.CompletedProcess(argv, 1, "", "git remove failed")

        run_cmd = Mock(side_effect=run_git_with_failed_remove)
        with patch.object(worktree_gc.shutil, "rmtree", wraps=shutil.rmtree) as rmtree:
            result = worktree_gc.safe_remove_worktree(
                self.repo, self.worktree, db_paths=[], check_registered=True, rmtree_fallback=True, run_cmd=run_cmd,
            )
            rmtree.assert_called_once_with(self.worktree, ignore_errors=True)

        self.assertEqual(run_cmd.call_args_list, [call(list_command), call(remove_command)])
        self.assertEqual(
            result, worktree_gc.WorktreeRemoveResult(removed=True, returncode=1, stderr="git remove failed"),
        )
        self.assertFalse(self.worktree.exists())

    def test_failed_git_remove_without_enabled_forced_fallback_keeps_checkout(self):
        for options in ({}, {"force": False, "rmtree_fallback": True}):
            with self.subTest(options=options):
                run_cmd = Mock(return_value=subprocess.CompletedProcess([], 1, "", "git remove failed"))
                with patch.object(worktree_gc.shutil, "rmtree") as rmtree:
                    result = worktree_gc.safe_remove_worktree(
                        self.repo, self.worktree, db_paths=[], run_cmd=run_cmd, **options,
                    )
                self.assertFalse(result.removed)
                self.assertFalse(result.blocked)
                self.assertEqual(result.reason, "git_worktree_remove_failed")
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stderr, "git remove failed")
                run_cmd.assert_called_once()
                rmtree.assert_not_called()
                self.assertTrue(self.evidence.is_file())
