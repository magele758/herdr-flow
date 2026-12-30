"""Tests for CoW workspace hydration (APFS clonefile / Linux reflink / safe fallbacks)."""

from __future__ import annotations

import ctypes
import errno
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hflow import workspace_hydration
from hflow.workspace_hydration import (
    HYDRATION_CONFIG_REL,
    HYDRATION_ENV_VAR,
    HYDRATION_MODES,
    HydrationPolicy,
    HydrationResult,
    clone_entry_cow,
    discover_hydratable_paths,
    hydrate_workspace,
    is_forbidden_hydration_path,
    preflight_hydrated_workspace,
    resolve_hydration_policy,
)


class WorkspaceHydrationTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.repo = self.root / "source"
        self.repo.mkdir()
        self.dest = self.root / "destination"

        hydration_env = patch.dict(os.environ)
        hydration_env.start()
        self.addCleanup(hydration_env.stop)
        os.environ.pop(HYDRATION_ENV_VAR, None)

    def git(self, root: Path, *args: str) -> str:
        env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        env.update(
            GIT_CONFIG_NOSYSTEM="1",
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_AUTHOR_NAME="Hydration Test",
            GIT_AUTHOR_EMAIL="test@example.com",
            GIT_COMMITTER_NAME="Hydration Test",
            GIT_COMMITTER_EMAIL="test@example.com",
        )
        result = subprocess.run(
            ["git", "-C", str(root), *args],
            check=True,
            capture_output=True,
            stdin=subprocess.DEVNULL,
            text=True,
            timeout=10,
            env=env,
        )
        return result.stdout

    def write(self, rel_path: str, content: str, root: Path | None = None) -> Path:
        path = (self.repo if root is None else root) / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def init_repo(self, ignore: str, tracked: dict[str, str] | None = None) -> None:
        self.git(self.repo, "init", "--quiet", "--template=")
        self.git(self.repo, "config", "core.excludesFile", os.devnull)
        tracked_files = {".gitignore": ignore, **(tracked or {})}
        for rel_path, contents in tracked_files.items():
            self.write(rel_path, contents)
        self.git(self.repo, "add", "-f", "--", *tracked_files)
        self.git(self.repo, "commit", "--quiet", "-m", "Hydration fixture")

    def seed_monorepo(self) -> dict[str, str]:
        self.init_repo(
            "node_modules/\ndist/\n*.tsbuildinfo\n",
            {"packages/a/package.json": "{}", "web/tsconfig.json": "{}"},
        )
        self.write("node_modules/library/value.js", "root dependency")
        self.write("packages/a/node_modules/library/value.js", "package dependency")
        self.write("packages/a/dist/index.js", "package build")
        self.write("web/dist/index.js", "web build")
        self.write("tsconfig.tsbuildinfo", "incremental state")
        (self.repo / "node_modules/library-alias").symlink_to("library", target_is_directory=True)
        return {
            "node_modules": "dep",
            "packages/a/node_modules": "dep",
            "packages/a/dist": "artifact",
            "web/dist": "artifact",
            "tsconfig.tsbuildinfo": "artifact",
        }

    def test_contract_defaults_and_forbidden_paths(self) -> None:
        self.assertEqual(set(HYDRATION_MODES), {"auto", "cow", "symlink", "copy", "off"})
        self.assertEqual(resolve_hydration_policy(self.repo), HydrationPolicy())
        result = HydrationResult(mode="auto")
        self.assertEqual(result.cow_count, 0)
        self.assertEqual(result.hydrated_paths, [])

    def test_denylist_checks_every_path_component(self) -> None:
        for rel_path in (
            "", ".", "/outside", "../outside", "pkg/../outside", r"pkg\..\outside", ".git/config",
            ".hflow/hydrate.json", "pkg/.agent-state/store", ".env", "pkg/.ENV.local",
            "pkg/tls.pem", "pkg/signing.key", "pkg/client-secrets", "credentials.json",
            "cache.db", "cache.db-wal", "cache.db-shm", "cache.sqlite", "cache.sqlite3",
            "runtime.sock", "runtime.pid", "pkg/coverage/file.js", "test-results/file.js",
            "playwright-report/file.js", ".pytest_cache/README.md",
        ):
            with self.subTest(rel_path=rel_path):
                self.assertTrue(is_forbidden_hydration_path(rel_path))
        for rel_path in ("node_modules", "apps/site/dist", "tsconfig.tsbuildinfo", ".envoy"):
            with self.subTest(rel_path=rel_path):
                self.assertFalse(is_forbidden_hydration_path(rel_path))

    def test_policy_reads_config_and_applies_mode_precedence(self) -> None:
        self.write(HYDRATION_CONFIG_REL, json.dumps({
            "mode": "copy",
            "include_deps": False,
            "include_build_artifacts": False,
            "include": ["cache/*.bin"],
            "exclude": ["old*"],
            "max_copy_mb": 2,
            "max_copy_files": 17,
            "max_depth": 1,
            "allow_symlink_fallback": False,
        }))
        config_policy = resolve_hydration_policy(self.repo)
        self.assertEqual(config_policy, HydrationPolicy(
            mode="copy",
            include_deps=False,
            include_build_artifacts=False,
            extra_includes=("cache/*.bin",),
            excludes=("old*",),
            max_fallback_copy_bytes=2 * 1024 * 1024,
            max_fallback_copy_files=17,
            max_depth=1,
            allow_symlink_fallback=False,
        ))
        with patch.dict(os.environ, {HYDRATION_ENV_VAR: " Symlink "}):
            self.assertEqual(resolve_hydration_policy(self.repo).mode, "symlink")
            explicit = resolve_hydration_policy(self.repo, mode="cow")
        self.assertEqual(explicit.mode, "cow")
        self.assertEqual(explicit.extra_includes, config_policy.extra_includes)
        self.assertFalse(explicit.allow_symlink_fallback)

    def test_malformed_config_and_invalid_modes(self) -> None:
        for data in ("{bad", "[]", '{"mode":"unknown"}'):
            with self.subTest(data=data):
                self.write(HYDRATION_CONFIG_REL, data)
                self.assertEqual(resolve_hydration_policy(self.repo), HydrationPolicy())
        config_file = self.repo / HYDRATION_CONFIG_REL
        config_file.write_bytes(b"\xff")
        self.assertEqual(resolve_hydration_policy(self.repo), HydrationPolicy())
        config_file.unlink()
        config_file.mkdir()
        self.assertEqual(resolve_hydration_policy(self.repo), HydrationPolicy())
        with self.assertRaises(ValueError):
            resolve_hydration_policy(self.repo, mode="invalid")
        with patch.dict(os.environ, {HYDRATION_ENV_VAR: "invalid"}):
            with self.assertRaises(ValueError):
                resolve_hydration_policy(self.repo)
            self.assertEqual(resolve_hydration_policy(self.repo, mode="off").mode, "off")

    def test_monorepo_discovery_has_one_batch_per_git_gate(self) -> None:
        expected = self.seed_monorepo()
        self.write("packages/unmanaged/node_modules/library/value.js", "no package manifest")
        self.write("packages/unmanaged/dist/index.js", "no build manifest")
        self.write("vendor/third-party/package.json", "{}")
        self.write("vendor/third-party/dist/index.js", "pruned")
        self.write("a/b/c/d/e/package.json", "{}")
        self.write("a/b/c/d/e/dist/index.js", "too deep")
        with (
            patch.dict(os.environ, {
                "GIT_DIR": str(self.root / "missing-git-dir"),
                "GIT_WORK_TREE": str(self.root),
                "GIT_INDEX_FILE": str(self.root / "missing-index"),
                "GIT_OPTIONAL_LOCKS": "1",
            }),
            patch.object(workspace_hydration.subprocess, "run", wraps=subprocess.run) as run,
        ):
            candidates = discover_hydratable_paths(self.repo, self.repo, HydrationPolicy())
        self.assertEqual({rel_path: category for _, rel_path, category in candidates}, expected)
        for source, rel_path, _ in candidates:
            self.assertEqual(source, self.repo / rel_path)
        self.assertEqual(run.call_count, 2)
        for command in ("check-ignore", "ls-files"):
            matching = [call for call in run.call_args_list if command in call.args[0]]
            self.assertEqual(len(matching), 1)
            self.assertEqual(matching[0].kwargs["env"]["GIT_OPTIONAL_LOCKS"], "0")

    def test_single_package_repo_discovers_depth1_build_output_without_nested_manifest(self) -> None:
        self.init_repo("node_modules/\nweb/dist/\n", {"package.json": "{}\n", "web/index.html": "<html/>"})
        self.write("node_modules/pkg/index.js", "module.exports = 1;")
        self.write("web/dist/app.js", "console.log('built');")
        candidates = discover_hydratable_paths(self.repo, self.repo, HydrationPolicy())
        self.assertEqual(
            {rel_path: category for _, rel_path, category in candidates},
            {"node_modules": "dep", "web/dist": "artifact"},
        )

    def test_custom_includes_still_require_gitignore_and_respect_excludes(self) -> None:
        self.init_repo("/cache*/\nweb/dist/*\n/extras/*\n!/extras/use.bin\n", {"web/tsconfig.json": "{}"})
        self.write("cache-build/use.bin", "ignored")
        self.write("cache-build/skip.bin", "excluded by basename")
        self.write("cache-build/old.bin", "excluded by path")
        self.write("extras/use.bin", "explicitly unignored")
        self.write("web/dist/index.js", "only the children are ignored")
        self.write("cache-build/file\nwith-newline.bin", "ignored")
        self.write("cache-build/root.dat", "recursive glob with zero subdirectories")
        self.write("cache-build/nested/report.dat", "recursive glob with a subdirectory")
        policy = HydrationPolicy(
            extra_includes=("cache-build/*.bin", "cache-build/**/*.dat", "extras/use.bin"),
            excludes=("skip.*", "cache-build/old.bin"),
        )
        self.assertCountEqual(
            [
                (rel_path, category)
                for _, rel_path, category in discover_hydratable_paths(self.repo, self.repo, policy)
            ],
            [
                ("cache-build/use.bin", "custom"),
                ("cache-build/file\nwith-newline.bin", "custom"),
                ("cache-build/root.dat", "custom"),
                ("cache-build/nested/report.dat", "custom"),
            ],
        )

    def test_git_gate_rejects_tracked_descendants_and_literal_pathspecs(self) -> None:
        self.init_repo(
            "dist/\n/cache*/\n",
            {
                "dist/foo.js": "tracked artifact",
                "cache[1]/tracked.bin": "tracked literal path",
            },
        )
        self.write("dist/extra.js", "ignored sibling of tracked artifact")
        self.write("cache[1]/extra.bin", "ignored sibling of tracked literal path")
        self.write("cache2/extra.bin", "ignored untracked candidate")
        self.git(self.root, "clone", "--quiet", str(self.repo), str(self.dest))
        policy = HydrationPolicy(mode="copy", extra_includes=("cache*",))
        self.assertEqual(
            discover_hydratable_paths(self.repo, self.repo, policy),
            [(self.repo / "cache2", "cache2", "custom")],
        )
        result = hydrate_workspace(self.repo, self.dest, policy=policy)
        self.assertEqual(result.hydrated_paths, ["cache2"])
        self.assertEqual((self.dest / "dist/foo.js").read_text(encoding="utf-8"), "tracked artifact")
        self.assertFalse((self.dest / "dist/extra.js").exists())
        self.assertFalse((self.dest / "cache[1]/extra.bin").exists())
        self.assertEqual(self.git(self.dest, "status", "--porcelain"), "")

    def test_forbidden_entries_are_never_hydrated_by_custom_includes(self) -> None:
        self.init_repo("*\n")
        denied = (".env", ".env.test", ".git", ".git/config", "nested/state.sqlite", "key.key")
        for rel_path in (".env", ".env.test", "nested/state.sqlite", "key.key", "cache.bin"):
            self.write(rel_path, "fixture")
        self.write(HYDRATION_CONFIG_REL, json.dumps({"mode": "copy", "include": [*denied, "cache.bin"]}))
        from_config = hydrate_workspace(self.repo, self.dest)
        direct = self.root / "direct"
        from_policy = hydrate_workspace(self.repo, direct, policy=HydrationPolicy(
            mode="copy", extra_includes=(*denied, "cache.bin"),
        ))
        for destination, result in ((self.dest, from_config), (direct, from_policy)):
            self.assertEqual(result.hydrated_paths, ["cache.bin"])
            for rel_path in denied:
                with self.subTest(rel_path=rel_path):
                    self.assertFalse(os.path.lexists(destination / rel_path))

    def test_source_worktree_takes_precedence_and_repo_fills_missing_entries(self) -> None:
        self.init_repo(
            "/dist/\n/out/\n*.tsbuildinfo\n/web/dist/*\n",
            {"web/tsconfig.json": "{}"},
        )
        self.write("dist/index.js", "older build")
        self.write("tsconfig.tsbuildinfo", "repository fallback")
        source = self.root / "linked"
        self.git(self.repo, "worktree", "add", "--quiet", "--detach", str(source), "HEAD")
        self.write("dist/index.js", "newer build", source)
        self.write("out/index.js", "worktree only", source)
        self.write("web/dist/index.js", "only the children are ignored", source)
        result = hydrate_workspace(source, self.dest, repo_root=self.repo, mode="copy")
        self.assertCountEqual(result.hydrated_paths, ["dist", "out", "tsconfig.tsbuildinfo"])
        self.assertEqual((self.dest / "dist/index.js").read_text(encoding="utf-8"), "newer build")
        self.assertEqual((self.dest / "out/index.js").read_text(encoding="utf-8"), "worktree only")
        self.assertEqual(
            (self.dest / "tsconfig.tsbuildinfo").read_text(encoding="utf-8"),
            "repository fallback",
        )
        self.assertFalse((self.dest / "web/dist").exists())

    def test_worktree_file_cannot_use_gitignore_rule_for_repo_root_directory(self) -> None:
        self.init_repo("/state.tsbuildinfo/\n")
        self.write("state.tsbuildinfo/marker", "ignored directory in repo root")
        source = self.root / "linked"
        self.git(self.repo, "worktree", "add", "--quiet", "--detach", str(source), "HEAD")
        self.write("state.tsbuildinfo", "unignored file in worktree", source)
        result = hydrate_workspace(source, self.dest, repo_root=self.repo, mode="copy")
        self.assertEqual(result.hydrated_paths, [])
        self.assertFalse((self.dest / "state.tsbuildinfo").exists())

    def test_auto_falls_back_to_isolated_copy_and_dependency_symlink(self) -> None:
        self.init_repo("node_modules/\ndist/\n*.tsbuildinfo\n")
        src_build = self.write("dist/index.js", "small")
        self.write("node_modules/library/value.js", "dependency")
        self.write("tsconfig.tsbuildinfo", "long incremental state")
        policy = HydrationPolicy(mode="auto", max_fallback_copy_bytes=5)
        with patch.object(workspace_hydration, "clone_entry_cow", return_value=(False, "ENOTSUP")) as clone:
            result = hydrate_workspace(self.repo, self.dest, policy=policy)
        self.assertEqual(clone.call_count, 3)
        items = {item.rel_path: item for item in result.items}
        self.assertEqual(items["dist"].strategy, "copy")
        self.assertEqual(items["node_modules"].strategy, "symlink")
        self.assertEqual(items["tsconfig.tsbuildinfo"].strategy, "skipped")
        self.assertEqual(items["tsconfig.tsbuildinfo"].reason, "over_copy_budget")
        self.assertEqual((self.dest / "node_modules").resolve(), self.repo / "node_modules")
        self.assertFalse(os.path.lexists(self.dest / "tsconfig.tsbuildinfo"))
        self.write("dist/index.js", "changed build", self.dest)
        self.assertEqual(src_build.read_text(encoding="utf-8"), "small")
        self.assertGreaterEqual(result.elapsed_ms, 0.0)

    def test_auto_directory_symlink_fallback_is_configurable(self) -> None:
        self.init_repo("node_modules/\nbuild/\n")
        self.write("node_modules/library/value.js", "dependency")
        self.write("build/index.js", "over budget")
        policy = HydrationPolicy(mode="auto", max_fallback_copy_bytes=1, allow_symlink_fallback=False)
        with patch.object(workspace_hydration, "clone_entry_cow", return_value=(False, "ENOTSUP")):
            result = hydrate_workspace(self.repo, self.dest, policy=policy)
            linked_dest = self.root / "with-links"
            linked = hydrate_workspace(self.repo, linked_dest, policy=HydrationPolicy(
                mode="auto", max_fallback_copy_bytes=1, allow_symlink_fallback=True,
            ))
        self.assertEqual(result.hydrated_paths, [])
        self.assertEqual(
            {item.rel_path: item.reason for item in result.items},
            {"node_modules": "ENOTSUP", "build": "over_copy_budget"},
        )
        self.assertEqual(linked.symlink_count, 2)
        self.assertTrue((linked_dest / "build").is_symlink())

    def test_copy_budget_counts_files_without_following_inner_symlinks(self) -> None:
        self.init_repo("dist/\nbuild/\n")
        self.write("dist/a.js", "a")
        self.write("dist/b.js", "b")
        self.write("build/index.js", "a")
        self.write("outside.bin", "x" * 128, root=self.root)
        link_target = "../../outside.bin"
        (self.repo / "build/alias").symlink_to(link_target)
        policy = HydrationPolicy(mode="copy", max_fallback_copy_bytes=64, max_fallback_copy_files=2)
        first = hydrate_workspace(self.repo, self.dest, policy=policy)
        self.assertEqual(first.copy_count, 2)
        self.assertTrue((self.dest / "build/alias").is_symlink())
        self.assertEqual(os.readlink(self.dest / "build/alias"), link_target)
        strict_dest = self.root / "strict"
        strict_policy = HydrationPolicy(mode="copy", max_fallback_copy_files=1)
        strict = hydrate_workspace(self.repo, strict_dest, policy=strict_policy)
        items = {item.rel_path: item for item in strict.items}
        self.assertEqual(items["dist"].reason, "over_copy_budget")
        self.assertFalse(os.path.lexists(strict_dest / "dist"))

    def test_existing_destination_and_dangling_symlink_are_preserved(self) -> None:
        self.init_repo("dist/\nbuild/\n*.tsbuildinfo\n")
        self.write("dist/index.js", "source")
        self.write("build/index.js", "source")
        self.write("tsconfig.tsbuildinfo", "source")
        local = self.write("dist/index.js", "destination", self.dest)
        dangling = self.dest / "tsconfig.tsbuildinfo"
        dangling.symlink_to("missing-target")
        result = hydrate_workspace(self.repo, self.dest, mode="symlink")
        self.assertEqual(result.hydrated_paths, ["build"])
        self.assertTrue((self.dest / "build").is_symlink())
        self.assertEqual((self.dest / "build").resolve(), self.repo / "build")
        self.assertEqual(local.read_text(encoding="utf-8"), "destination")
        self.assertEqual(os.readlink(dangling), "missing-target")

    def test_destination_subdirectory_symlink_cannot_write_outside_workspace(self) -> None:
        self.init_repo("dist/\n", {"web/tsconfig.json": "{}"})
        self.write("web/dist/index.js", "source")
        self.dest.mkdir()
        outside = self.root / "outside"
        outside.mkdir()
        (self.dest / "web").symlink_to(outside, target_is_directory=True)
        result = hydrate_workspace(self.repo, self.dest, mode="copy")
        self.assertEqual(result.hydrated_paths, [])
        self.assertFalse((outside / "dist").exists())

    def test_nonfatal_entry_error_is_recorded_and_other_entries_continue(self) -> None:
        self.init_repo("dist/\n*.tsbuildinfo\n")
        self.write("dist/index.js", "source")
        self.write("tsconfig.tsbuildinfo", "source")

        def clone(src: Path, dst: Path) -> tuple[bool, str]:
            if src.name == "dist":
                raise PermissionError("fixture permission error")
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(src.read_bytes())
            return True, ""

        with patch.object(workspace_hydration, "clone_entry_cow", side_effect=clone) as mocked:
            result = hydrate_workspace(self.repo, self.dest, mode="cow")
        self.assertEqual(mocked.call_count, 2)
        self.assertEqual(result.hydrated_paths, ["tsconfig.tsbuildinfo"])
        self.assertEqual(result.skipped_count, 1)
        self.assertTrue(any("fixture permission error" in error for error in result.errors))

    def test_off_returns_without_discovery(self) -> None:
        with patch.object(workspace_hydration, "discover_hydratable_paths") as discover:
            result = hydrate_workspace(self.repo, self.dest, mode="off")
            supplied = hydrate_workspace(self.repo, self.dest, policy=HydrationPolicy(mode="off"), mode="copy")
        discover.assert_not_called()
        self.assertEqual(result.mode, "off")
        self.assertEqual(supplied.mode, "off")
        self.assertEqual(result.items, [])
        self.assertFalse(self.dest.exists())

    def test_clone_rejects_source_symlink_and_existing_destination(self) -> None:
        source = self.write("source.txt", "fixture")
        link = self.repo / "source-link"
        link.symlink_to(source)
        dst = self.root / "existing-link"
        dst.symlink_to("missing-target")
        self.assertEqual(clone_entry_cow(link, self.dest), (False, "symlink_source"))
        self.assertFalse(os.path.lexists(self.dest))
        self.assertEqual(clone_entry_cow(source, dst), (False, "dest_exists"))
        self.assertEqual(os.readlink(dst), "missing-target")

    def test_linux_reflink_failure_removes_partial_destination(self) -> None:
        source = self.write("dist/a.js", "fixture").parent
        destination = self.dest / "dist"

        def failed_clone(argv, **kwargs):
            self.assertEqual(argv, ["cp", "-a", "--reflink=always", "--", str(source), str(destination)])
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
            self.assertTrue(destination.parent.is_dir())
            self.write("dist/partial.js", "partial", self.dest)
            failure = "clone not supported"
            stderr = failure if kwargs.get("text") else failure.encode()
            return subprocess.CompletedProcess(argv, 1, stderr=stderr)

        with (
            patch.object(workspace_hydration.sys, "platform", "linux"),
            patch.object(workspace_hydration.subprocess, "run", side_effect=failed_clone),
        ):
            self.assertEqual(clone_entry_cow(source, destination), (False, "clone not supported"))
        self.assertFalse(os.path.lexists(destination))

    def test_darwin_cp_fallback_is_reserved_for_missing_clonefile(self) -> None:
        source = self.write("source.txt", "fixture")

        def native_failure(*args):
            ctypes.set_errno(errno.ENOTSUP)
            return -1

        library = SimpleNamespace(clonefile=Mock(side_effect=native_failure))
        with (
            patch.object(sys, "platform", "darwin"),
            patch.object(ctypes, "CDLL", return_value=library) as load_library,
            patch.object(subprocess, "run") as run,
        ):
            self.assertEqual(clone_entry_cow(source, self.dest), (False, f"errno_{errno.ENOTSUP}"))
            load_library.assert_called_once_with("/usr/lib/libSystem.B.dylib", use_errno=True)
            library.clonefile.assert_called_once_with(os.fsencode(source), os.fsencode(self.dest), 0x0001)
            run.assert_not_called()

        cp_args = ["cp", "-cRPp", "--", str(source), str(self.dest)]
        with (
            patch.object(sys, "platform", "darwin"),
            patch.object(ctypes, "CDLL", return_value=object()),
            patch.object(subprocess, "run", return_value=subprocess.CompletedProcess(cp_args, 0)) as run,
        ):
            self.assertTrue(clone_entry_cow(source, self.dest)[0])
        self.assertEqual(run.call_args.args[0], cp_args)

    @unittest.skipUnless(sys.platform == "darwin", "Apple clonefile is available only on macOS")
    def test_apfs_clones_are_write_isolated_and_leave_git_clean(self) -> None:
        probe_src = self.write("probe-src", "CoW filesystem probe", root=self.root)
        probe_dst = self.root / "probe-dest"
        clonefile = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True).clonefile
        probe_status = clonefile(os.fsencode(probe_src), os.fsencode(probe_dst), 0x0001)
        probe_errno = ctypes.get_errno()
        if probe_status != 0 and probe_errno in {errno.ENOTSUP, errno.EXDEV}:
            self.skipTest("test volume does not support clonefile")
        self.assertEqual(probe_status, 0, f"clonefile probe failed with errno {probe_errno}")

        expected = self.seed_monorepo()
        self.git(self.root, "clone", "--quiet", str(self.repo), str(self.dest))
        with patch.object(workspace_hydration.subprocess, "run", wraps=subprocess.run) as run:
            result = hydrate_workspace(self.repo, self.dest, mode="cow")
        self.assertFalse(any(Path(call.args[0][0]).name == "cp" for call in run.call_args_list))
        self.assertEqual(result.errors, [])
        self.assertEqual(result.cow_count, len(expected), result.to_dict())
        self.assertCountEqual(result.hydrated_paths, expected)
        alias = self.dest / "node_modules/library-alias"
        self.assertTrue(alias.is_symlink())
        self.assertEqual(os.readlink(alias), "library")
        self.assertEqual(alias.resolve(), self.dest / "node_modules/library")
        (alias / "value.js").write_text("changed dependency", encoding="utf-8")
        self.write("packages/a/dist/index.js", "changed build", self.dest)
        self.assertEqual(
            (self.repo / "node_modules/library/value.js").read_text(encoding="utf-8"),
            "root dependency",
        )
        self.assertEqual(
            (self.repo / "packages/a/dist/index.js").read_text(encoding="utf-8"),
            "package build",
        )
        self.assertEqual(self.git(self.dest, "status", "--porcelain"), "")

    def test_auto_symlink_fallback_keeps_trailing_slash_gitignore_clean_in_git_worktree(self) -> None:
        self.init_repo(
            "node_modules/\ndist/\n",
            {"package.json": "{}\n", "packages/core/index.js": "export const ok = 1;\n"},
        )
        self.write("node_modules/lib/value.js", "library")
        scope_dir = self.repo / "node_modules/@scope"
        scope_dir.mkdir(parents=True, exist_ok=True)
        (scope_dir / "core").symlink_to("../../packages/core")
        self.write("dist/bundle.js", "compiled")

        worktree = self.root / "ext4-worktree"
        self.git(self.repo, "worktree", "add", "--quiet", "--detach", str(worktree), "HEAD")
        with patch.object(workspace_hydration, "clone_entry_cow", return_value=(False, "ENOTSUP")):
            result = hydrate_workspace(self.repo, worktree, repo_root=self.repo)

        items = {item.rel_path: item for item in result.items}
        self.assertEqual(items["dist"].strategy, "copy")
        self.assertEqual(items["node_modules"].strategy, "symlink")
        self.assertEqual(self.git(worktree, "status", "--porcelain"), "")
        self.assertFalse((worktree / "node_modules").is_symlink())
        self.assertTrue((worktree / "node_modules").is_dir())
        self.assertEqual((worktree / "node_modules/lib/value.js").read_text(encoding="utf-8"), "library")
        scoped_link = worktree / "node_modules/@scope/core"
        self.assertTrue(scoped_link.is_symlink())
        self.assertEqual(scoped_link.resolve(), (worktree / "packages/core").resolve())

    def test_linked_node_modules_is_hydrated_without_bypassing_git_gates(self) -> None:
        self.init_repo("node_modules/\ndist/\n")
        shared = self.root / "shared"
        self.write("lib/value.js", "dependency", shared)
        link = self.repo / "node_modules"
        link.symlink_to("../shared", target_is_directory=True)
        (self.repo / "dist").symlink_to(shared, target_is_directory=True)
        # External symlink outside trusted roots is rejected by default (trust boundary guard).
        untrusted = hydrate_workspace(self.repo, self.dest, mode="symlink")
        self.assertEqual(untrusted.hydrated_paths, [])
        # Explicitly trusting the external store root allows safe hydration while preserving git gates.
        trusted_policy = HydrationPolicy(mode="symlink", trusted_dep_roots=(str(shared),))
        result = hydrate_workspace(self.repo, self.dest, policy=trusted_policy)
        self.assertEqual(result.hydrated_paths, ["node_modules"])
        self.assertEqual((self.dest / "node_modules").readlink(), shared)
        self.write(".gitignore", "node_modules/*\n")
        self.assertEqual(discover_hydratable_paths(self.repo, self.repo, trusted_policy), [])
        self.write(".gitignore", "node_modules/\n")
        self.git(self.repo, "add", "-f", "node_modules")
        self.assertEqual(discover_hydratable_paths(self.repo, self.repo, trusted_policy), [])

    def test_hydrate_preflight_does_not_mutate_preexisting_dest_node_modules(self) -> None:
        self.init_repo("node_modules/\n", {"package.json": "{}\n", "packages/core/index.js": "export const x = 1;\n"})
        self.write("node_modules/lib/value.js", "ok")
        existing_bin = self.dest / "node_modules/.bin"
        existing_bin.mkdir(parents=True, exist_ok=True)
        stale_link = existing_bin / "custom-tool"
        stale_link.symlink_to("../nonexistent-target")
        result = hydrate_workspace(self.repo, self.dest, repo_root=self.repo, mode="copy")
        items = {item.rel_path: item for item in result.items}
        self.assertEqual(items["node_modules"].reason, "dest_exists")
        self.assertEqual(result.repaired_links, 0)
        self.assertEqual(os.readlink(stale_link), "../nonexistent-target")
        self.assertTrue(any("custom-tool" in w for w in result.warnings), result.warnings)

    def test_invalid_dependency_links_do_not_mask_repository_fallback(self) -> None:
        self.init_repo("node_modules/\n")
        self.write("node_modules/tool/index.js", "fallback")
        source = self.root / "derived"
        source.mkdir()
        for target in ("node_modules", "missing", self.write("file", "file"), self.repo / ".git"):
            with self.subTest(target=target):
                link = source / "node_modules"
                link.symlink_to(target)
                self.assertEqual(discover_hydratable_paths(source, self.repo, HydrationPolicy()), [
                    (self.repo / "node_modules", "node_modules", "dep"),
                ])
                link.unlink()

    def test_derived_mirror_rebases_workspace_and_external_bin_links(self) -> None:
        self.init_repo("node_modules/\n", {"packages/pkg/index.js": "original"})
        source = self.root / "derived"
        source.mkdir()
        (source / "node_modules").symlink_to(self.repo / "node_modules", target_is_directory=True)
        scope = self.repo / "node_modules/@scope"
        scope.mkdir(parents=True)
        (scope / "pkg").symlink_to("../../packages/pkg")
        (scope / "shared").symlink_to("../../../shared")
        shared = self.write("shared/index.js", "shared", self.root)
        tool = self.write("node_modules/typescript/bin/tsc", "compiler")
        bins = self.repo / "node_modules/.bin"
        bins.mkdir()
        (bins / "tsc").symlink_to("../typescript/bin/tsc")
        dest = self.root / "nested/worktree"
        self.git(self.root, "clone", "--quiet", str(self.repo), str(dest))
        self.write("packages/pkg/index.js", "edited", dest)
        with patch.object(workspace_hydration, "clone_entry_cow", return_value=(False, "ENOTSUP")):
            result = hydrate_workspace(source, dest, repo_root=self.repo)
        self.assertEqual(result.errors, [])
        self.assertEqual(result.items[0].source, str(source / "node_modules"))
        self.assertEqual((dest / "node_modules/@scope/pkg/index.js").read_text(), "edited")
        self.assertEqual((dest / "node_modules/@scope/shared/index.js").resolve(strict=True), shared)
        binary = dest / "node_modules/.bin/tsc"
        self.assertFalse(binary.parent.is_symlink())
        self.assertEqual(binary.resolve(strict=True), tool)
        self.assertEqual(result.warnings, [])

    def test_preflight_reports_then_repairs_local_and_shared_links(self) -> None:
        package = self.write("packages/pkg/index.js", "edited", self.dest)
        scoped = "apps/site/node_modules/@scope/pkg"
        binary = "packages/pkg/node_modules/.bin/tsc"
        for rel in (scoped, binary):
            link = self.dest / rel
            link.parent.mkdir(parents=True)
            link.symlink_to("stale")
        (self.repo / scoped).parent.mkdir(parents=True)
        (self.repo / scoped).symlink_to("../../../../packages/pkg")
        tool = self.write(binary, "compiler")
        with patch.object(subprocess, "run", side_effect=AssertionError("preflight spawned a process")):
            dry = preflight_hydrated_workspace(self.dest, source_dir=self.repo, repair=False)
            self.assertCountEqual(dry["broken_links"], [scoped, binary])
            self.assertIn("tsc", dry["missing_bins"])
            self.assertEqual((self.dest / scoped).readlink(), Path("stale"))
            repaired = preflight_hydrated_workspace(self.dest, repo_root=self.repo)
        self.assertEqual(repaired["repaired"], 2)
        self.assertEqual(repaired["broken_links"], [])
        self.assertEqual(repaired["missing_bins"], [])
        self.assertEqual((self.dest / scoped / "index.js").resolve(strict=True), package)
        self.assertEqual((self.dest / binary).resolve(strict=True), tool)

    def test_automatic_preflight_repairs_nested_copy_and_reports_residual_breakage(self) -> None:
        self.init_repo("node_modules/\n", {"web/package.json": "{}"})
        script = self.write("shared/cli", "runner")
        bins = self.repo / "web/node_modules/.bin"
        bins.mkdir(parents=True)
        (bins / "run").symlink_to("../../../shared/cli")
        (bins / "tsc").symlink_to("../typescript/bin/tsc")
        result = hydrate_workspace(self.repo, self.dest, mode="copy")
        self.assertEqual(result.to_dict()["repaired_links"], 1)
        self.assertEqual((self.dest / "web/node_modules/.bin/run").resolve(strict=True), script)
        self.assertTrue(any("tsc" in warning for warning in result.to_dict()["warnings"]))
        self.assertEqual(result.errors, [])

    def test_preflight_does_not_repair_through_shared_directories(self) -> None:
        other = self.root / "outside"
        rel = "node_modules/.bin/tsc"
        self.write(rel, "compiler")
        original = other / rel
        original.parent.mkdir(parents=True)
        original.symlink_to("missing")
        for parent in ("node_modules", "node_modules/.bin"):
            with self.subTest(parent=parent):
                dest = self.dest / Path(parent).name
                (dest / parent).parent.mkdir(parents=True)
                (dest / parent).symlink_to(other / parent)
                report = preflight_hydrated_workspace(dest, source_dir=self.repo)
                self.assertEqual(report["broken_links"], [rel])
                self.assertEqual(report["repaired"], 0)
                self.assertEqual(original.readlink(), Path("missing"))

    def test_missing_install_and_missing_compiler_are_reported(self) -> None:
        self.init_repo("node_modules/\n", {"package.json": "{}"})
        self.write("package.json", "{}", self.dest)
        result = hydrate_workspace(self.repo, self.dest)
        self.assertTrue(any("node_modules" in warning for warning in result.warnings))
        self.assertEqual(result.errors, [])
        self.write("node_modules/typescript/bin/tsc", "compiler", self.dest)
        self.assertIn("tsc", preflight_hydrated_workspace(self.dest)["missing_bins"])


if __name__ == "__main__":
    unittest.main()
