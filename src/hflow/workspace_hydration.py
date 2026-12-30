"""Copy-on-write workspace hydration for isolated hflow worktrees and review clones.

Hydrates gitignored dependencies (e.g. monorepo node_modules) and compiled build
artifacts (e.g. dist/, build/, *.tsbuildinfo) using zero-copy CoW clones
(macOS APFS clonefile(2) / Linux cp --reflink=always) with safe fallbacks.
"""

from __future__ import annotations

import ctypes
from dataclasses import dataclass, field
import errno
from fnmatch import fnmatchcase
import json
import ntpath
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any

HYDRATION_MODES: tuple[str, ...] = ("auto", "cow", "symlink", "copy", "off")
HYDRATION_ENV_VAR = "HFLOW_WORKSPACE_HYDRATION"
HYDRATION_CONFIG_REL = ".hflow/hydrate.json"
DEFAULT_MAX_FALLBACK_COPY_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_FALLBACK_COPY_FILES = 20_000
DEFAULT_MAX_DEPTH = 3

_FORBIDDEN_NAMES = frozenset({
    ".git", ".hflow", ".agent-state", ".env", "coverage", "test-results",
    "playwright-report", ".pytest_cache",
})
_FORBIDDEN_SUFFIXES = (
    ".pem", ".key", ".db", ".db-wal", ".db-shm", ".sqlite", ".sqlite3", ".sock", ".pid",
)
_ARTIFACT_DIRS = frozenset({"dist", "build", "out", ".next"})
_PACKAGE_MANIFESTS = frozenset({"package.json", "tsconfig.json", "pyproject.toml", "Cargo.toml"})
_PRUNED_DIRS = _ARTIFACT_DIRS | {
    "node_modules", "target", ".venv", "venv", "__pycache__", "vendor",
}
_CLONE_NOFOLLOW = 0x0001


@dataclass(frozen=True)
class HydrationPolicy:
    mode: str = "auto"
    include_deps: bool = True
    include_build_artifacts: bool = True
    extra_includes: tuple[str, ...] = ()
    excludes: tuple[str, ...] = ()
    max_fallback_copy_bytes: int = DEFAULT_MAX_FALLBACK_COPY_BYTES
    max_fallback_copy_files: int = DEFAULT_MAX_FALLBACK_COPY_FILES
    max_depth: int = DEFAULT_MAX_DEPTH
    allow_symlink_fallback: bool = True
    trusted_dep_roots: tuple[str, ...] = ()


@dataclass(frozen=True)
class HydratedItem:
    rel_path: str
    category: str
    strategy: str
    source: str
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "rel_path": self.rel_path,
            "category": self.category,
            "strategy": self.strategy,
            "source": self.source,
            "reason": self.reason,
        }


@dataclass
class HydrationResult:
    mode: str = "auto"
    items: list[HydratedItem] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    elapsed_ms: float = 0.0
    warnings: list[str] = field(default_factory=list)
    repaired_links: int = 0

    @property
    def cow_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "cow")

    @property
    def copy_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "copy")

    @property
    def symlink_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "symlink")

    @property
    def skipped_count(self) -> int:
        return sum(1 for item in self.items if item.strategy == "skipped")

    @property
    def hydrated_paths(self) -> list[str]:
        return [item.rel_path for item in self.items if item.strategy in ("cow", "copy", "symlink")]

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "cow_count": self.cow_count,
            "copy_count": self.copy_count,
            "symlink_count": self.symlink_count,
            "skipped_count": self.skipped_count,
            "hydrated_paths": self.hydrated_paths,
            "items": [item.to_dict() for item in self.items],
            "errors": list(self.errors),
            "elapsed_ms": round(self.elapsed_ms, 2),
            "warnings": list(self.warnings),
            "repaired_links": self.repaired_links,
        }


def is_forbidden_hydration_path(rel_path: str) -> bool:
    """Return True if a relative path matches the security/runtime denylist."""
    norm = rel_path.replace("\\", "/")
    parts = [part.lower() for part in norm.split("/") if part and part != "."]
    if not parts or norm.startswith("/") or ntpath.splitdrive(norm)[0] or "\0" in norm:
        return True
    return any(
        part == ".." or part in _FORBIDDEN_NAMES or part.startswith(".env.")
        or part.endswith(_FORBIDDEN_SUFFIXES) or "secret" in part or "credential" in part
        for part in parts
    )


def _read_hydration_config(repo_root: Path) -> dict[str, Any]:
    config_path = repo_root / HYDRATION_CONFIG_REL
    try:
        if config_path.is_file():
            config = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(config, dict):
                return config
    except (OSError, ValueError, RecursionError):
        pass
    return {}


def _config_patterns(value: Any) -> tuple[str, ...]:
    if isinstance(value, list) and all(isinstance(pattern, str) for pattern in value):
        return tuple(value)
    return ()


def _config_limit(value: Any, default: int) -> int:
    return value if type(value) is int and value >= 0 else default


def _config_copy_bytes(value: Any) -> int:
    if type(value) in (int, float) and value >= 0:
        try:
            return int(value * 1024 * 1024)
        except OverflowError:
            pass
    return DEFAULT_MAX_FALLBACK_COPY_BYTES


def resolve_hydration_policy(
    repo_root: str | Path,
    *,
    mode: str | None = None,
    include_deps: bool = True,
    include_build_artifacts: bool = True,
) -> HydrationPolicy:
    """Resolve effective hydration policy (explicit mode > env > .hflow/hydrate.json > defaults)."""
    config = _read_hydration_config(Path(repo_root))
    selected = mode if mode is not None else os.environ.get(HYDRATION_ENV_VAR)
    if selected is None:
        configured = config.get("mode")
        resolved = configured.strip().lower() if isinstance(configured, str) else "auto"
        if resolved not in HYDRATION_MODES:
            resolved = "auto"
    else:
        resolved = selected.strip().lower() if isinstance(selected, str) else selected
        if resolved not in HYDRATION_MODES:
            raise ValueError(f"Unsupported workspace hydration mode: {resolved!r} (expected one of {HYDRATION_MODES})")
    return HydrationPolicy(
        mode=resolved,
        include_deps=include_deps and config.get("include_deps") is not False,
        include_build_artifacts=include_build_artifacts and config.get("include_build_artifacts") is not False,
        extra_includes=_config_patterns(config.get("include")),
        excludes=_config_patterns(config.get("exclude")),
        max_fallback_copy_bytes=_config_copy_bytes(config.get("max_copy_mb")),
        max_fallback_copy_files=_config_limit(config.get("max_copy_files"), DEFAULT_MAX_FALLBACK_COPY_FILES),
        max_depth=_config_limit(config.get("max_depth"), DEFAULT_MAX_DEPTH),
        allow_symlink_fallback=config.get("allow_symlink_fallback") is not False,
        trusted_dep_roots=_config_patterns(config.get("trusted_dep_roots")),
    )


def _remove_partial(dst: Path) -> None:
    if not dst.is_symlink() and dst.is_dir():
        shutil.rmtree(dst)
    else:
        dst.unlink(missing_ok=True)


def _clone_failed(dst: Path, reason: str) -> tuple[bool, str]:
    try:
        _remove_partial(dst)
    except OSError as exc:
        return False, f"{reason}; cleanup failed: {exc}"
    return False, reason


def clone_entry_cow(src: Path, dst: Path) -> tuple[bool, str]:
    """Attempt a zero-copy clone into a previously absent destination."""
    if src.is_symlink():
        return False, "symlink_source"
    if os.path.lexists(dst):
        return False, "dest_exists"
    try:
        dst.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        return False, str(exc)

    if sys.platform == "darwin":
        try:
            clonefile = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True).clonefile
        except (AttributeError, OSError):
            args = ["cp", "-cRPp", "--"]
        else:
            clonefile.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int)
            clonefile.restype = ctypes.c_int
            if clonefile(os.fsencode(src), os.fsencode(dst), _CLONE_NOFOLLOW) == 0:
                return True, ""
            error = ctypes.get_errno()
            if error == errno.EEXIST:
                return False, f"errno_{error}"
            return _clone_failed(dst, f"errno_{error}")
    elif sys.platform.startswith("linux"):
        args = ["cp", "-a", "--reflink=always", "--"]
    else:
        return False, "unsupported_os"

    try:
        result = subprocess.run(
            [*args, str(src), str(dst)], stdin=subprocess.DEVNULL, capture_output=True, check=False,
        )
    except OSError as exc:
        return False, str(exc)
    if result.returncode == 0:
        return True, ""
    reason = os.fsdecode(result.stderr).strip() or f"cp_exit_{result.returncode}"
    return _clone_failed(dst, reason)


def _matches_include(parts: tuple[str, ...], pattern: tuple[str, ...]) -> bool:
    """Match a root-relative glob, with ** matching zero or more path components."""
    positions = {0}
    for component in pattern:
        if component == "**":
            positions = set(range(min(positions), len(parts) + 1))
        else:
            positions = {
                index + 1 for index in positions
                if index < len(parts) and fnmatchcase(parts[index], component)
            }
        if not positions:
            return False
    return len(parts) in positions


def _trusted_dependency_roots(
    source: Path,
    root: Path,
    policy: HydrationPolicy,
) -> tuple[Path, ...]:
    """Return resolved roots allowed to back symlinked dependency directories.

    Only the active repository / source checkout, explicitly configured
    ``policy.trusted_dep_roots``, and warm-cache roots under ``~/.hflow-worktrees/<slug>/.warm-cache``
    are implicitly authorized; arbitrary state directories or unrelated worktrees are excluded.
    """
    roots: list[Path] = [source.resolve(), root.resolve()]
    for raw in policy.trusted_dep_roots:
        text = str(raw or "").strip()
        if not text:
            continue
        p = Path(text).expanduser()
        if not p.is_absolute():
            p = root / p
        try:
            roots.append(p.resolve())
        except OSError:
            continue
    return tuple(dict.fromkeys(roots))


def _is_hflow_warm_cache_target(target: Path) -> bool:
    """Return True only when ``target`` lives inside ``~/.hflow-worktrees/<slug>/.warm-cache``."""
    try:
        wt_base = (Path.home() / ".hflow-worktrees").resolve()
        rel = target.relative_to(wt_base)
    except (OSError, ValueError):
        return False
    return len(rel.parts) >= 2 and rel.parts[1] == ".warm-cache"


def _dependency_directory(
    link: Path,
    *,
    trusted_roots: tuple[Path, ...] = (),
) -> Path | None:
    try:
        target = link.resolve(strict=True)
        if not target.is_dir() or os.path.lexists(target / ".git"):
            return None
        if link.is_relative_to(target) or is_forbidden_hydration_path(target.relative_to(target.anchor).as_posix()):
            return None
        if not any(target.is_relative_to(allowed_root) for allowed_root in trusted_roots) and not _is_hflow_warm_cache_target(target):
            return None
        return target
    except (OSError, RuntimeError):  # Broken links and cycles (including Python 3.10).
        return None


def _scan_candidates(
    root: Path,
    policy: HydrationPolicy,
    *,
    trusted_roots: tuple[Path, ...] = (),
) -> dict[str, tuple[Path, str, bool]]:
    includes = tuple(Path(pattern).parts for pattern in policy.extra_includes if pattern)
    candidates: dict[str, tuple[Path, str, bool]] = {}
    root_has_manifest = False
    pending = [(root, 0)]
    while pending:
        directory, depth = pending.pop()
        try:
            with os.scandir(directory) as scan:
                entries = {entry.name: entry for entry in scan}
        except OSError:
            continue
        if depth and ".git" in entries:
            continue
        has_package = "package.json" in entries
        has_manifest = not _PACKAGE_MANIFESTS.isdisjoint(entries)
        if depth == 0:
            root_has_manifest = has_manifest
        for name, entry in entries.items():
            path = Path(entry.path)
            relative = path.relative_to(root)
            rel = relative.as_posix()
            if is_forbidden_hydration_path(rel):
                continue
            try:
                is_dir = entry.is_dir(follow_symlinks=False)
                is_file = entry.is_file(follow_symlinks=False)
            except OSError:
                continue
            if is_dir and depth < policy.max_depth and name not in _PRUNED_DIRS:
                pending.append((path, depth + 1))
            dependency = policy.include_deps and name == "node_modules" and (depth == 0 or has_package)
            if dependency and entry.is_symlink():
                is_dir = _dependency_directory(path, trusted_roots=trusted_roots) is not None
            if not (is_dir or is_file) or any(
                fnmatchcase(rel, pattern) or fnmatchcase(name, pattern) for pattern in policy.excludes
            ):
                continue
            if dependency and is_dir:
                category = "dep"
            elif policy.include_build_artifacts and (depth == 0 or has_manifest or (depth == 1 and root_has_manifest)) and (
                (is_dir and name in _ARTIFACT_DIRS) or (is_file and name.endswith(".tsbuildinfo"))
            ):
                category = "artifact"
            elif any(_matches_include(relative.parts, pattern) for pattern in includes):
                category = "custom"
            else:
                continue
            candidates[rel] = (path, category, is_dir)
    return candidates


def _git_ignore_path(repo_root: Path, rel: str, is_dir: bool, *, linked_dep: bool = False) -> bytes | None:
    # Git aborts the entire batch for a path through a symlink or a submodule.
    path = repo_root / rel
    directory = path if is_dir and not linked_dep else path.parent
    while directory != repo_root:
        if directory.is_symlink() or os.path.lexists(directory / ".git"):
            return None
        if os.path.lexists(directory) and not directory.is_dir():
            return None
        directory = directory.parent
    if not is_dir and path.is_dir():
        return None
    # Use the actual type where Git can stat the path. For a missing directory,
    # a slash lets Git consider directory-only rules (e.g. `dist/`).
    suffix = "/" if is_dir and not linked_dep and not path.is_dir() else ""
    return os.fsencode(f"./{rel}{suffix}")


def _git_hydratable_paths(
    repo_root: Path, ignore_paths: dict[str, bytes], *, work_tree: Path | None = None,
) -> set[str]:
    if not ignore_paths:
        return set()
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    try:
        ignored = subprocess.run(
            ["git", "check-ignore", "--stdin", "-z", "--verbose"], cwd=repo_root,
            env=env if work_tree is None else {**env, "GIT_WORK_TREE": str(work_tree)},
            input=b"\0".join(ignore_paths.values()) + b"\0", capture_output=True, check=False,
        )
        indexed = subprocess.run(
            ["git", "ls-files", "-z", "--", *(f":(literal,icase){rel}" for rel in ignore_paths)],
            cwd=repo_root, env=env, stdin=subprocess.DEVNULL, capture_output=True, check=False,
        )
    except OSError:
        return set()
    if ignored.returncode not in (0, 1) or indexed.returncode != 0:
        return set()
    fields = ignored.stdout.split(b"\0")
    ignored_paths = set()
    for pattern, raw_path in zip(fields[2::4], fields[3::4]):
        if pattern.startswith(b"!"):
            continue
        # Git may interpret the slash on a missing directory as an empty child
        # and match a rule like `dist/*` even though the directory is unignored.
        if raw_path.endswith(b"/") and not pattern.endswith(b"/"):
            if not pattern.rsplit(b"/", 1)[-1].strip(b"*"):
                continue
        ignored_paths.add(raw_path)
    tracked_paths = set()
    for raw_path in indexed.stdout.split(b"\0"):
        if raw_path:
            path = Path(os.fsdecode(raw_path))
            tracked_paths.add(path.as_posix().casefold())
            tracked_paths.update(parent.as_posix().casefold() for parent in path.parents)
    return {
        rel for rel, raw_path in ignore_paths.items()
        if raw_path in ignored_paths and rel.casefold() not in tracked_paths
    }


def _ignored_linked_dependencies(root: Path, paths: dict[str, bytes]) -> set[str]:
    # Git refuses `link/` and won't match a directory-only rule against `link`.
    # Give check-ignore a view of just the ancestor rules and real, empty dirs;
    # ls-files still checks the original index, including tracked symlinks.
    try:
        with TemporaryDirectory() as temporary:
            view = Path(temporary)
            for rel in paths:
                (view / rel).mkdir(parents=True, exist_ok=True)
                for parent in Path(rel).parents:
                    rules = root / parent / ".gitignore"
                    if not rules.is_symlink() and rules.is_file():
                        shutil.copyfile(rules, view / parent / ".gitignore")
            return _git_hydratable_paths(root, paths, work_tree=view)
    except OSError:
        return set()


def discover_hydratable_paths(
    source_dir: str | Path,
    repo_root: str | Path,
    policy: HydrationPolicy,
) -> list[tuple[Path, str, str]]:
    """Discover gitignored, untracked dependencies and build artifacts safe to hydrate."""
    source = Path(source_dir).resolve()
    root = Path(repo_root).resolve()
    trusted_roots = _trusted_dependency_roots(source, root, policy)
    candidates = _scan_candidates(source, policy, trusted_roots=trusted_roots)
    if source != root:
        for rel, candidate in _scan_candidates(root, policy, trusted_roots=trusted_roots).items():
            candidates.setdefault(rel, candidate)
    ignore_paths = {}
    linked_paths = {}
    for rel, (path, category, is_dir) in candidates.items():
        if category == "dep" and (root / rel).is_symlink():
            ignore_path = _git_ignore_path(root, rel, is_dir, linked_dep=True)
            if ignore_path is not None:
                linked_paths[rel] = ignore_path
            continue
        if path == root / rel:
            # The scan has already verified this path's type and ancestry.
            if not is_dir or not os.path.lexists(path / ".git"):
                ignore_paths[rel] = os.fsencode(f"./{rel}")
            continue
        ignore_path = _git_ignore_path(root, rel, is_dir)
        if ignore_path is not None:
            ignore_paths[rel] = ignore_path
    allowed = _git_hydratable_paths(root, ignore_paths)
    if linked_paths:
        allowed.update(_ignored_linked_dependencies(root, linked_paths))
    return [(candidates[rel][0], rel, candidates[rel][1]) for rel in sorted(allowed)]


def _within_copy_budget(src: Path, metadata: os.stat_result, policy: HydrationPolicy) -> bool:
    bytes_left = policy.max_fallback_copy_bytes
    files_left = policy.max_fallback_copy_files
    if not stat.S_ISDIR(metadata.st_mode):
        return files_left >= 1 and bytes_left >= metadata.st_size

    pending = [src]
    while pending:
        with os.scandir(pending.pop()) as scan:
            for entry in scan:
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    pending.append(Path(entry.path))
                    continue
                if stat.S_ISREG(info.st_mode):
                    bytes_left -= info.st_size
                elif not stat.S_ISLNK(info.st_mode):
                    raise OSError(f"Unsupported file type: {entry.path}")
                files_left -= 1
                if bytes_left < 0 or files_left < 0:
                    return False
    return True


def _ensure_destination_parent(root: Path, dst: Path) -> None:
    # Check each descendant before mkdir, including dangling symlinks.
    if root.is_symlink():
        raise OSError(f"Destination root is a symlink: {root}")
    root.mkdir(parents=True, exist_ok=True)
    parent = root
    for part in dst.parent.relative_to(root).parts:
        parent /= part
        if parent.is_symlink():
            raise OSError(f"Destination parent is a symlink: {parent}")
        parent.mkdir(exist_ok=True)


def _copy_entry(src: Path, dst: Path, is_dir: bool) -> None:
    if not is_dir:
        dst.touch(exist_ok=False)
    try:
        if is_dir:
            shutil.copytree(src, dst, symlinks=True)
        else:
            shutil.copy2(src, dst, follow_symlinks=False)
    except FileExistsError:
        # copytree creates its destination exclusively, just like touch above.
        if not is_dir:
            _remove_partial(dst)
        raise
    except OSError:
        _remove_partial(dst)
        raise


def _is_git_ignored_in_dest(dest_root: Path, rel: str) -> bool:
    """Return True if dest_root is not a git worktree or rel is ignored as-is on disk."""
    if not os.path.lexists(dest_root / ".git"):
        return True
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    try:
        proc = subprocess.run(
            ["git", "check-ignore", "-q", "--", rel],
            cwd=dest_root, env=env, stdin=subprocess.DEVNULL, capture_output=True, check=False,
        )
    except OSError:
        return True
    return proc.returncode == 0


def _workspace_target(target: Path, roots: tuple[Path, ...], destination: Path) -> Path | None:
    for root in roots:
        if target.is_relative_to(root):
            local = destination / target.relative_to(root)
            if os.path.exists(local):
                return local
    return None


def _resolve_mirrored_symlink_target(
    entry_path: Path, src_root: Path, dest_root: Path, source_repo_root: Path,
) -> Path:
    original = Path(os.readlink(entry_path))
    try:
        target = (entry_path.parent / original).resolve()
    except (OSError, RuntimeError):
        return original
    local = _workspace_target(target, (src_root, source_repo_root), dest_root)
    if local is not None:
        return local
    return target if os.path.exists(target) else original


def _mirror_directory_with_symlinks(
    src: Path, dst: Path, *, src_root: Path, dest_root: Path, source_repo_root: Path,
    max_scope_depth: int = 1,
) -> None:
    """Create dst as a real directory whose children link into src (keeps trailing-slash .gitignore clean)."""
    dst.mkdir()
    try:
        with os.scandir(src) as scan:
            for entry in scan:
                child_dst = dst / entry.name
                entry_path = Path(entry.path)
                if entry.is_symlink():
                    target = _resolve_mirrored_symlink_target(entry_path, src_root, dest_root, source_repo_root)
                    child_dst.symlink_to(target, target_is_directory=os.path.isdir(entry_path))
                elif max_scope_depth and (entry.name.startswith("@") or entry.name == ".bin") and entry.is_dir():
                    _mirror_directory_with_symlinks(
                        entry_path, child_dst, src_root=src_root, dest_root=dest_root,
                        source_repo_root=source_repo_root, max_scope_depth=max_scope_depth - 1,
                    )
                else:
                    child_dst.symlink_to(entry_path, target_is_directory=entry.is_dir(follow_symlinks=False))
    except OSError:
        _remove_partial(dst)
        raise


def _hydrate_entry(
    src: Path,
    dst: Path,
    category: str,
    policy: HydrationPolicy,
    *,
    dest_root: Path,
    source_repo_root: Path,
    rel: str,
    trusted_roots: tuple[Path, ...] = (),
) -> tuple[str, str]:
    mode = policy.mode
    metadata = src.lstat()
    if stat.S_ISLNK(metadata.st_mode):
        resolved = _dependency_directory(src, trusted_roots=trusted_roots) if category == "dep" else None
        if resolved is None or dst.is_relative_to(resolved):
            return "skipped", "symlink_source"
        src = resolved
        metadata = src.lstat()
    is_dir = stat.S_ISDIR(metadata.st_mode)
    if not is_dir and not stat.S_ISREG(metadata.st_mode):
        raise OSError(f"Unsupported file type: {src}")

    if mode in ("cow", "auto"):
        cloned, reason = clone_entry_cow(src, dst)
        if cloned:
            return "cow", ""
        if mode == "cow" or os.path.lexists(dst) or (category == "dep" and not policy.allow_symlink_fallback):
            return "skipped", reason
    if mode == "copy" or (mode == "auto" and category != "dep"):
        if _within_copy_budget(src, metadata, policy):
            _copy_entry(src, dst, is_dir)
            return "copy", ""
        if mode == "copy" or not (is_dir and policy.allow_symlink_fallback):
            return "skipped", "over_copy_budget"
    dst.symlink_to(src, target_is_directory=is_dir)
    if mode == "auto" and is_dir and not _is_git_ignored_in_dest(dest_root, rel):
        dst.unlink()
        parts = Path(rel).parts
        src_root = src.parents[len(parts) - 1] if src.parts[-len(parts):] == parts else source_repo_root
        _mirror_directory_with_symlinks(
            src, dst, src_root=src_root, dest_root=dest_root, source_repo_root=source_repo_root,
        )
    return "symlink", ""


def _repair_dependency_link(link: Path, destination: Path, roots: tuple[Path, ...]) -> bool:
    rel = link.relative_to(destination)
    original = os.readlink(link)
    # A copied link may be stale even though its source counterpart is valid.
    candidates = [link.parent / original]
    for root in roots:
        candidates.append(root / rel)
        if not os.path.isabs(original):
            candidates.append(root / rel.parent / original)
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except (OSError, RuntimeError):
            continue
        target = _workspace_target(resolved, roots, destination) or resolved
        if not os.path.exists(target):
            continue
        # Never unlink a broken link before we have its replacement.
        with TemporaryDirectory(dir=link.parent) as temp:
            replacement = Path(temp) / "link"
            replacement.symlink_to(target, target_is_directory=target.is_dir())
            if not link.is_symlink() or os.readlink(link) != original:
                return False
            replacement.replace(link)
        return True
    return False


def _check_dependency_links(
    modules: Path, destination: Path, roots: tuple[Path, ...], repair: bool,
    broken: list[str], warnings: list[str],
) -> int:
    # Whole-directory fallbacks and linked scopes belong to the source.
    writable = repair and not destination.is_symlink() and not modules.is_symlink()
    repaired = 0
    with os.scandir(modules) as scopes:
        for scope in scopes:
            if scope.name != ".bin" and not scope.name.startswith("@"):
                continue
            if not os.path.isdir(scope.path):
                continue
            with os.scandir(scope.path) as entries:
                for entry in entries:
                    if not entry.is_symlink() or os.path.exists(entry.path):
                        continue
                    link = Path(entry.path)
                    if writable and not scope.is_symlink():
                        try:
                            if _repair_dependency_link(link, destination, roots):
                                repaired += 1
                                continue
                        except OSError as exc:
                            warnings.append(str(exc))
                    broken.append(link.relative_to(destination).as_posix())
    return repaired


def _dependency_dirs(destination: Path, hydrated: list[str]) -> set[Path]:
    directories = {destination / "node_modules"}
    directories.update(destination / rel for rel in hydrated)
    for group in (destination / "packages", destination / "apps"):
        if group.is_symlink() or not group.is_dir():
            continue
        with os.scandir(group) as entries:
            for package in entries:
                if not package.is_dir(follow_symlinks=False) or is_forbidden_hydration_path(package.name):
                    continue
                if not os.path.lexists(Path(package.path) / ".git"):
                    directories.add(Path(package.path) / "node_modules")
    return directories


def preflight_hydrated_workspace(
    dest_dir: str | Path,
    *,
    source_dir: str | Path | None = None,
    repo_root: str | Path | None = None,
    repair: bool = True,
) -> dict[str, Any]:
    """Check shallow Node installs; report relative link paths and missing command names."""
    return _preflight(Path(dest_dir).absolute(), source_dir, repo_root, repair, [], repairable_dirs=None)


def _preflight(
    destination: Path, source_dir: str | Path | None, repo_root: str | Path | None,
    repair: bool, hydrated: list[str], *, repairable_dirs: set[Path] | None = None,
) -> dict[str, Any]:
    roots = tuple(dict.fromkeys(Path(p).resolve() for p in (source_dir, repo_root) if p is not None))
    broken: list[str] = []
    missing: set[str] = set()
    warnings: list[str] = []
    repaired = 0
    root_modules = destination / "node_modules"
    try:
        directories = _dependency_dirs(destination, hydrated)
    except OSError as exc:
        warnings.append(str(exc))
        directories = {root_modules}
    for modules in sorted(directories):
        rel = modules.relative_to(destination)
        expected_bins: set[str] = set()
        can_repair = repair and (repairable_dirs is None or modules in repairable_dirs)
        try:
            if os.path.isdir(modules):
                repaired += _check_dependency_links(modules, destination, roots, can_repair, broken, warnings)
            elif not os.path.isdir(root_modules) and (modules.parent / "package.json").is_file():
                warnings.append(f"Missing dependencies: {rel.as_posix()}")
            for root in roots:
                source_bins = root / rel / ".bin"
                if source_bins.is_dir():
                    with os.scandir(source_bins) as entries:
                        expected_bins.update(entry.name for entry in entries)
            if (modules / "typescript").is_dir() or (
                (modules.parent / "tsconfig.json").is_file() and (modules.parent / "package.json").is_file()
            ):
                expected_bins.add("tsc")
            for name in sorted(expected_bins):
                binary = modules / ".bin" / name
                if not binary.is_file() and not (root_modules / ".bin" / name).is_file():
                    missing.add(name)
                    warnings.append(f"Missing executable: {binary.relative_to(destination).as_posix()}")
        except OSError as exc:
            warnings.append(f"{rel}: {exc}")
    broken.sort()
    missing.update(Path(path).name for path in broken if Path(path).parent.name == ".bin")
    warnings.extend(f"Broken symlink: {path}" for path in broken)
    return {"repaired": repaired, "broken_links": broken, "missing_bins": sorted(missing), "warnings": warnings}


def hydrate_workspace(
    source_dir: str | Path,
    dest_dir: str | Path,
    *,
    repo_root: str | Path | None = None,
    policy: HydrationPolicy | None = None,
    mode: str | None = None,
) -> HydrationResult:
    """Hydrate dest_dir from source_dir (with fallback to repo_root) according to policy."""
    started = perf_counter()
    root = Path(repo_root) if repo_root is not None else Path(source_dir)
    effective = policy if policy is not None else resolve_hydration_policy(root, mode=mode)
    if effective.mode not in HYDRATION_MODES:
        raise ValueError(f"Unsupported workspace hydration mode: {effective.mode!r} (expected one of {HYDRATION_MODES})")
    result = HydrationResult(mode=effective.mode)
    if effective.mode != "off":
        destination = Path(dest_dir).absolute()
        root = root.resolve()
        trusted_roots = _trusted_dependency_roots(Path(source_dir).resolve(), root, effective)
        for src, rel, category in discover_hydratable_paths(source_dir, root, effective):
            dst = destination / rel
            try:
                if os.path.lexists(dst):
                    strategy, reason = "skipped", "dest_exists"
                else:
                    _ensure_destination_parent(destination, dst)
                    strategy, reason = _hydrate_entry(
                        src, dst, category, effective, dest_root=destination, source_repo_root=root,
                        rel=rel, trusted_roots=trusted_roots,
                    )
            except FileExistsError:
                strategy, reason = "skipped", "dest_exists"
            except OSError as exc:
                strategy, reason = "skipped", str(exc)
                result.errors.append(f"{rel}: {exc}")
            result.items.append(HydratedItem(rel, category, strategy, str(src), reason))
        if effective.include_deps:
            hydrated = [item.rel_path for item in result.items if item.category == "dep" and item.strategy != "skipped"]
            repairable_dirs = {
                destination / item.rel_path
                for item in result.items
                if item.category == "dep" and item.strategy in ("cow", "copy")
            }
            report = _preflight(
                destination, source_dir, root, True, hydrated, repairable_dirs=repairable_dirs,
            )
            result.warnings = report["warnings"]
            result.repaired_links = report["repaired"]
    result.elapsed_ms = (perf_counter() - started) * 1000
    return result
