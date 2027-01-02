"""Research path policy, fd-anchored filesystem operations, and synchronization."""

from __future__ import annotations

from contextlib import contextmanager
import ctypes
from dataclasses import asdict, dataclass, field
import errno
import hashlib
import json
import ntpath
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import threading
from typing import Any, Iterator, Mapping, Sequence, TypeVar
import unicodedata
import uuid

try:
    import fcntl
except ImportError:  # Non-POSIX fallback
    fcntl = None

if __package__:
    from .contracts import (
        DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT,
        DEFAULT_RESEARCH_DIR,
        DEFAULT_RESEARCH_INJECT_CONTEXT,
        DEFAULT_RESEARCH_INJECT_DIRECTIVE,
        DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
        DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
        DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS,
        DEFAULT_RESEARCH_PRIVACY_CHECK,
        ENV_HFLOW_HOME,
        ENV_HFLOW_RESEARCH_CONTEXT,
        ENV_HFLOW_RESEARCH_DIR,
        FORBIDDEN_RESEARCH_ROOTS,
        RESEARCH_PRIVACY_MODES,
        ResearchPolicy,
        load_user_config,
        research_config,
    )
    from .repo_rules import match_rule_packs
else:
    from hflow.contracts import (
        DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT,
        DEFAULT_RESEARCH_DIR,
        DEFAULT_RESEARCH_INJECT_CONTEXT,
        DEFAULT_RESEARCH_INJECT_DIRECTIVE,
        DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
        DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
        DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS,
        DEFAULT_RESEARCH_PRIVACY_CHECK,
        ENV_HFLOW_HOME,
        ENV_HFLOW_RESEARCH_CONTEXT,
        ENV_HFLOW_RESEARCH_DIR,
        FORBIDDEN_RESEARCH_ROOTS,
        RESEARCH_PRIVACY_MODES,
        ResearchPolicy,
        load_user_config,
        research_config,
    )
    from hflow.repo_rules import match_rule_packs


# ---------------------------------------------------------------------------
# Public constants & exceptions
# ---------------------------------------------------------------------------

RESEARCH_CONFIG_REL = ".hflow/research.json"
INDEX_FILENAME = "INDEX.md"
SUMMARY_FILENAME = "SUMMARY.md"
INDEX_START_MARKER = "<!-- hflow-research-index:start -->"
INDEX_END_MARKER = "<!-- hflow-research-index:end -->"
WORKER_RESEARCH_PERSISTENCE_HEADER = "[项目内研究文档沉淀规范]"
RESEARCH_CONTEXT_HEADER = "[项目已有研究索引摘要]"

VALID_TOPIC_STATUSES: tuple[str, ...] = ("active", "completed", "superseded", "archived")
RESEARCH_ARTIFACT_KINDS: frozenset[str] = frozenset({
    "research",
    "investigation",
    "report",
    "design",
    "spec",
    "rfc",
    "figure",
    "diagram",
    "research_salvage",
})

MAX_RESEARCH_FILE_BYTES = 100 * 1024 * 1024  # 100 MiB (aligned with memory._MAX_ARTIFACT_BYTES)
MAX_PROMOTE_FILES = 200
MAX_PROMOTE_TOTAL_BYTES = 256 * 1024 * 1024  # 256 MiB
MAX_TEXT_READ_BYTES = 16 * 1024 * 1024       # 16 MiB
_PROMOTE_EVENT_CHUNK_SIZE = 25
_PROMOTE_EVENT_MAX_PAYLOAD_BYTES = 12 * 1024  # Safely under ledger.MAX_EVENT_PAYLOAD_BYTES (16 KiB)
_PROMOTE_EVENT_HARD_PAYLOAD_BYTES = 16 * 1024
_GIT_TIMEOUT_SECS = 10
_GIT_STRIP_ENV = frozenset({"GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX"})

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,79}$")
_DATE_PREFIX_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})-(.+)$")

_ASSETS_MEDIA_EXTS: frozenset[str] = frozenset({
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico", ".pdf",
    ".mp4", ".webm", ".mov", ".csv", ".tsv", ".json",
})
_TEXT_EXTS: frozenset[str] = frozenset({
    ".md", ".markdown", ".txt", ".rst", ".csv", ".tsv", ".json", ".yaml", ".yml",
    ".toml", ".tla", ".cfg", ".py", ".sh", ".js", ".ts", ".html", ".xml", ".svg",
    ".log", ".diff", ".patch",
})
_SENSITIVE_EXACT_NAMES: frozenset[str] = frozenset({
    ".git", ".env", ".npmrc", ".pypirc", ".netrc", "credentials", "secrets",
})
_SENSITIVE_PREFIXES: tuple[str, ...] = (".env.", "id_rsa", "id_ed25519", "id_ecdsa", "id_dsa")
_SENSITIVE_SUFFIXES: tuple[str, ...] = (
    ".pem", ".key", ".p12", ".pfx", ".jks", ".sqlite", ".sqlite3", ".db", ".db-wal", ".db-shm",
)
_IGNORED_SCRATCH_BASENAMES: frozenset[str] = frozenset({".ds_store", "thumbs.db", "__pycache__"})
_NON_RESEARCH_UI_PREFIX = "ui_"
_NON_RESEARCH_AUTO_KINDS: frozenset[str] = frozenset({"log", "patch", "diff"})

_REPO_CONFIG_KNOWN_KEYS: frozenset[str] = frozenset({
    "schema_version", "root_dir", "default_dir", "topic_slug",
    "inject_directive", "inject_context", "max_context_topics", "max_context_chars",
    "auto_index_on_closeout", "privacy_check", "preserve_race_losers",
})


class ResearchError(ValueError):
    """Base error for project-scoped research operations."""


class ResearchConfigError(ResearchError):
    """Raised when a research configuration file is malformed or invalid."""


class ResearchNotFoundError(ResearchError):
    """Raised when a requested research topic, repository, or document does not exist."""


class ResearchPathError(ResearchError):
    """Raised when a path violates containment, syntax, denylist, or symlink guards."""


class ResearchStagingCleanupError(ResearchPathError):
    """Raised when fallback exclusive link published the target but staging hardlink unlink failed."""


class ResearchConflictError(ResearchError):
    """Raised when a target topic or destination file conflicts with existing content."""


class ResearchPrivacyError(ResearchError):
    """Raised when promoted research content fails privacy/generalization checks."""

    def __init__(self, message: str, violations: Sequence[dict[str, Any]] = ()):
        super().__init__(message)
        self.violations: list[dict[str, Any]] = [dict(item) for item in violations]


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResearchRootResolution:
    """Resolved project research root with 7-level provenance and effective policy."""

    workspace_root: Path
    canonical_repo_root: Path
    research_root: Path
    relative_dir: str
    source: str  # cli | spec | env | repo_config | rule_pack | user_config | default
    effective_policy: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "workspace_root": str(self.workspace_root),
            "canonical_repo_root": str(self.canonical_repo_root),
            "research_root": str(self.research_root),
            "relative_dir": self.relative_dir,
            "source": self.source,
            "effective_policy": dict(self.effective_policy),
        }


@dataclass
class TopicRecord:
    """Normalized metadata for one topic directory under ``<research_dir>/``."""

    topic_id: str
    slug: str
    date: str
    title: str
    status: str
    summary: str
    tags: list[str]
    run_ids: list[str]
    base_sha: str
    formation: str
    documents: list[str]
    updated_at: str
    relative_path: str
    has_summary: bool
    has_frontmatter: bool
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


_FacadeValue = TypeVar("_FacadeValue")


def _facade_hook(name: str, default: _FacadeValue) -> _FacadeValue:
    """Read the current facade attribute so callers can substitute patchable globals."""
    facade = sys.modules.get(f"{__package__}.research") if __package__ else None
    if facade is None:
        facade = sys.modules.get("research")
    if facade is None:
        return default
    return facade.__dict__.get(name, default)


# ---------------------------------------------------------------------------
# Subprocess / git helpers (headless-safe: stdin=DEVNULL, bounded timeout)
# ---------------------------------------------------------------------------


def _git_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in _GIT_STRIP_ENV}
    env["GIT_OPTIONAL_LOCKS"] = "0"
    return env


def _run_git(cwd: Path, *args: str, timeout: int = _GIT_TIMEOUT_SECS) -> subprocess.CompletedProcess[str]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(cwd), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            env=_git_env(),
            timeout=timeout,
            check=False,
        )
        return subprocess.CompletedProcess(
            proc.args,
            returncode=proc.returncode,
            stdout=(proc.stdout or b"").decode("utf-8", errors="surrogateescape"),
            stderr=(proc.stderr or b"").decode("utf-8", errors="surrogateescape"),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return subprocess.CompletedProcess(
            ["git", "-C", str(cwd), *args],
            returncode=127,
            stdout="",
            stderr=str(exc),
        )


def _git_head_sha(cwd: Path) -> str:
    res = _facade_hook("_run_git", _run_git)(cwd, "rev-parse", "--verify", "HEAD")
    return res.stdout.strip() if res.returncode == 0 else ""


def _resolve_workspace_root(repo_path: str | Path) -> Path:
    raw = Path(repo_path).expanduser()
    try:
        st = os.stat(raw)
    except FileNotFoundError as exc:
        raise ResearchNotFoundError(f"Repository path does not exist: {repo_path}") from exc
    except OSError as exc:
        raise ResearchPathError(f"Cannot access repository path {repo_path}: {exc}") from exc
    resolved = raw.resolve()
    if stat.S_ISDIR(st.st_mode):
        probe = resolved
    elif stat.S_ISREG(st.st_mode):
        probe = resolved.parent
    else:
        raise ResearchPathError(f"Repository path must be a directory or file: {repo_path}")
    for ancestor in (probe, *probe.parents):
        if (ancestor / ".git").exists():
            return ancestor
    if os.environ.get("GIT_DIR"):
        top = _facade_hook("_run_git", _run_git)(probe, "rev-parse", "--show-toplevel")
        if top.returncode == 0 and top.stdout.strip():
            return Path(top.stdout.strip()).resolve()
    return probe


def _resolve_canonical_repo_root_fast(workspace_root: Path) -> Path:
    """Resolve canonical repository root for normal repos & linked worktrees without spawning git."""
    dot_git = workspace_root / ".git"
    try:
        dot_st = os.lstat(dot_git)
    except OSError:
        return workspace_root
    if stat.S_ISREG(dot_st.st_mode):
        try:
            raw_text = dot_git.read_text(encoding="utf-8", errors="surrogateescape")
        except OSError:
            return workspace_root
        if "\0" in raw_text:
            return workspace_root
        lines = raw_text.splitlines()
        first_line = lines[0].strip() if lines else ""
        if first_line.lower().startswith("gitdir:"):
            raw_gitdir = first_line.split(":", 1)[1].strip()
            if not raw_gitdir or "\0" in raw_gitdir:
                return workspace_root
            try:
                gitdir = Path(raw_gitdir)
                if not gitdir.is_absolute():
                    gitdir = (workspace_root / gitdir).resolve()
                else:
                    gitdir = gitdir.resolve()
            except (OSError, ValueError):
                return workspace_root
            commondir_file = gitdir / "commondir"
            common = gitdir
            try:
                cd_st = os.lstat(commondir_file)
                if stat.S_ISREG(cd_st.st_mode):
                    rel_common = commondir_file.read_text(encoding="utf-8", errors="surrogateescape").strip()
                    if rel_common and "\0" not in rel_common:
                        common = (gitdir / rel_common).resolve()
            except (OSError, ValueError):
                if gitdir.parent.name == "worktrees":
                    try:
                        common = gitdir.parent.parent.resolve()
                    except (OSError, ValueError):
                        pass
            return common.parent if common.name == ".git" else common
    return workspace_root


# ---------------------------------------------------------------------------
# 4-layer path containment & component-wise O_NOFOLLOW guards
# ---------------------------------------------------------------------------


def _validate_component(
    part: str,
    label: str = "path component",
    *,
    allow_literal_backslash: bool = False,
) -> str:
    forbid_bs = not (allow_literal_backslash and os.sep == "/")
    if (
        not isinstance(part, str)
        or not part
        or part in (".", "..")
        or "\0" in part
        or "/" in part
        or (forbid_bs and "\\" in part)
        or any(ord(ch) < 32 for ch in part)
    ):
        raise ResearchPathError(f"Invalid {label}: {part!r}")
    return part


def _coerce_rel_parts(
    rel_parts: Sequence[str] | str | Path,
    *,
    allow_empty: bool = False,
    allow_literal_backslash: bool = False,
) -> tuple[str, ...]:
    posix_literal_bs = allow_literal_backslash and os.sep == "/"
    if isinstance(rel_parts, (str, Path)):
        text = str(rel_parts)
        if "\0" in text or any(ord(ch) < 32 for ch in text):
            raise ResearchPathError(f"Invalid control/NUL byte in path: {text!r}")
        if posix_literal_bs:
            if text.startswith("/"):
                raise ResearchPathError(f"Absolute path is not allowed: {text!r}")
            raw_parts = [p for p in text.split("/") if p != ""]
        else:
            if text.startswith(("/", "\\")) or ntpath.splitdrive(text)[0]:
                raise ResearchPathError(f"Absolute path is not allowed: {text!r}")
            raw_parts = [p for p in text.replace("\\", "/").split("/") if p != ""]
    else:
        raw_parts = list(rel_parts)
    parts = tuple(_validate_component(part, allow_literal_backslash=allow_literal_backslash) for part in raw_parts)
    if not parts and not allow_empty:
        raise ResearchPathError("Relative path must not be empty")
    return parts


def validate_relative_research_dir(raw: str) -> str:
    """Validate and normalize a repository-relative research directory path.

    Rejects non-strings, empty/whitespace values, NUL/control bytes, absolute
    POSIX/Windows/UNC paths, ``..`` segments, ``.`` (repository root), and any
    segment in ``FORBIDDEN_RESEARCH_ROOTS``.
    """
    if not isinstance(raw, str):
        raise ResearchPathError(f"Research directory must be a string, got {type(raw).__name__}")
    text = raw.strip()
    if not text:
        raise ResearchPathError("Research directory must not be empty")
    if "\0" in text or any(ord(ch) < 32 for ch in text):
        raise ResearchPathError(f"Research directory contains invalid control or NUL characters: {raw!r}")
    if text.startswith(("/", "\\")):
        raise ResearchPathError(f"Research directory must be repo-relative, not absolute: {raw!r}")
    drive, _ = ntpath.splitdrive(text)
    if drive or text.startswith(("//", "\\\\")):
        raise ResearchPathError(f"Research directory must not include drive or UNC prefix: {raw!r}")

    parts: list[str] = []
    for segment in text.replace("\\", "/").split("/"):
        if segment in ("", "."):
            continue
        if segment == "..":
            raise ResearchPathError(f"Research directory must not contain '..': {raw!r}")
        parts.append(segment)
    if not parts:
        raise ResearchPathError(f"Research directory must not resolve to repository root '.': {raw!r}")
    normalized = "/".join(parts)
    if ntpath.splitdrive(normalized)[0] or any(ntpath.splitdrive(seg)[0] for seg in parts):
        raise ResearchPathError(f"Research directory must not include drive or UNC prefix: {raw!r}")
    for segment in parts:
        if segment.lower() in FORBIDDEN_RESEARCH_ROOTS:
            raise ResearchPathError(
                f"Research directory uses forbidden path component {segment!r}: {raw!r}"
            )
    return normalized


def _validate_topic_subpath(raw: str, *, allow_nested: bool = True, forbid_summary: bool = False) -> tuple[str, ...]:
    if not isinstance(raw, str):
        raise ResearchPathError(f"Subpath must be a string, got {type(raw).__name__}")
    text = raw.strip()
    if not text or "\0" in text or any(ord(ch) < 32 for ch in text):
        raise ResearchPathError(f"Invalid relative subpath: {raw!r}")
    if "\\" in text:
        raise ResearchPathError(
            f"Destination subpath must not contain backslash '\\\\': {raw!r} (pass --as to rename)"
        )
    if text.startswith("/") or ntpath.splitdrive(text)[0] or text.startswith("//"):
        raise ResearchPathError(f"Subpath must be relative: {raw!r}")
    parts: list[str] = []
    for seg in text.split("/"):
        if seg in ("", "."):
            continue
        if seg == "..":
            raise ResearchPathError(f"Subpath must not contain '..': {raw!r}")
        if ntpath.splitdrive(seg)[0]:
            raise ResearchPathError(f"Subpath must not include drive prefix: {raw!r}")
        if seg.lower() in FORBIDDEN_RESEARCH_ROOTS:
            raise ResearchPathError(f"Subpath contains forbidden component {seg!r}: {raw!r}")
        parts.append(seg)
    if not parts:
        raise ResearchPathError(f"Subpath must not be empty or '.': {raw!r}")
    if ntpath.splitdrive("/".join(parts))[0]:
        raise ResearchPathError(f"Subpath must not include drive prefix: {raw!r}")
    if not allow_nested and len(parts) > 1:
        raise ResearchPathError(f"Nested path is not allowed here: {raw!r}")
    if forbid_summary and parts[0].lower() == SUMMARY_FILENAME.lower():
        raise ResearchPathError(
            f"Target path must not overwrite or nest under {SUMMARY_FILENAME}: {raw!r}"
        )
    return tuple(parts)


def _validate_worktree_rel_path(raw: str) -> tuple[str, ...]:
    """Validate an explicit ``--path`` relative to a worktree without converting literal POSIX backslashes."""
    if not isinstance(raw, str):
        raise ResearchPathError(f"Worktree path must be a string, got {type(raw).__name__}")
    text = raw
    if not text or not text.strip() or "\0" in text or any(ord(ch) < 32 for ch in text):
        raise ResearchPathError(f"Invalid worktree relative path: {raw!r}")
    if os.sep != "/":
        return _validate_topic_subpath(raw, allow_nested=True, forbid_summary=False)
    if text.startswith("/") or ntpath.splitdrive(text)[0]:
        raise ResearchPathError(f"Worktree path must be relative: {raw!r}")
    parts: list[str] = []
    for seg in text.split("/"):
        if seg in ("", "."):
            continue
        if seg == "..":
            raise ResearchPathError(f"Worktree path must not contain '..': {raw!r}")
        if ntpath.splitdrive(seg)[0]:
            raise ResearchPathError(f"Worktree path must not include drive prefix: {raw!r}")
        if seg.lower() in FORBIDDEN_RESEARCH_ROOTS:
            raise ResearchPathError(f"Worktree path contains forbidden component {seg!r}: {raw!r}")
        parts.append(seg)
    if not parts:
        raise ResearchPathError(f"Worktree path must not be empty or '.': {raw!r}")
    if ntpath.splitdrive("/".join(parts))[0]:
        raise ResearchPathError(f"Worktree path must not include drive prefix: {raw!r}")
    return tuple(parts)


def _open_dir_chain_nofollow(root_resolved: Path, parts: tuple[str, ...]) -> int:
    """Open ``root_resolved/parts`` step-by-step using ``O_DIRECTORY | O_NOFOLLOW``.

    Raises ``FileNotFoundError`` if a component does not exist, or ``ResearchPathError``
    if any component is a symlink or non-directory. Caller owns the returned fd.
    """
    try:
        fd = os.open(root_resolved, os.O_RDONLY | os.O_DIRECTORY)
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise ResearchPathError(f"Root directory is not accessible: {root_resolved}: {exc}") from exc
    try:
        for idx, part in enumerate(parts):
            try:
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            except FileNotFoundError:
                raise
            except OSError as exc:
                bad = "/".join(parts[: idx + 1])
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise ResearchPathError(
                        f"Path component is a symlink or non-directory inside {root_resolved}: {bad}"
                    ) from exc
                raise ResearchPathError(f"Cannot traverse {bad} inside {root_resolved}: {exc}") from exc
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def verify_contained_dir_nofollow(root: Path | str, rel_parts: Sequence[str] | str | Path) -> Path:
    """Verify every existing component of ``rel_parts`` below ``root`` is a non-symlink directory.

    Stops cleanly at the first non-existent component (while validating all remaining
    components syntactically) and asserts the final path remains strictly within ``root``.
    """
    root_resolved = Path(root).expanduser().resolve()
    parts = _coerce_rel_parts(rel_parts, allow_empty=True)
    try:
        fd = os.open(root_resolved, os.O_RDONLY | os.O_DIRECTORY)
    except OSError as exc:
        raise ResearchPathError(f"Root directory is not accessible: {root_resolved}: {exc}") from exc
    try:
        for idx, part in enumerate(parts):
            try:
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            except FileNotFoundError:
                break
            except OSError as exc:
                bad = "/".join(parts[: idx + 1])
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise ResearchPathError(
                        f"Path component is a symlink or non-directory inside {root_resolved}: {bad}"
                    ) from exc
                raise ResearchPathError(f"Cannot traverse {bad} inside {root_resolved}: {exc}") from exc
            os.close(fd)
            fd = child
    finally:
        os.close(fd)

    target = root_resolved.joinpath(*parts) if parts else root_resolved
    if not target.resolve(strict=False).is_relative_to(root_resolved):
        raise ResearchPathError(f"Path escapes root {root_resolved}: {target}")
    return target


def mkdir_contained_nofollow(root: Path | str, rel_parts: Sequence[str] | str | Path) -> Path:
    """Create ``rel_parts`` beneath ``root`` step-by-step using ``O_DIRECTORY | O_NOFOLLOW``."""
    root_resolved = Path(root).expanduser().resolve()
    parts = _coerce_rel_parts(rel_parts, allow_empty=True)
    try:
        fd = os.open(root_resolved, os.O_RDONLY | os.O_DIRECTORY)
    except OSError as exc:
        raise ResearchPathError(f"Root directory is not accessible: {root_resolved}: {exc}") from exc
    try:
        for idx, part in enumerate(parts):
            try:
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            except FileNotFoundError:
                try:
                    os.mkdir(part, 0o755, dir_fd=fd)
                except FileExistsError:
                    pass
                except OSError as exc:
                    bad = "/".join(parts[: idx + 1])
                    raise ResearchPathError(f"Cannot create directory {bad}: {exc}") from exc
                try:
                    child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                except OSError as exc:
                    bad = "/".join(parts[: idx + 1])
                    raise ResearchPathError(
                        f"Directory component became a symlink or non-directory: {bad}: {exc}"
                    ) from exc
            except OSError as exc:
                bad = "/".join(parts[: idx + 1])
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise ResearchPathError(
                        f"Path component is a symlink or non-directory inside {root_resolved}: {bad}"
                    ) from exc
                raise ResearchPathError(f"Cannot open directory {bad}: {exc}") from exc
            os.close(fd)
            fd = child
    finally:
        os.close(fd)

    target = root_resolved.joinpath(*parts) if parts else root_resolved
    if not target.resolve(strict=False).is_relative_to(root_resolved):
        raise ResearchPathError(f"Created directory escapes root {root_resolved}: {target}")
    return target


def open_regular_contained_nofollow(
    root: Path | str,
    rel_parts: Sequence[str] | str | Path,
    *,
    allow_literal_backslash: bool = False,
) -> tuple[int, os.stat_result]:
    """Open a regular file below ``root`` with component-wise ``O_NOFOLLOW``.

    Raises ``FileNotFoundError`` when a path component does not exist, and
    ``ResearchPathError`` on symlink components, non-regular leaves, or invalid parts.
    Caller owns the returned file descriptor.
    """
    root_resolved = Path(root).expanduser().resolve()
    parts = _coerce_rel_parts(
        rel_parts, allow_empty=False, allow_literal_backslash=allow_literal_backslash,
    )
    dir_fd = _open_dir_chain_nofollow(root_resolved, parts[:-1])
    try:
        leaf = parts[-1]
        try:
            fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
        except FileNotFoundError:
            raise
        except OSError as exc:
            raise ResearchPathError(
                f"Target file is a symlink or unreadable: {'/'.join(parts)}: {exc}"
            ) from exc
    finally:
        os.close(dir_fd)

    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ResearchPathError(f"Target is not a regular file: {'/'.join(parts)}")
    except BaseException:
        os.close(fd)
        raise
    return fd, info


def read_regular_contained(
    root: Path | str,
    rel_parts: Sequence[str] | str | Path,
    *,
    max_bytes: int = MAX_TEXT_READ_BYTES,
    allow_literal_backslash: bool = False,
) -> bytes:
    """Read a contained regular file below ``root`` without following any symlinks."""
    fd, info = _facade_hook("open_regular_contained_nofollow", open_regular_contained_nofollow)(
        root, rel_parts, allow_literal_backslash=allow_literal_backslash,
    )
    try:
        if info.st_size > max_bytes:
            raise ResearchPathError(
                f"File exceeds {max_bytes} byte limit: "
                f"{'/'.join(_coerce_rel_parts(rel_parts, allow_literal_backslash=allow_literal_backslash))}"
            )
        chunks: list[bytes] = []
        total = 0
        with os.fdopen(fd, "rb", closefd=False) as stream:
            for chunk in iter(lambda: stream.read(65536), b""):
                total += len(chunk)
                if total > max_bytes:
                    raise ResearchPathError(f"File exceeded {max_bytes} byte limit during read")
                chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _lstat_contained_exists(root_resolved: Path, parts: tuple[str, ...]) -> tuple[bool, bool]:
    """Return ``(exists, is_symlink)`` for ``parts`` beneath ``root_resolved`` via ``O_NOFOLLOW`` parents."""
    try:
        dir_fd = _open_dir_chain_nofollow(root_resolved, parts[:-1])
    except FileNotFoundError:
        return False, False
    try:
        try:
            st = os.lstat(parts[-1], dir_fd=dir_fd)
        except FileNotFoundError:
            return False, False
        return True, stat.S_ISLNK(st.st_mode)
    finally:
        os.close(dir_fd)


def _walk_contained_rel_files_nofollow(
    root_resolved: Path,
    base_parts: tuple[str, ...],
    *,
    skip_hidden: bool = True,
    exclude_top_names: frozenset[str] = frozenset(),
    warnings: list[str] | None = None,
) -> list[str]:
    """Walk ``root_resolved/base_parts`` using ``dir_fd`` + ``O_NOFOLLOW``, returning relative POSIX paths."""
    try:
        start_fd = _open_dir_chain_nofollow(root_resolved, base_parts)
    except FileNotFoundError:
        return []

    found: list[str] = []

    def _recurse(dir_fd: int, rel_prefix: tuple[str, ...]) -> None:
        try:
            names = sorted(os.listdir(dir_fd))
        except OSError as exc:
            if warnings is not None:
                warnings.append(f"Could not read directory {'/'.join((*base_parts, *rel_prefix))}: {exc}")
            return
        for name in names:
            if skip_hidden and name.startswith("."):
                continue
            try:
                st = os.lstat(name, dir_fd=dir_fd)
            except OSError as exc:
                if warnings is not None:
                    warnings.append(f"Could not stat {name}: {exc}")
                continue
            rel_next = (*rel_prefix, name)
            if stat.S_ISLNK(st.st_mode):
                if warnings is not None:
                    warnings.append(f"Skipped symlink: {'/'.join(rel_next)}")
                continue
            if stat.S_ISDIR(st.st_mode):
                try:
                    sub_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
                except OSError as exc:
                    if warnings is not None:
                        warnings.append(f"Skipped unreadable directory {'/'.join(rel_next)}: {exc}")
                    continue
                try:
                    _recurse(sub_fd, rel_next)
                finally:
                    os.close(sub_fd)
            elif stat.S_ISREG(st.st_mode):
                if not rel_prefix and name in exclude_top_names:
                    continue
                found.append("/".join(rel_next))

    try:
        _recurse(start_fd, ())
    finally:
        os.close(start_fd)
    found.sort()
    return found


def _resolve_ondisk_dir_casing_nofollow(root_resolved: Path, parts: tuple[str, ...]) -> tuple[str, ...]:
    """Resolve the real on-disk casing of existing directory components on case-insensitive FS.

    Uses ``O_DIRECTORY | O_NOFOLLOW`` and only accepts a case-different directory entry
    when ``(st_dev, st_ino)`` proves it refers to the exact same directory inode as the
    configured component (so case-sensitive filesystems never alias distinct directories).
    """
    actual: list[str] = []
    try:
        cur_fd = os.open(root_resolved, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return parts
    try:
        for idx, seg in enumerate(parts):
            try:
                target_st = os.lstat(seg, dir_fd=cur_fd)
            except OSError:
                actual.extend(parts[idx:])
                break
            if not stat.S_ISDIR(target_st.st_mode):
                actual.extend(parts[idx:])
                break
            chosen = seg
            try:
                with os.scandir(cur_fd) as it:
                    entries = list(it)
            except OSError:
                entries = []
            exact = any(e.name == seg for e in entries)
            if not exact:
                seg_cf = seg.casefold()
                for entry in entries:
                    if entry.name.casefold() != seg_cf:
                        continue
                    try:
                        est = os.lstat(entry.name, dir_fd=cur_fd)
                    except OSError:
                        continue
                    if stat.S_ISDIR(est.st_mode) and (est.st_dev, est.st_ino) == (
                        target_st.st_dev,
                        target_st.st_ino,
                    ):
                        chosen = entry.name
                        break
            actual.append(chosen)
            try:
                next_fd = os.open(chosen, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=cur_fd)
            except OSError:
                actual.extend(parts[idx + 1 :])
                break
            os.close(cur_fd)
            cur_fd = next_fd
    finally:
        os.close(cur_fd)
    return tuple(actual)


def _fs_is_case_insensitive(path: Path) -> bool:
    """Empirical read-only check on the exact filesystem mount backing ``path``."""
    cur = path.resolve(strict=False)
    probe_dir = cur
    while not probe_dir.is_dir() and probe_dir.parent != probe_dir:
        probe_dir = probe_dir.parent
    try:
        dir_st = os.lstat(probe_dir)
    except OSError:
        return True
    # First inspect child entries directly inside probe_dir (guaranteed same st_dev mount).
    try:
        for name in sorted(os.listdir(probe_dir)):
            if not any("A" <= ch <= "Z" or "a" <= ch <= "z" for ch in name):
                continue
            swapped = name.swapcase()
            if swapped == name:
                continue
            try:
                st1 = os.lstat(probe_dir / name)
            except OSError:
                continue
            if st1.st_dev != dir_st.st_dev:
                continue
            try:
                st2 = os.lstat(probe_dir / swapped)
                return (st1.st_dev, st1.st_ino) == (st2.st_dev, st2.st_ino)
            except FileNotFoundError:
                return False
            except OSError:
                continue
    except OSError:
        pass
    # Fallback: check ancestor names ONLY while BOTH cand AND cand.parent stay on the exact
    # same st_dev mount (looking up cand.with_name(swapped) queries cand.parent's filesystem!).
    for cand in (probe_dir, *probe_dir.parents):
        name = cand.name
        if not name or not any("A" <= ch <= "Z" or "a" <= ch <= "z" for ch in name):
            continue
        swapped = name.swapcase()
        if swapped == name:
            continue
        try:
            parent_st = os.lstat(cand.parent)
            if parent_st.st_dev != dir_st.st_dev:
                break
            st1 = os.lstat(cand)
            if st1.st_dev != dir_st.st_dev:
                break
        except OSError:
            continue
        try:
            st2 = os.lstat(cand.with_name(swapped))
            return (st1.st_dev, st1.st_ino) == (st2.st_dev, st2.st_ino)
        except FileNotFoundError:
            return False
        except OSError:
            continue
    # Linux mount metadata fallback for empty child mountpoints: read /proc/self/mountinfo
    # and FS_IOC_GETFLAGS (FS_CASEFOLD_FL) without mutating the directory.
    if sys.platform.startswith("linux"):
        try:
            dev_key = f"{os.major(dir_st.st_dev)}:{os.minor(dir_st.st_dev)}"
            fs_type = ""
            with open("/proc/self/mountinfo", "r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    if " - " not in line:
                        continue
                    left, right = line.split(" - ", 1)
                    lfields = left.split()
                    rfields = right.split()
                    if len(lfields) >= 3 and rfields and lfields[2] == dev_key:
                        fs_type = rfields[0].strip().lower()
                        break
            if fs_type in {
                "vfat", "msdos", "exfat", "ntfs", "ntfs3", "cifs", "smb3", "smbfs",
                "hfs", "hfsplus", "apfs", "9p", "drvfs", "fuseblk", "virtiofs",
            }:
                return True
            if fs_type in {"tmpfs", "ramfs"}:
                return False
            if fs_type in {
                "ext4", "ext3", "ext2", "xfs", "btrfs", "f2fs", "zfs", "jfs", "reiserfs", "overlay",
            } and fcntl is not None:
                import struct
                fs_casefold_fl = 0x40000000
                dir_fd = os.open(str(probe_dir), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    for req, fmt in ((0x80086601, "L"), (0x80046601, "I")):
                        try:
                            buf = bytearray(struct.calcsize(fmt))
                            fcntl.ioctl(dir_fd, req, buf, True)
                            flags = struct.unpack(fmt, buf)[0]
                            return bool(flags & fs_casefold_fl)
                        except OSError:
                            continue
                finally:
                    os.close(dir_fd)
        except OSError:
            pass
    # Fail closed when case-sensitivity cannot be empirically proven (e.g., an empty child
    # mountpoint on an unrecognized/FUSE/synthetic mount, or macOS/Windows): treating the
    # mount as case-insensitive prevents partial-topic failures on case-insensitive mounts.
    return True


def _fs_rel_key(rel: str, *, ci_fs: bool) -> str:
    """Filesystem entry identity key handling macOS APFS Unicode NFD normalization and casefolding."""
    norm = unicodedata.normalize("NFD", rel) if sys.platform == "darwin" else rel
    return norm.casefold() if ci_fs else norm


# ---------------------------------------------------------------------------
# Repository and target locks
# ---------------------------------------------------------------------------


_REPO_LOCKS_GUARD = threading.Lock()
_REPO_LOCKS: dict[tuple[int, int] | str, threading.RLock] = {}
_REPO_LOCK_DEPTH = threading.local()

_CAS_LOCKS_GUARD = threading.Lock()
_CAS_LOCKS: dict[tuple[int, int], threading.Lock] = {}
_CAS_ACTIVE = threading.local()


def _is_valid_git_dir(path: Path) -> bool:
    """Return True iff ``path`` is a real non-symlink Git metadata directory (contains regular HEAD)."""
    try:
        st = os.lstat(path)
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        return False
    try:
        head_st = os.lstat(path / "HEAD")
    except OSError:
        return False
    return stat.S_ISREG(head_st.st_mode) and not stat.S_ISLNK(head_st.st_mode)


def _resolve_repo_lock_path(workspace_root: Path, eff_home: Path | None) -> Path:
    """Resolve a TMPDIR-independent, APFS-alias-invariant lockfile path for ``workspace_root``.

    Ignores ambient ``GIT_DIR`` (matching ``_run_git``, which strips ``GIT_DIR`` so Git always
    operates on the checkout's own ``.git``), resolves ``.git`` directly via filesystem traversal
    without spawning a subprocess, checks ``lstat`` before resolving so symlink targets are
    rejected, and fails closed (raises ``ResearchError``) on any malformed, NUL-containing,
    symlinked, or non-Git ``.git`` metadata.
    """
    resolved = workspace_root.expanduser().resolve()
    cur = resolved
    while True:
        dotgit = cur / ".git"
        try:
            st = os.lstat(dotgit)
        except FileNotFoundError:
            parent = cur.parent
            if parent == cur:
                break
            cur = parent
            continue
        except OSError as exc:
            raise ResearchError(f"Unable to inspect .git metadata at {dotgit}: {exc}") from exc

        if stat.S_ISDIR(st.st_mode):
            if not _is_valid_git_dir(dotgit):
                raise ResearchError(f"Invalid .git directory (missing HEAD): {dotgit}")
            return dotgit / "hflow-research.lock"
        if stat.S_ISREG(st.st_mode):
            try:
                raw_ptr = dotgit.read_text(encoding="utf-8", errors="surrogateescape")
            except OSError as exc:
                raise ResearchError(f"Unable to read .git pointer file {dotgit}: {exc}") from exc
            if "\0" in raw_ptr:
                raise ResearchError(f"Malformed .git pointer file (contains NUL byte): {dotgit}")
            first_line = raw_ptr.splitlines()[0].strip() if raw_ptr.splitlines() else ""
            if not first_line.startswith("gitdir:"):
                raise ResearchError(f"Malformed .git pointer file: {dotgit}")
            target_str = first_line[len("gitdir:") :].strip()
            if not target_str or "\0" in target_str:
                raise ResearchError(f"Invalid gitdir target in {dotgit}")
            if os.sep == "/":
                # Walk un-normalized segments BEFORE collapsing '..' so intermediate symlinks
                # (e.g. 'sym/../real-git') or non-existent traversed components are rejected
                # faithfully to POSIX/Git path resolution.
                probe_str = target_str
                if probe_str.startswith("/"):
                    if sys.platform == "darwin":
                        for alias, canonical in (
                            ("/var/", "/private/var/"),
                            ("/tmp/", "/private/tmp/"),
                            ("/etc/", "/private/etc/"),
                        ):
                            if probe_str.startswith(alias) and os.path.realpath(alias[:-1]) == canonical[:-1]:
                                probe_str = canonical + probe_str[len(alias) :]
                                break
                    walk = Path("/")
                    raw_segments = probe_str.lstrip("/").split("/")
                else:
                    walk = cur
                    raw_segments = probe_str.split("/")
                for seg in raw_segments:
                    if seg in ("", "."):
                        continue
                    if seg == "..":
                        try:
                            wst = os.lstat(walk)
                        except OSError as exc:
                            raise ResearchError(f"gitdir target is inaccessible: {target_str}: {exc}") from exc
                        if stat.S_ISLNK(wst.st_mode) or not stat.S_ISDIR(wst.st_mode):
                            raise ResearchError(f"gitdir target is not a valid non-symlink Git directory: {target_str}")
                        walk = walk.parent
                        continue
                    walk = walk / seg
                    try:
                        wst = os.lstat(walk)
                    except OSError as exc:
                        raise ResearchError(f"gitdir target is inaccessible: {target_str}: {exc}") from exc
                    if stat.S_ISLNK(wst.st_mode):
                        raise ResearchError(f"gitdir target contains symbolic link component: {target_str}")
                    if not stat.S_ISDIR(wst.st_mode):
                        raise ResearchError(f"gitdir target is not a valid non-symlink Git directory: {target_str}")
                if not _is_valid_git_dir(walk):
                    raise ResearchError(f"gitdir target is not a valid non-symlink Git directory: {walk}")
                return walk.resolve() / "hflow-research.lock"
            try:
                raw_target = Path(target_str)
                lexical_target = Path(os.path.normpath(os.path.join(str(cur), target_str))) if not raw_target.is_absolute() else Path(os.path.normpath(target_str))
            except (OSError, ValueError) as exc:
                raise ResearchError(f"Invalid gitdir target in {dotgit}: {exc}") from exc
            if not _is_valid_git_dir(lexical_target):
                raise ResearchError(f"gitdir target is not a valid non-symlink Git directory: {lexical_target}")
            return lexical_target.resolve() / "hflow-research.lock"
        raise ResearchError(f"Unsupported .git entry type (symlink/special) at {dotgit}")

    try:
        st = os.stat(resolved)
        tag = f"{st.st_dev}-{st.st_ino}"
    except OSError as exc:
        raise ResearchError(f"Unable to stat workspace root {resolved}: {exc}") from exc
    if eff_home is not None:
        base_dir = Path(eff_home).expanduser().resolve() / "locks"
    else:
        raw_env_home = os.environ.get(ENV_HFLOW_HOME)
        if isinstance(raw_env_home, str) and raw_env_home.strip() and "\0" not in raw_env_home:
            base_dir = Path(raw_env_home).expanduser().resolve() / "locks"
        else:
            base_dir = Path.home() / ".herdr" / "hflow" / "locks"
    base_dir.mkdir(parents=True, exist_ok=True)
    return base_dir / f"research-{tag}.lock"


@contextmanager
def _research_repo_lock(
    workspace_root: Path,
    *,
    eff_home: Path | None = None,
    acquire_file_lock: bool = True,
) -> Iterator[None]:
    """Serialize concurrent research promotions on the same repo across threads and processes.

    Keys the in-process lock by canonical ``(st_dev, st_ino)`` so APFS case aliases
    contend on the same lock, places the flock file inside the repository's Git dir
    (independent of ``$TMPDIR``), and fails closed if ``acquire_file_lock=True`` and
    the file lock cannot be acquired.
    """
    resolved_root = workspace_root.expanduser().resolve()
    try:
        st = os.stat(resolved_root)
        key: tuple[int, int] | str = (st.st_dev, st.st_ino)
    except OSError:
        key = str(resolved_root).casefold()
    with _REPO_LOCKS_GUARD:
        tlock = _REPO_LOCKS.get(key)
        if tlock is None:
            tlock = threading.RLock()
            _REPO_LOCKS[key] = tlock
    held_map = getattr(_REPO_LOCK_DEPTH, "held", None)
    if held_map is None:
        held_map = {}
        _REPO_LOCK_DEPTH.held = held_map
    with tlock:
        depth = held_map.get(key, 0)
        lock_fd: int | None = None
        if depth == 0 and acquire_file_lock and fcntl is not None:
            try:
                lock_path = _facade_hook("_resolve_repo_lock_path", _resolve_repo_lock_path)(resolved_root, eff_home)
                lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
            except OSError as exc:
                if lock_fd is not None:
                    try:
                        os.close(lock_fd)
                    except OSError:
                        pass
                raise ResearchError(f"Unable to acquire research promotion lock: {exc}") from exc
        held_map[key] = depth + 1
        try:
            yield
        finally:
            remaining = held_map.get(key, 1) - 1
            if remaining <= 0:
                held_map.pop(key, None)
            else:
                held_map[key] = remaining
            if lock_fd is not None:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    os.close(lock_fd)
                except OSError:
                    pass


@contextmanager
def _target_cas_lock(
    dir_fd: int,
    leaf_name: str,
    root_resolved: Path,
    *,
    eff_home: Path | None = None,
) -> Iterator[None]:
    """Strictly serialize conflict-checked swaps/rollbacks on ``dir_fd`` across ALL threads & processes.

    Locks the target directory's kernel vnode directly via ``fcntl.flock(dir_fd, LOCK_EX)`` (after
    acquiring the in-process per-directory ``threading.Lock``), making cross-process serialization
    100% independent of ``HFLOW_HOME``, ``TMPDIR``, Git vs non-Git workspaces, and APFS case
    aliases. Fails closed (raises ``ResearchError``) if the directory flock cannot be acquired,
    and rejects same-thread reentrant nested writes on the same target with ``ResearchConflictError``.
    """
    _ = eff_home
    try:
        dst = os.fstat(dir_fd)
        dir_key = (dst.st_dev, dst.st_ino)
        cas_key = (dst.st_dev, dst.st_ino, leaf_name.casefold())
    except OSError as exc:
        raise ResearchError(f"Unable to stat target directory for CAS lock ({root_resolved}/{leaf_name}): {exc}") from exc
    active_set = getattr(_CAS_ACTIVE, "keys", None)
    if active_set is None:
        active_set = set()
        _CAS_ACTIVE.keys = active_set
    if cas_key in active_set:
        raise ResearchConflictError(f"Concurrent nested update on research target: {leaf_name}")
    with _CAS_LOCKS_GUARD:
        lock = _CAS_LOCKS.get(dir_key)
        if lock is None:
            lock = threading.Lock()
            _CAS_LOCKS[dir_key] = lock
    lock.acquire()
    active_set.add(cas_key)
    flocked = False
    try:
        if fcntl is not None:
            try:
                fcntl.flock(dir_fd, fcntl.LOCK_EX)
                flocked = True
            except OSError as exc:
                raise ResearchError(
                    f"Unable to acquire cross-process directory lock for {leaf_name}: {exc}"
                ) from exc
        yield
    finally:
        if flocked and fcntl is not None:
            try:
                fcntl.flock(dir_fd, fcntl.LOCK_UN)
            except OSError:
                pass
        active_set.discard(cas_key)
        lock.release()


# ---------------------------------------------------------------------------
# Atomic publication and compare-and-swap restoration
# ---------------------------------------------------------------------------


def _probe_atomic_exchange_supported(root_resolved: Path, parent_parts: tuple[str, ...]) -> bool:
    """Verify the target filesystem supports kernel-atomic swap before mutating research files."""
    try:
        dir_fd = _open_dir_chain_nofollow(root_resolved, parent_parts)
    except (FileNotFoundError, ResearchPathError, OSError):
        return False
    probe_a: str | None = None
    probe_b: str | None = None
    open_mode = 0o000 if os.sep == "/" else 0o600
    try:
        for _ in range(16):
            ca = f".hflow-swap-probe-a-{os.getpid()}-{uuid.uuid4().hex[:10]}"
            try:
                fda = os.open(ca, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, open_mode, dir_fd=dir_fd)
                os.close(fda)
                probe_a = ca
                break
            except FileExistsError:
                continue
        for _ in range(16):
            cb = f".hflow-swap-probe-b-{os.getpid()}-{uuid.uuid4().hex[:10]}"
            try:
                fdb = os.open(cb, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, open_mode, dir_fd=dir_fd)
                os.close(fdb)
                probe_b = cb
                break
            except FileExistsError:
                continue
        if probe_a is None or probe_b is None:
            return False
        try:
            return bool(_facade_hook("_rename_swap_at", _rename_swap_at)(dir_fd, probe_a, probe_b))
        except OSError:
            return False
    finally:
        for p_name in (probe_a, probe_b):
            if p_name is not None:
                try:
                    os.unlink(p_name, dir_fd=dir_fd)
                except OSError:
                    pass
        os.close(dir_fd)


def _rename_exclusive_at(dir_fd: int, src_name: str, dst_name: str) -> bool:
    """Atomically rename ``src_name`` to ``dst_name`` inside ``dir_fd`` ONLY if ``dst_name`` does not exist.

    Uses ``renameatx_np(..., RENAME_EXCL)`` on macOS and ``renameat2(..., RENAME_NOREPLACE)`` on Linux
    so exclusive publication completes in a single atomic kernel operation with zero second hardlink
    and zero post-publish staging unlink.
    Returns ``True`` on success, raises ``FileExistsError`` on ``EEXIST``, raises ``OSError`` on
    other hard filesystem errors, and returns ``False`` only when the syscall is unavailable on
    the current platform/filesystem (caller may fall back to ``os.link``).
    """
    if os.sep != "/":
        return False
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        src_b = os.fsencode(src_name)
        dst_b = os.fsencode(dst_name)
        if sys.platform == "darwin":
            fn = getattr(libc, "renameatx_np", None)
            if fn is None:
                return False
            fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            fn.restype = ctypes.c_int
            rc = fn(dir_fd, src_b, dir_fd, dst_b, 0x00000004)  # RENAME_EXCL
        elif sys.platform.startswith("linux"):
            fn = getattr(libc, "renameat2", None)
            if fn is None:
                return False
            fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            fn.restype = ctypes.c_int
            rc = fn(dir_fd, src_b, dir_fd, dst_b, 0x00000001)  # RENAME_NOREPLACE
        else:
            return False
    except OSError:
        return False
    if rc == 0:
        return True
    err = ctypes.get_errno()
    if err == errno.EEXIST:
        raise FileExistsError(err, os.strerror(err), dst_name)
    if err in (errno.ENOSYS, errno.ENOTSUP, getattr(errno, "EOPNOTSUPP", errno.ENOTSUP), errno.EINVAL):
        return False
    raise OSError(err, os.strerror(err), dst_name)


def _rename_swap_at(dir_fd: int, src_name: str, dst_name: str) -> bool:
    """Atomically exchange ``src_name`` and ``dst_name`` inside ``dir_fd`` without destroying either inode.

    Uses ``renameatx_np(..., RENAME_SWAP)`` on macOS and ``renameat2(..., RENAME_EXCHANGE)`` on Linux
    so callers can inspect the displaced inode in private ``src_name`` after publication and restore
    it atomically if a concurrent save intervened.
    Returns ``True`` on success, raises ``FileNotFoundError`` on ``ENOENT``, raises ``OSError`` on
    hard filesystem errors, and returns ``False`` only when the syscall is unavailable.
    """
    if os.sep != "/":
        return False
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        src_b = os.fsencode(src_name)
        dst_b = os.fsencode(dst_name)
        if sys.platform == "darwin":
            fn = getattr(libc, "renameatx_np", None)
            if fn is None:
                return False
            fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            fn.restype = ctypes.c_int
            rc = fn(dir_fd, src_b, dir_fd, dst_b, 0x00000002)  # RENAME_SWAP
        elif sys.platform.startswith("linux"):
            fn = getattr(libc, "renameat2", None)
            if fn is None:
                return False
            fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            fn.restype = ctypes.c_int
            rc = fn(dir_fd, src_b, dir_fd, dst_b, 0x00000002)  # RENAME_EXCHANGE
        else:
            return False
    except OSError:
        return False
    if rc == 0:
        return True
    err = ctypes.get_errno()
    if err == errno.ENOENT:
        raise FileNotFoundError(err, os.strerror(err), dst_name)
    if err in (errno.ENOSYS, errno.ENOTSUP, getattr(errno, "EOPNOTSUPP", errno.ENOTSUP), errno.EINVAL):
        return False
    raise OSError(err, os.strerror(err), dst_name)


def _verify_fd_matches_quad_and_sha(
    dir_fd: int,
    name: str,
    expected_quad: tuple[int, int, int, int],
    expected_sha256: str,
    *,
    expected_mode: int | None = None,
) -> bool:
    """Verify a parked private entry matches ``(st_dev, st_ino, st_size, st_mtime_ns)``, mode, and SHA-256."""
    try:
        st_pre = os.lstat(name, dir_fd=dir_fd)
    except OSError:
        return False
    if not stat.S_ISREG(st_pre.st_mode):
        return False
    if (st_pre.st_dev, st_pre.st_ino, st_pre.st_size, st_pre.st_mtime_ns) != expected_quad:
        return False
    if expected_mode is not None and stat.S_IMODE(st_pre.st_mode) != stat.S_IMODE(expected_mode):
        return False
    if not expected_sha256:
        return True
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except OSError:
        return False
    try:
        st1 = os.fstat(fd)
        if not stat.S_ISREG(st1.st_mode):
            return False
        if (st1.st_dev, st1.st_ino, st1.st_size, st1.st_mtime_ns) != expected_quad:
            return False
        if expected_mode is not None and stat.S_IMODE(st1.st_mode) != stat.S_IMODE(expected_mode):
            return False
        digest = hashlib.sha256()
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            digest.update(chunk)
        if digest.hexdigest() != expected_sha256:
            return False
        st2 = os.fstat(fd)
        return (
            (st2.st_dev, st2.st_ino, st2.st_size, st2.st_mtime_ns) == expected_quad
            and st2.st_ctime_ns == st1.st_ctime_ns
            and stat.S_IMODE(st2.st_mode) == stat.S_IMODE(st1.st_mode)
        )
    except OSError:
        return False
    finally:
        os.close(fd)


def _snapshot_parked_entry(
    dir_fd: int,
    name: str,
) -> tuple[tuple[int, int, int, int], str, int] | None:
    """Capture ``((st_dev, st_ino, st_size, st_mtime_ns), sha256_or_empty, mode)`` of a parked file."""
    try:
        st = os.lstat(name, dir_fd=dir_fd)
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode):
        return None
    quad = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)
    mode = stat.S_IMODE(st.st_mode)
    sha = ""
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except OSError:
        return quad, "", mode
    try:
        st1 = os.fstat(fd)
        if not stat.S_ISREG(st1.st_mode):
            return None
        quad = (st1.st_dev, st1.st_ino, st1.st_size, st1.st_mtime_ns)
        mode = stat.S_IMODE(st1.st_mode)
        digest = hashlib.sha256()
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            digest.update(chunk)
        sha = digest.hexdigest()
    except OSError:
        sha = ""
    finally:
        os.close(fd)
    return quad, sha, mode


def _restore_displaced_after_swap(
    dir_fd: int,
    displaced_name: str,
    leaf_name: str,
    *,
    staged_quad: tuple[int, int, int, int],
    staged_sha256: str,
    staged_mode: int | None = None,
) -> None:
    """Linearizably restore the newest concurrent save to ``leaf_name`` after an unexpected swap.

    Uses ONLY kernel-atomic exchange/exclusive-rename (never destructive ``os.replace``) so any
    finite burst of concurrent external saves converges with the newest save installed at
    ``leaf_name`` and zero stranded staging files.
    """
    expected_quad = staged_quad
    expected_sha = staged_sha256
    expected_mode = staged_mode
    putting_snap = _snapshot_parked_entry(dir_fd, displaced_name)

    def _restore_onto_missing() -> None:
        try:
            moved = _facade_hook("_rename_exclusive_at", _rename_exclusive_at)(dir_fd, displaced_name, leaf_name)
            if not moved:
                os.link(displaced_name, leaf_name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                os.unlink(displaced_name, dir_fd=dir_fd)
        except FileExistsError:
            # A strictly newer external writer created leaf_name after it vanished; clean up
            # the superseded older save in displaced_name instead of stranding a staging file.
            try:
                os.unlink(displaced_name, dir_fd=dir_fd)
            except OSError:
                pass
        except OSError:
            pass

    while True:
        # Fast check: if leaf_name was already overwritten by a newer concurrent save before we
        # swap, leaf_name already holds the newer save and displaced_name holds an older save.
        try:
            live_st = os.lstat(leaf_name, dir_fd=dir_fd)
        except FileNotFoundError:
            _restore_onto_missing()
            return
        except OSError:
            return
        live_quad = (live_st.st_dev, live_st.st_ino, live_st.st_size, live_st.st_mtime_ns)
        if live_quad != expected_quad:
            try:
                os.unlink(displaced_name, dir_fd=dir_fd)
            except OSError:
                pass
            return

        try:
            swapped_back = _facade_hook("_rename_swap_at", _rename_swap_at)(dir_fd, displaced_name, leaf_name)
        except FileNotFoundError:
            _restore_onto_missing()
            return
        except OSError:
            return
        if not swapped_back:
            return

        # After swap, leaf_name holds putting_snap and displaced_name holds whatever was at leaf_name.
        if _verify_fd_matches_quad_and_sha(
            dir_fd,
            displaced_name,
            expected_quad,
            expected_sha,
        ):
            try:
                os.unlink(displaced_name, dir_fd=dir_fd)
            except OSError:
                pass
            return

        # Another concurrent save raced onto leaf_name right before this swap and is now parked in
        # displaced_name. Prepare next iteration to install that newer save back at leaf_name.
        if putting_snap is None:
            return
        expected_quad, expected_sha, expected_mode = putting_snap
        putting_snap = _snapshot_parked_entry(dir_fd, displaced_name)


def _atomic_write_contained_with_stat(
    root: Path | str,
    rel_parts: Sequence[str] | str | Path,
    data: bytes | str,
    *,
    exclusive: bool = False,
    expected_prior_stat: tuple[int, int, int, int, int] | None = None,
    expected_prior_sha256: str | None = None,
    preserve_mode: int | None = None,
    lock_home: Path | None = None,
) -> tuple[Path, tuple[int, int, int, int, int], str]:
    """Atomically write ``data`` and return ``(target, (st_dev, st_ino, st_size, st_mtime_ns, st_ctime_ns), sha256)``.

    Captures ``(st_dev, st_ino, st_size, st_mtime_ns)`` on the open staging descriptor BEFORE
    publication and records the post-publication ``st_ctime_ns`` on ``dir_fd`` only when all four
    pre-publication fields still match, so callers never mistake an intervening or in-place
    concurrent save for the generated file. Preserves existing file permissions (or ``preserve_mode``)
    and respects the active process ``umask`` for newly created files.
    When ``exclusive=True``, atomically refuses to overwrite an existing destination via
    kernel-atomic ``os.link`` (failing closed with ``ResearchPathError`` if unsupported or if
    staging-link cleanup fails) and raises ``ResearchConflictError`` if the target already exists
    or was created concurrently.
    """
    root_resolved = Path(root).expanduser().resolve()
    parts = _coerce_rel_parts(rel_parts, allow_empty=False)
    payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
    payload_sha256 = hashlib.sha256(payload).hexdigest()

    parent_parts = parts[:-1]
    leaf = parts[-1]
    parent = mkdir_contained_nofollow(root_resolved, parent_parts)
    target = parent / leaf
    if not target.resolve(strict=False).is_relative_to(root_resolved):
        raise ResearchPathError(f"Target escapes root {root_resolved}: {target}")

    dir_fd = _open_dir_chain_nofollow(root_resolved, parent_parts)
    written_stat: tuple[int, int, int, int, int] = (0, 0, 0, 0, -1)
    try:
        def _assert_leaf_safe() -> os.stat_result | None:
            try:
                st = os.lstat(leaf, dir_fd=dir_fd)
            except FileNotFoundError:
                return None
            except OSError as exc:
                raise ResearchPathError(f"Cannot stat target {'/'.join(parts)}: {exc}") from exc
            if exclusive:
                raise ResearchConflictError(f"Destination file already exists: {'/'.join(parts)}")
            if stat.S_ISLNK(st.st_mode):
                raise ResearchPathError(f"Refusing to overwrite symbolic link: {'/'.join(parts)}")
            if not stat.S_ISREG(st.st_mode):
                raise ResearchPathError(f"Refusing to overwrite non-regular file: {'/'.join(parts)}")
            return st

        existing_leaf_st = _assert_leaf_safe()
        effective_mode: int | None = (
            stat.S_IMODE(preserve_mode)
            if preserve_mode is not None
            else (stat.S_IMODE(existing_leaf_st.st_mode) if existing_leaf_st is not None else None)
        )
        # Create staging file with zero permissions on POSIX when preserving an explicit/existing
        # mode so we never transiently grant extra owner bits (e.g. for 0400/0200 files); for
        # brand-new files let os.open(0o644) obey the process umask without ever widening.
        open_mode = (0o000 if os.sep == "/" else 0o600) if effective_mode is not None else 0o644
        tmp_name: str | None = None
        tmp_fd: int | None = None
        try:
            for _ in range(16):
                candidate_name = f".hflow-research-{os.getpid()}-{uuid.uuid4().hex[:12]}"
                try:
                    tmp_fd = os.open(
                        candidate_name,
                        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                        open_mode,
                        dir_fd=dir_fd,
                    )
                    tmp_name = candidate_name
                    break
                except FileExistsError:
                    continue
            if tmp_fd is None or tmp_name is None:
                raise ResearchPathError(f"Unable to allocate staging file for {'/'.join(parts)}")

            try:
                view = memoryview(payload)
                written = 0
                while written < len(view):
                    written += os.write(tmp_fd, view[written:])
                if effective_mode is not None:
                    os.fchmod(tmp_fd, effective_mode)
                os.fsync(tmp_fd)
                fst = os.fstat(tmp_fd)
                pre_pub_quad = (fst.st_dev, fst.st_ino, fst.st_size, fst.st_mtime_ns)
                pre_pub_mode = stat.S_IMODE(fst.st_mode)
            finally:
                os.close(tmp_fd)
                tmp_fd = None

            def _publish_and_record() -> None:
                nonlocal tmp_name, written_stat
                _assert_leaf_safe()
                if exclusive:
                    # Prefer single-syscall atomic exclusive rename (renameatx_np RENAME_EXCL /
                    # renameat2 RENAME_NOREPLACE) so no second hardlink or post-publish unlink exists.
                    # Fall back to kernel os.link only when the OS/FS lacks exclusive rename, never
                    # unlinking the destination leaf by name on failure.
                    try:
                        renamed_excl = _facade_hook("_rename_exclusive_at", _rename_exclusive_at)(
                            dir_fd, tmp_name, leaf,
                        )
                    except FileExistsError as exc:
                        raise ResearchConflictError(
                            f"Destination file was created concurrently: {'/'.join(parts)}"
                        ) from exc
                    except OSError as exc:
                        raise ResearchPathError(
                            f"Cannot atomically create exclusive target {'/'.join(parts)}: {exc}"
                        ) from exc
                    if renamed_excl:
                        tmp_name = None
                    else:
                        try:
                            os.link(tmp_name, leaf, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                        except FileExistsError as exc:
                            raise ResearchConflictError(
                                f"Destination file was created concurrently: {'/'.join(parts)}"
                            ) from exc
                        except OSError as exc:
                            raise ResearchPathError(
                                f"Cannot atomically create exclusive target {'/'.join(parts)}: {exc}"
                            ) from exc
                        # Never unlink `leaf` by name once published (racy against concurrent replace).
                        # Remove staging name BEFORE reading final post-publication ctime; if removal
                        # fails, raise ResearchStagingCleanupError so callers fail closed without
                        # swallowing the error or committing an unvetted file.
                        try:
                            os.unlink(tmp_name, dir_fd=dir_fd)
                            tmp_name = None
                        except FileNotFoundError:
                            tmp_name = None
                        except OSError as exc:
                            raise ResearchStagingCleanupError(
                                f"Unable to remove temporary staging hardlink for {'/'.join(parts)}: {exc}"
                            ) from exc
                else:
                    if expected_prior_stat is not None:
                        try:
                            cur_st = os.lstat(leaf, dir_fd=dir_fd)
                        except FileNotFoundError as exc:
                            raise ResearchConflictError(
                                f"Destination file changed concurrently before replace: {'/'.join(parts)}"
                            ) from exc
                        except OSError as exc:
                            raise ResearchPathError(f"Cannot stat target {'/'.join(parts)}: {exc}") from exc
                        if (
                            cur_st.st_dev,
                            cur_st.st_ino,
                            cur_st.st_size,
                            cur_st.st_mtime_ns,
                            cur_st.st_ctime_ns,
                        ) != expected_prior_stat:
                            raise ResearchConflictError(
                                f"Destination file changed concurrently before replace: {'/'.join(parts)}"
                            )
                        # Atomically swap staging file with target so the displaced inode is preserved
                        # in private tmp_name and verified against expected quad + mode + SHA-256 before unlink.
                        try:
                            swapped = _facade_hook("_rename_swap_at", _rename_swap_at)(dir_fd, tmp_name, leaf)
                        except FileNotFoundError as exc:
                            raise ResearchConflictError(
                                f"Destination file changed concurrently before replace: {'/'.join(parts)}"
                            ) from exc
                        except OSError as exc:
                            raise ResearchPathError(
                                f"Cannot atomically swap target {'/'.join(parts)}: {exc}"
                            ) from exc
                        if swapped:
                            if not _verify_fd_matches_quad_and_sha(
                                dir_fd,
                                tmp_name,
                                expected_prior_stat[:4],
                                expected_prior_sha256 or "",
                                expected_mode=effective_mode,
                            ):
                                displaced_name = tmp_name
                                tmp_name = None
                                _restore_displaced_after_swap(
                                    dir_fd,
                                    displaced_name,
                                    leaf,
                                    staged_quad=pre_pub_quad,
                                    staged_sha256=payload_sha256,
                                    staged_mode=effective_mode,
                                )
                                raise ResearchConflictError(
                                    f"Destination file changed concurrently during atomic swap: {'/'.join(parts)}"
                                )
                            try:
                                os.unlink(tmp_name, dir_fd=dir_fd)
                            except OSError:
                                pass
                            tmp_name = None
                        else:
                            # Fail closed when kernel atomic exchange is unavailable rather than
                            # falling back to racy lstat + os.replace that can lose concurrent saves.
                            raise ResearchPathError(
                                f"Atomic exchange unavailable for conflict-checked update of {'/'.join(parts)}"
                            )
                    else:
                        os.replace(tmp_name, leaf, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                        tmp_name = None

                # Record post-publication ctime ONLY if the published entry still matches both our
                # pre-publication quad AND exact permission bits (prevents accepting a post-exchange chmod).
                try:
                    pub_st = os.lstat(leaf, dir_fd=dir_fd)
                    if (
                        (pub_st.st_dev, pub_st.st_ino, pub_st.st_size, pub_st.st_mtime_ns) == pre_pub_quad
                        and stat.S_IMODE(pub_st.st_mode) == pre_pub_mode
                    ):
                        written_stat = (*pre_pub_quad, pub_st.st_ctime_ns)
                    else:
                        written_stat = (*pre_pub_quad, -1)
                except OSError:
                    written_stat = (*pre_pub_quad, -1)

            if expected_prior_stat is not None:
                with _facade_hook("_target_cas_lock", _target_cas_lock)(
                    dir_fd, leaf, root_resolved, eff_home=lock_home,
                ):
                    _publish_and_record()
            else:
                _publish_and_record()
        finally:
            if tmp_fd is not None:
                os.close(tmp_fd)
            if tmp_name is not None:
                try:
                    os.unlink(tmp_name, dir_fd=dir_fd)
                except OSError:
                    pass
    finally:
        os.close(dir_fd)

    return target, written_stat, payload_sha256


def atomic_write_contained(
    root: Path | str,
    rel_parts: Sequence[str] | str | Path,
    data: bytes | str,
    *,
    exclusive: bool = False,
) -> Path:
    """Atomically write ``data`` to a contained regular file below ``root`` via ``dir_fd`` + ``O_NOFOLLOW``.

    When ``exclusive=True``, atomically refuses to overwrite an existing destination via
    single-syscall exclusive rename (``renameatx_np`` ``RENAME_EXCL`` / ``renameat2``
    ``RENAME_NOREPLACE``) with kernel-atomic ``os.link`` fallback (never unlinking the
    published destination by name; failing closed with ``ResearchPathError`` /
    ``ResearchStagingCleanupError`` on unsupported FS or staging cleanup errors) and raises
    ``ResearchConflictError`` if the target already exists or was created concurrently.
    """
    target, _, _ = _facade_hook("_atomic_write_contained_with_stat", _atomic_write_contained_with_stat)(
        root, rel_parts, data, exclusive=exclusive,
    )
    return target


def _is_sensitive_source_path(rel_or_name: str | Path) -> bool:
    norm = str(rel_or_name).replace("\\", "/")
    parts = [part.lower() for part in norm.split("/") if part and part != "."]
    if not parts or "\0" in norm:
        return True
    for part in parts:
        if part == "..":
            return True
        if part in _SENSITIVE_EXACT_NAMES:
            return True
        if any(part.startswith(prefix) for prefix in _SENSITIVE_PREFIXES):
            return True
        if any(part.endswith(suffix) for suffix in _SENSITIVE_SUFFIXES):
            return True
        if "secret" in part or "credential" in part:
            return True
    return False


# ---------------------------------------------------------------------------
# 7-level research root resolution
# ---------------------------------------------------------------------------


def _expand_path_with_env(raw: str, environ: Mapping[str, str]) -> Path:
    """Expand ``~`` / ``~/...`` (including ``~//...``) against ``environ['HOME']`` without trimming spaces."""
    if raw == "~" or raw.startswith("~/"):
        raw_home = environ.get("HOME")
        if isinstance(raw_home, str) and raw_home != "" and "\0" not in raw_home:
            try:
                user_home = Path(raw_home).expanduser()
            except (OSError, ValueError):
                user_home = Path.home()
        else:
            user_home = Path.home()
        if raw == "~":
            return user_home
        rel_tail = raw[2:].lstrip("/")
        return (user_home / rel_tail) if rel_tail else user_home
    return Path(raw).expanduser()


def _effective_home(home: Path | None, environ: Mapping[str, str]) -> Path | None:
    if home is not None:
        return _expand_path_with_env(str(home), environ).resolve()
    raw = environ.get(ENV_HFLOW_HOME)
    if isinstance(raw, str) and raw.strip() and "\0" not in raw:
        return _expand_path_with_env(raw, environ).resolve()
    return None


def _load_user_config_for_home(home: Path | None) -> dict[str, Any]:
    if home is None:
        return load_user_config()
    path = Path(home).expanduser().resolve() / "config.json"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def _coerce_bool_env(raw: str | None) -> bool | None:
    if raw is None:
        return None
    norm = raw.strip().lower()
    if not norm:
        return None
    if norm in ("0", "false", "no", "off"):
        return False
    if norm in ("1", "true", "yes", "on"):
        return True
    return None


def _clamp_int(value: Any, low: int, high: int, fallback: int) -> int:
    if isinstance(value, bool) or value is None:
        return fallback
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return fallback
    return max(low, min(high, parsed))


def _resolve_cli_research_dir(raw_cli: str, workspace_root: Path, *, allow_absolute: bool) -> str:
    text = raw_cli.strip()
    if not text:
        raise ResearchPathError("CLI --research-dir must not be empty")
    if "\0" in text or any(ord(ch) < 32 for ch in text):
        raise ResearchPathError(f"CLI --research-dir contains invalid control/NUL chars: {raw_cli!r}")
    is_abs = text.startswith(("/", "\\")) or bool(ntpath.splitdrive(text)[0])
    if not is_abs:
        return validate_relative_research_dir(text)
    if not allow_absolute:
        raise ResearchPathError(f"Absolute --research-dir is not allowed: {raw_cli!r}")
    if ".." in text.replace("\\", "/").split("/"):
        raise ResearchPathError(f"CLI --research-dir must not contain '..': {raw_cli!r}")

    ws_resolved = workspace_root.resolve()
    candidate = Path(text).expanduser()
    rel: Path | None = None
    if candidate.is_relative_to(ws_resolved):
        rel = candidate.relative_to(ws_resolved)
    else:
        # Walk top-down so an OS ancestor alias (e.g. /tmp -> /private/tmp) matches
        # workspace_root first, preventing an in-repo symlink-to-root from stripping itself.
        for cur in (*reversed(candidate.parents), candidate):
            try:
                if cur.resolve(strict=False) == ws_resolved:
                    rel = candidate.relative_to(cur)
                    break
            except (OSError, ValueError):
                continue
    if rel is None:
        raise ResearchPathError(
            f"CLI --research-dir escapes workspace root {ws_resolved}: {raw_cli!r}"
        )
    rel_str = validate_relative_research_dir(rel.as_posix())
    verify_contained_dir_nofollow(ws_resolved, tuple(rel_str.split("/")))
    return rel_str


def _read_repo_research_config(
    workspace_root: Path,
    *,
    strict_config: bool,
    warnings: list[str],
) -> dict[str, Any]:
    try:
        raw_bytes = _facade_hook("read_regular_contained", read_regular_contained)(
            workspace_root,
            tuple(RESEARCH_CONFIG_REL.split("/")),
            max_bytes=1024 * 1024,
        )
    except FileNotFoundError:
        return {}
    except ResearchPathError:
        raise

    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        if strict_config:
            raise ResearchConfigError(f"Invalid JSON in {RESEARCH_CONFIG_REL}: {exc}") from exc
        warnings.append(f"Ignored malformed {RESEARCH_CONFIG_REL}: {exc}")
        return {}

    if not isinstance(parsed, dict):
        if strict_config:
            raise ResearchConfigError(f"{RESEARCH_CONFIG_REL} must contain a JSON object")
        warnings.append(f"Ignored non-object {RESEARCH_CONFIG_REL}")
        return {}

    unknown = sorted(set(parsed.keys()) - _REPO_CONFIG_KNOWN_KEYS)
    if unknown:
        warnings.append(f"Unknown keys in {RESEARCH_CONFIG_REL}: {', '.join(unknown)}")
    return parsed


def _apply_policy_layer(
    policy: dict[str, Any],
    raw: Mapping[str, Any],
    *,
    strict_paths: bool,
    strict_slug: bool = False,
) -> str:
    """Merge non-empty policy fields from one config layer; return validated root_dir or ''."""
    for key, alt in (
        ("inject_directive", "injectDirective"),
        ("inject_context", "injectContext"),
        ("auto_index_on_closeout", "autoIndexOnCloseout"),
        ("preserve_race_losers", "preserveRaceLosers"),
    ):
        val = raw.get(key, raw.get(alt))
        if isinstance(val, bool):
            policy[key] = val

    raw_topics = raw.get("max_context_topics", raw.get("maxContextTopics"))
    if raw_topics is not None and not isinstance(raw_topics, bool):
        policy["max_context_topics"] = _clamp_int(
            raw_topics, 0, 50, policy["max_context_topics"],
        )

    raw_chars = raw.get("max_context_chars", raw.get("maxContextChars"))
    if raw_chars is not None and not isinstance(raw_chars, bool):
        policy["max_context_chars"] = _clamp_int(
            raw_chars, 0, 8000, policy["max_context_chars"],
        )

    raw_privacy = raw.get("privacy_check", raw.get("privacyCheck"))
    if isinstance(raw_privacy, str) and raw_privacy.strip():
        norm_p = raw_privacy.strip().lower()
        if norm_p in RESEARCH_PRIVACY_MODES:
            policy["privacy_check"] = norm_p

    raw_slug = raw.get("topic_slug", raw.get("topicSlug"))
    if isinstance(raw_slug, str) and raw_slug.strip():
        try:
            policy["topic_slug"] = validate_topic_slug_hint(raw_slug)
        except ResearchPathError as exc:
            if strict_slug:
                raise ResearchConfigError(f"Invalid research.topic_slug {raw_slug!r}: {exc}") from exc
            policy["topic_slug"] = ""

    found_dir = ""
    for dir_key in ("root_dir", "default_dir", "research_dir", "rootDir", "defaultDir", "researchDir"):
        if dir_key not in raw:
            continue
        raw_dir = raw.get(dir_key)
        if raw_dir is None:
            continue
        if not isinstance(raw_dir, str):
            if strict_paths:
                raise ResearchPathError(f"Research {dir_key} must be a string, got {type(raw_dir).__name__}")
            continue
        if raw_dir.strip():
            found_dir = validate_relative_research_dir(raw_dir)
            break

    return found_dir


_SAFE_TOPIC_SLUG_HINT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def validate_topic_slug_hint(raw: str) -> str:
    """Validate an optional ``research.topic_slug`` hint as a single contained directory segment."""
    if not isinstance(raw, str):
        raise ResearchPathError(f"Topic slug must be a string, got {type(raw).__name__}")
    text = raw.strip()
    if not text:
        return ""
    if (
        not _SAFE_TOPIC_SLUG_HINT_RE.fullmatch(text)
        or ".." in text
        or text.lower() in FORBIDDEN_RESEARCH_ROOTS
    ):
        raise ResearchPathError(f"Invalid topic_slug (must be a single safe directory name): {raw!r}")
    return text


_HOST_CLI_HOME_MARKERS: tuple[str, ...] = (
    ".codex", ".grok", ".cursor", ".claude", ".gemini", ".omp",
)
_HOST_CLI_HOME_ENV_VARS: tuple[str, ...] = (
    "CODEX_HOME",
    "GROK_HOME",
    "GROK_CONFIG_DIR",
    "CURSOR_CONFIG_DIR",
    "CURSOR_HOME",
    "CLAUDE_CONFIG_DIR",
    "CLAUDE_HOME",
    "GEMINI_HOME",
    "GEMINI_CLI_HOME",
    "OMP_HOME",
    "OMP_CONFIG_DIR",
    "OMP_CODING_AGENT_DIR",
)


def _paths_overlap_fs(a: Path, b: Path) -> bool:
    """Return True if ``a`` and ``b`` are equal or nested, honoring APFS/Windows case-insensitivity and live inodes."""
    if a == b or a.is_relative_to(b) or b.is_relative_to(a):
        return True
    if sys.platform in ("darwin", "win32"):
        a_parts = tuple(p.casefold() for p in a.parts)
        b_parts = tuple(p.casefold() for p in b.parts)
        n = min(len(a_parts), len(b_parts))
        if n > 0 and a_parts[:n] == b_parts[:n]:
            return True

    def _existing_ancestor_inodes(p: Path) -> set[tuple[int, int]]:
        inodes: set[tuple[int, int]] = set()
        cur = p
        while True:
            if cur == Path(cur.anchor):
                break
            try:
                st = os.stat(cur)
                inodes.add((st.st_dev, st.st_ino))
            except OSError:
                pass
            if cur.parent == cur:
                break
            cur = cur.parent
        return inodes

    try:
        st_b = os.stat(b)
        if (st_b.st_dev, st_b.st_ino) in _existing_ancestor_inodes(a):
            return True
    except OSError:
        pass
    try:
        st_a = os.stat(a)
        if (st_a.st_dev, st_a.st_ino) in _existing_ancestor_inodes(b):
            return True
    except OSError:
        pass
    return False


def _assert_not_host_cli_home(
    research_root: Path,
    environ: Mapping[str, str],
    *,
    eff_home: Path | None = None,
) -> None:
    """Reject any research root overlapping a host coding-CLI home or config directory.

    Preserves significant leading/trailing spaces in POSIX environment paths (never calling
    ``.strip()`` on non-empty values) and unions built-in CLI home env vars with any custom
    executor-manifest ``isolation.home_env`` overrides via ``shadow_sandbox``.
    """
    resolved_target = research_root.resolve(strict=False)
    candidates: list[tuple[str, Path]] = []

    raw_home = environ.get("HOME")
    if isinstance(raw_home, str) and raw_home != "" and "\0" not in raw_home:
        try:
            user_home = Path(raw_home).expanduser().resolve(strict=False)
        except (OSError, ValueError):
            user_home = Path.home().resolve(strict=False)
    else:
        user_home = Path.home().resolve(strict=False)
    for marker in _HOST_CLI_HOME_MARKERS:
        candidates.append((f"~/{marker}", (user_home / marker).resolve(strict=False)))

    env_keys: list[str] = list(_HOST_CLI_HOME_ENV_VARS)
    try:
        if __package__:
            from . import shadow_sandbox
        else:
            from hflow import shadow_sandbox

        for extra_var in shadow_sandbox._protected_home_env_vars(hflow_home=eff_home):
            if extra_var not in env_keys:
                env_keys.append(extra_var)
    except Exception:
        pass

    for env_key in env_keys:
        raw_val = environ.get(env_key)
        if not isinstance(raw_val, str) or raw_val == "" or "\0" in raw_val:
            continue
        try:
            cand = _expand_path_with_env(raw_val, environ).resolve(strict=False)
        except (OSError, ValueError):
            continue
        candidates.append((env_key, cand))

    for label, cli_home in candidates:
        if _paths_overlap_fs(resolved_target, cli_home):
            raise ResearchPathError(
                f"Research directory must not overlap host coding-CLI home ({label}={cli_home}): {resolved_target}"
            )


def resolve_research_root(
    repo_path: str | Path,
    *,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
    allow_absolute_cli: bool = True,
    strict_config: bool = False,
) -> ResearchRootResolution:
    """Resolve the project research root using the 7-level precedence chain.

    Precedence (highest -> lowest):
    1. ``cli`` (``--research-dir``)
    2. ``spec`` (``ExecutionSpec.research.root_dir``)
    3. ``env`` (``HFLOW_RESEARCH_DIR``)
    4. ``repo_config`` (``<workspace_root>/.hflow/research.json``)
    5. ``rule_pack`` (``$HFLOW_HOME/rules/<pack>/rule.json``)
    6. ``user_config`` (``$HFLOW_HOME/config.json``)
    7. ``default`` (``docs/research``)
    """
    workspace_root = _resolve_workspace_root(repo_path)
    environ = os.environ if env is None else env
    eff_home = _effective_home(home, environ)
    warnings: list[str] = []
    canonical_repo_root = _resolve_canonical_repo_root_fast(workspace_root)

    # Layer 7: Built-in default
    relative_dir = DEFAULT_RESEARCH_DIR
    source = "default"
    effective_policy: dict[str, Any] = {
        "default_dir": DEFAULT_RESEARCH_DIR,
        "root_dir": DEFAULT_RESEARCH_DIR,
        "topic_slug": "",
        "inject_directive": DEFAULT_RESEARCH_INJECT_DIRECTIVE,
        "inject_context": DEFAULT_RESEARCH_INJECT_CONTEXT,
        "max_context_topics": DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
        "max_context_chars": DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
        "auto_index_on_closeout": DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT,
        "privacy_check": DEFAULT_RESEARCH_PRIVACY_CHECK,
        "preserve_race_losers": DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS,
    }

    # Layer 6: Machine user config ($HFLOW_HOME/config.json)
    deferred_user_dir_error: ResearchPathError | None = None
    user_cfg = _load_user_config_for_home(eff_home)
    raw_user_research = user_cfg.get("research")
    if isinstance(raw_user_research, dict):
        validated_cfg = research_config(user_cfg)
        for key in (
            "inject_directive", "inject_context", "max_context_topics", "max_context_chars",
            "auto_index_on_closeout", "privacy_check", "preserve_race_losers",
        ):
            effective_policy[key] = validated_cfg[key]
        try:
            user_dir = _apply_policy_layer(
                effective_policy, raw_user_research, strict_paths=True, strict_slug=strict_config,
            )
        except ResearchPathError as exc:
            # Defer invalid machine-wide default_dir so explicit higher-precedence overrides
            # (e.g. CLI --research-dir) still work; fail closed below if nothing overrides it.
            deferred_user_dir_error = exc
            user_dir = ""
        if user_dir:
            relative_dir = user_dir
            source = "user_config"

    # Layer 5: Local repo rule pack ($HFLOW_HOME/rules/<pack>/rule.json)
    spec_obj = getattr(spec_policy, "research", spec_policy)
    try:
        matched_ident, matched_packs = match_rule_packs(workspace_root, home=eff_home)
        if matched_packs:
            canonical_repo_root = Path(matched_ident.canonical_root).resolve()
    except ValueError as exc:
        if strict_config:
            raise ResearchConfigError(f"Failed loading repo rule packs: {exc}") from exc
        warnings.append(f"Skipped rule packs due to error: {exc}")
        matched_packs = []

    pack_research_by_id: dict[str, dict[str, Any]] = {}
    rule_dir_chosen = ""
    # matched_packs is sorted highest-priority first; apply reversed so higher-priority packs win every field.
    for pack in reversed(matched_packs):
        if not pack.research:
            continue
        pack_research_by_id[pack.pack_id] = dict(pack.research)
        pack_dir = _apply_policy_layer(
            effective_policy, pack.research, strict_paths=True, strict_slug=strict_config,
        )
        effective_policy["source_pack"] = pack.pack_id
        if pack_dir:
            rule_dir_chosen = pack_dir
    # If spec_policy was pre-enriched from a rule pack not present under eff_home, apply only
    # its pack-inherited (non-explicit) fields at Layer 5 so Layers 4/3/2/1 keep exact precedence.
    if isinstance(spec_obj, ResearchPolicy) and spec_obj.source_pack and spec_obj.source_pack not in pack_research_by_id:
        spec_explicit = spec_obj.explicit_fields()
        inherited_pack_map = {
            key: val
            for key, val in spec_obj.to_dict().items()
            if key not in ("_explicit_fields", "source_pack")
            and key not in spec_explicit
            and val is not None
            and val != ""
        }
        if inherited_pack_map:
            pack_dir = _apply_policy_layer(
                effective_policy, inherited_pack_map, strict_paths=True, strict_slug=strict_config,
            )
            effective_policy.setdefault("source_pack", spec_obj.source_pack)
            if pack_dir and not rule_dir_chosen:
                rule_dir_chosen = pack_dir
    elif (
        isinstance(spec_obj, Mapping)
        and isinstance(spec_obj.get("source_pack"), str)
        and spec_obj.get("source_pack")
        and spec_obj.get("source_pack") not in pack_research_by_id
    ):
        raw_explicit = spec_obj.get("_explicit_fields")
        spec_explicit_keys = (
            {str(k) for k in raw_explicit if str(k)}
            if isinstance(raw_explicit, (list, tuple, set, frozenset))
            else set()
        )
        inherited_pack_map = {
            key: val
            for key, val in spec_obj.items()
            if key not in ("_explicit_fields", "source_pack")
            and key not in spec_explicit_keys
            and val is not None
            and val != ""
        }
        if inherited_pack_map:
            pack_dir = _apply_policy_layer(
                effective_policy, inherited_pack_map, strict_paths=True, strict_slug=strict_config,
            )
            effective_policy.setdefault("source_pack", str(spec_obj["source_pack"]))
            if pack_dir and not rule_dir_chosen:
                rule_dir_chosen = pack_dir
    if rule_dir_chosen:
        relative_dir = rule_dir_chosen
        source = "rule_pack"

    # Layer 4: Project repo config (<workspace_root>/.hflow/research.json)
    repo_cfg = _read_repo_research_config(workspace_root, strict_config=strict_config, warnings=warnings)
    if repo_cfg:
        repo_dir = _apply_policy_layer(
            effective_policy, repo_cfg, strict_paths=True, strict_slug=strict_config,
        )
        if repo_dir:
            relative_dir = repo_dir
            source = "repo_config"

    # Layer 3: Environment variable (HFLOW_RESEARCH_DIR)
    raw_env_dir = environ.get(ENV_HFLOW_RESEARCH_DIR)
    if raw_env_dir is not None and raw_env_dir.strip():
        relative_dir = validate_relative_research_dir(raw_env_dir)
        source = "env"

    # Layer 2: ExecutionSpec.research / ResearchPolicy (spec-explicit fields ONLY)
    spec_map: dict[str, Any] = {}
    if isinstance(spec_obj, ResearchPolicy):
        explicit = spec_obj.explicit_fields()
        spec_dict = spec_obj.to_dict()
        if explicit:
            for key in explicit:
                if key in ("_explicit_fields", "source_pack"):
                    continue
                val = spec_dict.get(key)
                if val is None or val == "":
                    continue
                spec_map[key] = val
        elif not spec_obj.source_pack and not spec_obj.is_default():
            for key, val in spec_dict.items():
                if key in ("_explicit_fields", "source_pack"):
                    continue
                if val is None or val == "":
                    continue
                spec_map[key] = val
    elif isinstance(spec_obj, Mapping):
        raw_explicit = spec_obj.get("_explicit_fields")
        if isinstance(raw_explicit, (list, tuple, set, frozenset)):
            allowed_keys = {str(k) for k in raw_explicit if str(k)}
            for key in allowed_keys:
                if key in ("_explicit_fields", "source_pack"):
                    continue
                val = spec_obj.get(key)
                if val is None or val == "":
                    continue
                spec_map[key] = val
        elif not spec_obj.get("source_pack"):
            spec_map = {
                k: v for k, v in spec_obj.items()
                if k not in ("_explicit_fields", "source_pack") and v is not None and v != ""
            }
    if spec_map:
        spec_dir = _apply_policy_layer(
            effective_policy, spec_map, strict_paths=True, strict_slug=strict_config,
        )
        if spec_dir:
            relative_dir = spec_dir
            source = "spec"

    # Layer 1: CLI --research-dir
    if cli_research_dir is not None and str(cli_research_dir).strip():
        relative_dir = _resolve_cli_research_dir(
            str(cli_research_dir), workspace_root, allow_absolute=allow_absolute_cli,
        )
        source = "cli"

    if deferred_user_dir_error is not None and source in ("default", "user_config"):
        raise deferred_user_dir_error

    # HFLOW_RESEARCH_CONTEXT overrides inject_context at highest precedence
    env_ctx = _coerce_bool_env(environ.get(ENV_HFLOW_RESEARCH_CONTEXT))
    if env_ctx is not None:
        effective_policy["inject_context"] = env_ctx

    effective_policy["root_dir"] = relative_dir
    effective_policy["default_dir"] = relative_dir
    if warnings:
        effective_policy["warnings"] = warnings

    research_root = verify_contained_dir_nofollow(workspace_root, tuple(relative_dir.split("/")))
    _assert_not_host_cli_home(research_root, environ, eff_home=eff_home)
    return ResearchRootResolution(
        workspace_root=workspace_root,
        canonical_repo_root=canonical_repo_root,
        research_root=research_root,
        relative_dir=relative_dir,
        source=source,
        effective_policy=effective_policy,
    )


# ---------------------------------------------------------------------------
# Research ledger events
# ---------------------------------------------------------------------------


def _emit_research_event(
    ledger: Any,
    run_id: str,
    event_type: str,
    payload: dict[str, Any],
    *,
    task_id: str = "",
    attempt_id: str = "",
    subject_sha: str = "",
    home: Path | None = None,
    reject_truncated: bool = False,
) -> str:
    if not run_id:
        return ""
    target_ledger = ledger
    if target_ledger is None or getattr(target_ledger, "_read_only", False):
        db_path = (Path(home).expanduser().resolve() / "ledger.db") if home is not None else None
        runs_root = None
        if target_ledger is not None:
            if getattr(target_ledger, "db_path", None):
                db_path = Path(target_ledger.db_path)
            if getattr(target_ledger, "runs_root", None):
                runs_root = Path(target_ledger.runs_root)
        if __package__:
            from . import ledger as ledger_mod
        else:
            from hflow import ledger as ledger_mod

        resolved_db = db_path if db_path is not None else ledger_mod.default_ledger_path()
        if not resolved_db.is_file():
            return ""
        target_ledger = ledger_mod.Ledger(db_path=resolved_db, runs_root=runs_root, read_only=False)
    try:
        if target_ledger.get_run(run_id) is None:
            return ""
        evt = target_ledger.append_event(
            run_id,
            event_type,
            "coordinator",
            task_id=task_id,
            attempt_id=attempt_id,
            subject_sha=subject_sha,
            payload=payload,
        )
    except Exception:
        if reject_truncated:
            raise
        return ""
    stored_payload = getattr(evt, "payload", None)
    if reject_truncated and isinstance(stored_payload, dict) and stored_payload.get("truncated"):
        raise ResearchError(
            f"Ledger truncated {event_type} payload for run {run_id}; refusing to lose promoted destination tracking"
        )
    return str(getattr(evt, "event_id", "") or "")

# ---------------------------------------------------------------------------
# Git worktree file discovery shared by promotion and lifecycle
# ---------------------------------------------------------------------------


def _worktree_is_case_insensitive(wt: Path) -> bool:
    """Return True when ``wt`` resides on a case-insensitive filesystem (e.g. APFS/HFS+)."""
    cfg = _facade_hook("_run_git", _run_git)(wt, "config", "--bool", "--get", "core.ignorecase")
    if cfg.returncode == 0 and cfg.stdout.strip().lower() == "true":
        return True
    try:
        os.stat(wt)
        for entry in os.scandir(wt):
            flipped = entry.name.swapcase()
            if flipped == entry.name:
                continue
            try:
                est = os.lstat(entry.path)
                fst = os.lstat(wt / flipped)
                if (est.st_dev, est.st_ino) == (fst.st_dev, fst.st_ino):
                    return True
            except OSError:
                continue
            break
    except OSError:
        pass
    return False


def _dedupe_worktree_rel_paths(wt: Path, rel_paths: list[str], *, preferred_prefix: str = "") -> list[str]:
    """Deduplicate paths pointing to the same physical inode on case-insensitive volumes."""
    unique_sorted = sorted(set(rel_paths))
    if len(unique_sorted) <= 1:
        return unique_sorted
    # Prefer canonical on-disk spelling first when two aliases refer to the same physical inode.
    ordered = sorted(
        unique_sorted,
        key=lambda p: (0 if (preferred_prefix and p.startswith(preferred_prefix)) else 1, p),
    )
    out: list[str] = []
    seen_inodes: set[tuple[int, int]] = set()
    for rel in ordered:
        try:
            st = os.lstat(wt.joinpath(*rel.split("/")))
            inode_key = (st.st_dev, st.st_ino)
        except OSError:
            out.append(rel)
            continue
        if inode_key in seen_inodes:
            continue
        seen_inodes.add(inode_key)
        out.append(rel)
    return sorted(out)


def _discover_worktree_research(
    worktree_path: str | Path,
    *,
    research_dir: str = "",
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Read the Git and filesystem state shared by promotion and lifecycle operations."""
    raw_wt = Path(worktree_path).expanduser()
    if raw_wt.is_symlink():
        raise ResearchPathError(f"Worktree path must not be a symbolic link: {worktree_path}")
    wt = raw_wt.resolve()

    if research_dir and research_dir.strip():
        rel_dir = validate_relative_research_dir(research_dir)
    else:
        try:
            rel_dir = resolve_research_root(wt, home=home, env=env, strict_config=False).relative_dir
        except ResearchError:
            rel_dir = DEFAULT_RESEARCH_DIR

    empty: dict[str, Any] = {
        "worktree_path": str(wt),
        "research_dir": rel_dir,
        "base_sha": base_sha,
        "exists": wt.is_dir(),
        "committed_new": [],
        "dirty_tracked": [],
        "untracked": [],
        "ignored": [],
        "all_files": [],
        "has_research": False,
        "has_uncommitted_research": False,
    }
    if not wt.is_dir():
        return empty

    rel_dir_parts = tuple(rel_dir.split("/"))
    verify_contained_dir_nofollow(wt, rel_dir_parts)
    ondisk_parts = _resolve_ondisk_dir_casing_nofollow(wt, rel_dir_parts)
    ondisk_rel_dir = "/".join(ondisk_parts)
    ondisk_prefix = f"{ondisk_rel_dir}/"

    # Resolve canonical inode of the on-disk research directory (when it exists) so we can
    # match any third Git-tracked spelling (e.g. DOCS/RESEARCH vs Docs/Research vs docs/research)
    # on case-insensitive volumes without ever aliasing distinct directories on case-sensitive FS.
    ondisk_dir_inode: tuple[int, int] | None = None
    try:
        st_root = os.lstat(wt.joinpath(*ondisk_parts))
        if stat.S_ISDIR(st_root.st_mode):
            ondisk_dir_inode = (st_root.st_dev, st_root.st_ino)
    except OSError:
        ondisk_dir_inode = None

    rel_dir_cf = rel_dir.casefold()
    n_parts = len(rel_dir_parts)
    ci_fs: bool | None = None

    def _is_alias_dir_prefix(cand_dir: str) -> bool:
        nonlocal ci_fs
        if cand_dir == rel_dir or cand_dir == ondisk_rel_dir:
            return True
        if cand_dir.casefold() != rel_dir_cf:
            return False
        if ondisk_dir_inode is not None:
            try:
                cst = os.lstat(wt.joinpath(*cand_dir.split("/")))
                return stat.S_ISDIR(cst.st_mode) and (cst.st_dev, cst.st_ino) == ondisk_dir_inode
            except OSError:
                return False
        if ci_fs is None:
            ci_fs = _worktree_is_case_insensitive(wt)
        return ci_fs

    query_dirs: list[str] = list(dict.fromkeys([ondisk_rel_dir, rel_dir]))

    # Discover any distinct Git-tracked index spellings that alias the same research root inode.
    ls_res = _facade_hook("_run_git", _run_git)(wt, "ls-files", "-z")
    if ls_res.returncode == 0 and ls_res.stdout:
        seen_prefixes: set[str] = set(query_dirs)
        for item in ls_res.stdout.split("\0"):
            rel_item = item.lstrip("/")
            if not rel_item:
                continue
            segs = rel_item.split("/")
            if len(segs) <= n_parts:
                continue
            cand_dir = "/".join(segs[:n_parts])
            if cand_dir in seen_prefixes:
                continue
            if _is_alias_dir_prefix(cand_dir):
                seen_prefixes.add(cand_dir)
                query_dirs.append(cand_dir)

    match_dirs = set(query_dirs)
    match_prefixes = tuple(f"{d}/" for d in query_dirs)

    def _under_research_root(path_rel: str) -> bool:
        return path_rel in match_dirs or any(path_rel.startswith(p) for p in match_prefixes)

    committed_new: list[str] = []
    dirty_tracked: list[str] = []
    untracked: list[str] = []
    ignored: list[str] = []

    status_res = _facade_hook("_run_git", _run_git)(
        wt,
        "--literal-pathspecs",
        "--no-optional-locks",
        "status",
        "--porcelain=v1",
        "-z",
        "--no-renames",
        "--untracked-files=all",
        "--ignored=matching",
        "--",
        *query_dirs,
    )
    if status_res.returncode == 0:
        walked_ondisk_root = False
        for entry in status_res.stdout.split("\0"):
            if len(entry) < 4:
                continue
            code = entry[:2]
            rel = entry[3:].lstrip("/")
            if rel.endswith("/"):
                stripped = rel.rstrip("/")
                if code == "!!":
                    if _under_research_root(stripped):
                        dir_parts = tuple(p for p in stripped.split("/") if p)
                        try:
                            for sub in _facade_hook("_walk_contained_rel_files_nofollow", _walk_contained_rel_files_nofollow)(wt, dir_parts, skip_hidden=False):
                                ignored.append(f"{stripped}/{sub}")
                        except ResearchPathError:
                            pass
                    else:
                        # An ancestor directory of the research root is ignored (e.g. '/Docs/').
                        # Walk only the single canonical on-disk research root once so case aliases
                        # never duplicate physical files.
                        anc_prefix = f"{stripped}/"
                        if not walked_ondisk_root and any(d.startswith(anc_prefix) for d in query_dirs):
                            walked_ondisk_root = True
                            try:
                                for sub in _facade_hook("_walk_contained_rel_files_nofollow", _walk_contained_rel_files_nofollow)(wt, ondisk_parts, skip_hidden=False):
                                    ignored.append(f"{ondisk_rel_dir}/{sub}")
                            except ResearchPathError:
                                pass
                continue
            if not _under_research_root(rel):
                continue
            if code == "!!":
                ignored.append(rel)
            elif code == "??":
                untracked.append(rel)
            else:
                dirty_tracked.append(rel)
    else:
        for sub in _facade_hook("_walk_contained_rel_files_nofollow", _walk_contained_rel_files_nofollow)(wt, ondisk_parts, skip_hidden=True):
            untracked.append(f"{ondisk_rel_dir}/{sub}")

    clean_base = base_sha.strip()
    if clean_base and not clean_base.startswith("-"):
        # Query without pathspec filtering and match in Python against literal & inode-verified
        # case-alias prefixes so committed files whose tracked spelling differs from both
        # configured and on-disk spellings on APFS are never missed.
        diff_res = _facade_hook("_run_git", _run_git)(
            wt,
            "diff",
            "--name-only",
            "-z",
            "--diff-filter=ACMRT",
            f"{clean_base}..HEAD",
        )
        if diff_res.returncode == 0 and diff_res.stdout:
            for item in diff_res.stdout.split("\0"):
                rel = item.lstrip("/")
                if not rel:
                    continue
                if any(rel.startswith(p) for p in match_prefixes):
                    committed_new.append(rel)
                    continue
                segs = rel.split("/")
                if len(segs) > n_parts and _is_alias_dir_prefix("/".join(segs[:n_parts])):
                    committed_new.append(rel)

    committed_new = _dedupe_worktree_rel_paths(wt, committed_new, preferred_prefix=ondisk_prefix)
    dirty_tracked = _dedupe_worktree_rel_paths(wt, dirty_tracked, preferred_prefix=ondisk_prefix)
    untracked = _dedupe_worktree_rel_paths(wt, untracked, preferred_prefix=ondisk_prefix)
    ignored = _dedupe_worktree_rel_paths(wt, ignored, preferred_prefix=ondisk_prefix)
    all_files = _dedupe_worktree_rel_paths(
        wt,
        [*committed_new, *dirty_tracked, *untracked, *ignored],
        preferred_prefix=ondisk_prefix,
    )

    return {
        "worktree_path": str(wt),
        "research_dir": rel_dir,
        "base_sha": base_sha,
        "exists": True,
        "committed_new": committed_new,
        "dirty_tracked": dirty_tracked,
        "untracked": untracked,
        "ignored": ignored,
        "all_files": all_files,
        "has_research": bool(all_files),
        "has_uncommitted_research": bool(dirty_tracked or untracked or ignored),
    }
