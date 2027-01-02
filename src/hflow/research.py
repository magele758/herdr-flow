"""Project-scoped research & investigation persistence subsystem for Herdr Flow.

Pure Python 3.10+ standard library (zero runtime dependencies). Manages:
- 7-level project research root resolution (default ``docs/research``) with
  component-wise ``O_NOFOLLOW`` containment guards;
- Standardized topic directory layout (``<research_dir>/<YYYY-MM-DD>-<slug>/``),
  restricted YAML 1.2 frontmatter, ``SUMMARY.md``, and idempotent sentinel-fenced
  ``INDEX.md``;
- Coordinator-only promotion from run artifacts/notes, isolated worktrees, and
  external scratch paths with SHA-256 idempotency, conflict modes, and privacy
  hygiene checks (lazy-importing ``selftest``, ``ledger``, and ``memory`` so
  ``scripts/build.py:MODULES`` stays acyclic);
- Role/scope-aware worker persistence directives and bounded ``INDEX.md``
  continuity context injection;
- Worktree/run research discovery, audit, and pre-teardown salvage primitives.
"""

from __future__ import annotations

import codecs
from contextlib import contextmanager
import ctypes
from dataclasses import asdict, dataclass, field
from datetime import date as date_cls, datetime, timezone
import errno
try:
    import fcntl
except ImportError:  # Non-POSIX fallback
    fcntl = None
import hashlib
import json
import ntpath
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
from typing import Any, Iterator, Mapping, Sequence
import unicodedata
from urllib.parse import quote as url_quote
import uuid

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
    normalize_research_root_dir,
    research_config,
    utc_now_iso,
)
from .model_stack import DEFAULT_SLOT_RULES, canonical_slot
from .repo_rules import match_rule_packs, resolve_repo_identity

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
_FRONTMATTER_KEY_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_-]*)\s*:(.*)$")
_INT_RE = re.compile(r"^-?(?:0|[1-9][0-9]*)$")

_FRONTMATTER_KEY_ORDER: tuple[str, ...] = (
    "schema_version",
    "topic_id",
    "title",
    "date",
    "status",
    "tags",
    "run_ids",
    "base_sha",
    "formation",
    "documents",
    "superseded_by",
    "summary",
    "updated_at",
)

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
    res = _run_git(cwd, "rev-parse", "--verify", "HEAD")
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
        top = _run_git(probe, "rev-parse", "--show-toplevel")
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
    fd, info = open_regular_contained_nofollow(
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
                lock_path = _resolve_repo_lock_path(resolved_root, eff_home)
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
            return bool(_rename_swap_at(dir_fd, probe_a, probe_b))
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
            moved = _rename_exclusive_at(dir_fd, displaced_name, leaf_name)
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
            swapped_back = _rename_swap_at(dir_fd, displaced_name, leaf_name)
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
                        renamed_excl = _rename_exclusive_at(dir_fd, tmp_name, leaf)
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
                            swapped = _rename_swap_at(dir_fd, tmp_name, leaf)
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
                with _target_cas_lock(dir_fd, leaf, root_resolved, eff_home=lock_home):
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
    target, _, _ = _atomic_write_contained_with_stat(root, rel_parts, data, exclusive=exclusive)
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
        raw_bytes = read_regular_contained(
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


def _rollback_index_if_unchanged(
    workspace_root: Path | str,
    research_dir: str,
    *,
    written_stat: tuple[int, int, int, int, int] | tuple[int, int, int, int] | None,
    written_sha256: str,
    had_before: bool,
    prior_bytes: bytes | None,
    index_name: str = INDEX_FILENAME,
    prior_mode: int | None = None,
    lock_home: Path | None = None,
) -> bool:
    """Roll back a generated ``INDEX.md`` via ``O_NOFOLLOW`` ``dir_fd`` only if unchanged since write.

    Verifies all five stat fields ``(st_dev, st_ino, st_size, st_mtime_ns, st_ctime_ns)`` AND full
    SHA-256 digest (including a final re-read & stat/ctime check on both open fd and live pathname
    immediately before ``os.replace``/``os.unlink``) so neither a concurrent atomic replacement nor
    a concurrent in-place overwrite (even preserving size and mtime) nor a symlinked parent redirect
    can lose user data.
    """
    if written_stat is None or not written_sha256:
        return False
    if len(written_stat) == 5 and written_stat[4] < 0:
        return False
    leaf_name = str(index_name or INDEX_FILENAME)
    if "/" in leaf_name or "\\" in leaf_name or leaf_name in ("", ".", "..") or "\0" in leaf_name:
        return False
    root_resolved = Path(workspace_root).expanduser().resolve()
    parent_parts = tuple(research_dir.strip("/").split("/"))
    try:
        dir_fd = _open_dir_chain_nofollow(root_resolved, parent_parts)
    except (FileNotFoundError, ResearchPathError, OSError):
        return False
    try:
        with _target_cas_lock(dir_fd, leaf_name, root_resolved, eff_home=lock_home):
            try:
                cur_fd = os.open(leaf_name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
            except OSError:
                return False
            try:
                def _stat_key(st: os.stat_result) -> tuple[int, ...]:
                    if len(written_stat) == 5:
                        return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)

                def _matches_written() -> bool:
                    cur_st = os.fstat(cur_fd)
                    if not stat.S_ISREG(cur_st.st_mode):
                        return False
                    if _stat_key(cur_st) != written_stat:
                        return False
                    start_ctime = cur_st.st_ctime_ns
                    now_st = os.lstat(leaf_name, dir_fd=dir_fd)
                    if _stat_key(now_st) != written_stat or now_st.st_ctime_ns != start_ctime:
                        return False
                    os.lseek(cur_fd, 0, os.SEEK_SET)
                    digest = hashlib.sha256()
                    while True:
                        chunk = os.read(cur_fd, 65536)
                        if not chunk:
                            break
                        digest.update(chunk)
                    if digest.hexdigest() != written_sha256:
                        return False
                    after_fd_st = os.fstat(cur_fd)
                    if _stat_key(after_fd_st) != written_stat or after_fd_st.st_ctime_ns != start_ctime:
                        return False
                    after_name_st = os.lstat(leaf_name, dir_fd=dir_fd)
                    return _stat_key(after_name_st) == written_stat and after_name_st.st_ctime_ns == start_ctime

                if not _matches_written():
                    return False
                expected_written_mode = stat.S_IMODE(os.fstat(cur_fd).st_mode)

                if had_before and prior_bytes is not None:
                    restore_mode = stat.S_IMODE(prior_mode) if prior_mode is not None else expected_written_mode
                    rb_open_mode = 0o000 if os.sep == "/" else 0o600
                    prior_sha256 = hashlib.sha256(prior_bytes).hexdigest()
                    tmp_name: str | None = None
                    tmp_fd: int | None = None
                    rb_quad: tuple[int, int, int, int] = (0, 0, 0, 0)
                    try:
                        for _ in range(16):
                            cand = f".hflow-rollback-{os.getpid()}-{uuid.uuid4().hex[:12]}"
                            try:
                                tmp_fd = os.open(
                                    cand, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, rb_open_mode, dir_fd=dir_fd,
                                )
                                tmp_name = cand
                                break
                            except FileExistsError:
                                continue
                        if tmp_fd is None or tmp_name is None:
                            return False
                        try:
                            view = memoryview(prior_bytes)
                            written = 0
                            while written < len(view):
                                written += os.write(tmp_fd, view[written:])
                            os.fchmod(tmp_fd, restore_mode)
                            os.fsync(tmp_fd)
                            rb_st = os.fstat(tmp_fd)
                            rb_quad = (rb_st.st_dev, rb_st.st_ino, rb_st.st_size, rb_st.st_mtime_ns)
                        finally:
                            os.close(tmp_fd)
                            tmp_fd = None
                        # Fast pre-check before kernel swap.
                        if not _matches_written():
                            return False
                        # Atomically swap staged rollback with live leaf so any intervening save is
                        # parked safely in tmp_name instead of destroyed, verified by quad + mode + SHA-256,
                        # and restored atomically if it changed right up to the swap boundary.
                        try:
                            swapped = _rename_swap_at(dir_fd, tmp_name, leaf_name)
                        except FileNotFoundError:
                            return False
                        if not swapped:
                            return False
                        if _verify_fd_matches_quad_and_sha(
                            dir_fd,
                            tmp_name,
                            written_stat[:4],
                            written_sha256,
                            expected_mode=expected_written_mode,
                        ):
                            try:
                                os.unlink(tmp_name, dir_fd=dir_fd)
                            except OSError:
                                pass
                            tmp_name = None
                            return True
                        displaced_name = tmp_name
                        tmp_name = None
                        _restore_displaced_after_swap(
                            dir_fd,
                            displaced_name,
                            leaf_name,
                            staged_quad=rb_quad,
                            staged_sha256=prior_sha256,
                            staged_mode=restore_mode,
                        )
                        return False
                    finally:
                        if tmp_fd is not None:
                            os.close(tmp_fd)
                        if tmp_name is not None:
                            try:
                                os.unlink(tmp_name, dir_fd=dir_fd)
                            except OSError:
                                pass
                else:
                    if not _matches_written():
                        return False
                    # Atomically move leaf_name to a private trash name BEFORE unlinking so any
                    # intervening save is verified by quad + mode + SHA-256 and restored via exclusive
                    # rename instead of being deleted.
                    trash_name: str | None = None
                    for _ in range(16):
                        cand_trash = f".hflow-rollback-trash-{os.getpid()}-{uuid.uuid4().hex[:12]}"
                        try:
                            moved_excl = _rename_exclusive_at(dir_fd, leaf_name, cand_trash)
                        except FileExistsError:
                            continue
                        except FileNotFoundError:
                            return False
                        if moved_excl:
                            trash_name = cand_trash
                            break
                        try:
                            os.lstat(cand_trash, dir_fd=dir_fd)
                            continue
                        except FileNotFoundError:
                            pass
                        os.rename(leaf_name, cand_trash, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                        trash_name = cand_trash
                        break
                    if trash_name is None:
                        return False
                    if _verify_fd_matches_quad_and_sha(
                        dir_fd,
                        trash_name,
                        written_stat[:4],
                        written_sha256,
                        expected_mode=expected_written_mode,
                    ):
                        try:
                            os.unlink(trash_name, dir_fd=dir_fd)
                        except OSError:
                            pass
                        return True
                    # Intervening save was moved to trash_name: restore it atomically without clobbering
                    # any newer concurrent creation at leaf_name (unlink superseded trash_name on EEXIST).
                    try:
                        restored = _rename_exclusive_at(dir_fd, trash_name, leaf_name)
                        if not restored:
                            os.link(trash_name, leaf_name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
                            os.unlink(trash_name, dir_fd=dir_fd)
                    except FileExistsError:
                        try:
                            os.unlink(trash_name, dir_fd=dir_fd)
                        except OSError:
                            pass
                    except OSError:
                        pass
                    return False
            except OSError:
                return False
            finally:
                os.close(cur_fd)
    except (ResearchConflictError, ResearchError):
        return False
    finally:
        os.close(dir_fd)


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
        from . import shadow_sandbox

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
# Pure-stdlib restricted YAML 1.2 frontmatter parser & renderer
# ---------------------------------------------------------------------------


def _strip_inline_yaml_comment(raw: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(raw):
        if escaped:
            escaped = False
            continue
        if in_double:
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
        elif in_single:
            if ch == "'":
                in_single = False
        else:
            if ch == '"':
                in_double = True
            elif ch == "'":
                in_single = True
            elif ch == "#" and (idx == 0 or raw[idx - 1].isspace()):
                return raw[:idx].rstrip()
    return raw.strip()


def _parse_yaml_scalar(raw: str) -> Any:
    cleaned = _strip_inline_yaml_comment(raw.strip())
    if not cleaned:
        return ""
    if len(cleaned) >= 2 and cleaned[0] == '"' and cleaned[-1] == '"':
        try:
            return json.loads(cleaned)
        except ValueError:
            return cleaned[1:-1]
    if len(cleaned) >= 2 and cleaned[0] == "'" and cleaned[-1] == "'":
        return cleaned[1:-1].replace("''", "'")
    low = cleaned.lower()
    if low == "true":
        return True
    if low == "false":
        return False
    if low in ("null", "~"):
        return None
    if _INT_RE.fullmatch(cleaned):
        try:
            return int(cleaned)
        except ValueError:
            return cleaned
    return cleaned


def _parse_inline_yaml_list(raw: str) -> list[Any]:
    cleaned = _strip_inline_yaml_comment(raw.strip())
    if not (cleaned.startswith("[") and cleaned.endswith("]")):
        return [_parse_yaml_scalar(cleaned)]
    try:
        loaded = json.loads(cleaned)
        if isinstance(loaded, list):
            return loaded
    except ValueError:
        pass
    inner = cleaned[1:-1].strip()
    if not inner:
        return []
    items: list[Any] = []
    buf: list[str] = []
    in_single = False
    in_double = False
    escaped = False
    for ch in inner:
        if escaped:
            buf.append(ch)
            escaped = False
            continue
        if in_double:
            buf.append(ch)
            if ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
            continue
        if in_single:
            buf.append(ch)
            if ch == "'":
                in_single = False
            continue
        if ch == '"':
            in_double = True
            buf.append(ch)
        elif ch == "'":
            in_single = True
            buf.append(ch)
        elif ch == ",":
            token = "".join(buf).strip()
            if token:
                items.append(_parse_yaml_scalar(token))
            buf.clear()
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        items.append(_parse_yaml_scalar(tail))
    return items


def parse_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    """Parse restricted YAML 1.2 frontmatter from a Markdown document.

    Returns ``(metadata_dict, body_markdown)``. If no valid leading ``---`` block
    is present, returns ``({}, text)`` without raising.
    """
    if not isinstance(text, str) or not text:
        return {}, ""
    raw = text.lstrip("\ufeff")
    normalized = raw.replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")
    if not lines or lines[0].strip() != "---":
        return {}, text

    closing_idx = -1
    for idx in range(1, len(lines)):
        stripped = lines[idx].strip()
        if stripped in ("---", "..."):
            closing_idx = idx
            break
    if closing_idx == -1:
        return {}, text

    fm_lines = lines[1:closing_idx]
    body = "\n".join(lines[closing_idx + 1 :])
    meta: dict[str, Any] = {}
    i = 0
    while i < len(fm_lines):
        line = fm_lines[i]
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            i += 1
            continue
        match = _FRONTMATTER_KEY_RE.match(line)
        if not match:
            i += 1
            continue
        key = match.group(1).strip()
        rest = match.group(2).strip()
        rest_no_comment = _strip_inline_yaml_comment(rest)
        if not rest_no_comment:
            items: list[Any] = []
            j = i + 1
            while j < len(fm_lines):
                sub = fm_lines[j]
                sub_stripped = sub.strip()
                if not sub_stripped or sub_stripped.startswith("#"):
                    j += 1
                    continue
                if sub_stripped == "-" or sub_stripped.startswith("- ") or sub_stripped.startswith("-\t"):
                    item_raw = sub_stripped[1:].strip()
                    items.append(_parse_yaml_scalar(item_raw))
                    j += 1
                    continue
                break
            meta[key] = items if items else ""
            i = j
            continue
        if rest_no_comment.startswith("[") and rest_no_comment.endswith("]"):
            meta[key] = _parse_inline_yaml_list(rest_no_comment)
        else:
            meta[key] = _parse_yaml_scalar(rest)
        i += 1

    # Do not strip a non-frontmatter `--- ... ---` block that had content but no valid key: value pairs.
    if not meta and any(l.strip() and not l.strip().startswith("#") for l in fm_lines):
        return {}, text
    return meta, body


def _format_yaml_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, (list, tuple)):
        return json.dumps(list(value), ensure_ascii=False)
    return json.dumps(str(value), ensure_ascii=False)


def render_frontmatter(meta: Mapping[str, Any]) -> str:
    """Render a mapping into canonical restricted YAML 1.2 frontmatter."""
    ordered_keys: list[str] = []
    seen: set[str] = set()
    for key in _FRONTMATTER_KEY_ORDER:
        if key in meta and meta[key] is not None:
            ordered_keys.append(key)
            seen.add(key)
    for key in sorted(meta.keys()):
        if key not in seen and meta[key] is not None:
            ordered_keys.append(key)
    lines = ["---"]
    for key in ordered_keys:
        lines.append(f"{key}: {_format_yaml_value(meta[key])}")
    lines.append("---")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Slug, topic discovery, CRUD, and deterministic INDEX.md sync
# ---------------------------------------------------------------------------


def normalize_slug(raw: str, *, allow_hash_fallback: bool = False) -> str:
    """Normalize ``raw`` into ASCII kebab-case matching ``^[a-z0-9][a-z0-9-]{1,79}$``."""
    text = str(raw or "").strip()
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_only = decomposed.encode("ascii", "ignore").decode("ascii").lower()
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_only).strip("-")
    if len(slug) > 80:
        slug = slug[:80].rstrip("-")
    if len(slug) < 2 or not _SLUG_RE.fullmatch(slug):
        if allow_hash_fallback and text:
            digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]
            return f"topic-{digest}"
        raise ResearchError(
            f"Slug must yield 2..80 ASCII alphanumeric/hyphen characters (got {raw!r}); "
            "pass an explicit ASCII --slug."
        )
    return slug


def _validate_iso_date(raw: str) -> str:
    text = str(raw or "").strip()
    if not text:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        raise ResearchError(f"Invalid ISO date (expected YYYY-MM-DD): {raw!r}")
    try:
        date_cls.fromisoformat(text)
    except ValueError as exc:
        raise ResearchError(f"Invalid calendar date: {raw!r}") from exc
    return text


def _dedup_str_list(raw: Any, *, lowercase: bool = False, sort_items: bool = False) -> list[str]:
    if isinstance(raw, str):
        items = [part.strip() for part in raw.split(",") if part.strip()]
    elif isinstance(raw, (list, tuple)):
        items = [str(item).strip() for item in raw if str(item).strip()]
    else:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        val = item.lower() if lowercase else item
        if val and val not in seen:
            seen.add(val)
            out.append(val)
    if sort_items:
        out.sort()
    return out


def _scalar_str(val: Any) -> str:
    if isinstance(val, str):
        return val.strip()
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return str(val).strip()
    return ""


def _clean_single_line(text: str, *, max_len: int = 0) -> str:
    cleaned = re.sub(r"[\x00-\x1f\x7f]+", " ", str(text or ""))
    collapsed = " ".join(cleaned.split()).strip()
    if max_len > 0 and len(collapsed) > max_len:
        return collapsed[: max_len - 1].rstrip() + "…"
    return collapsed


def _extract_markdown_heading_and_excerpt(body: str) -> tuple[str, str]:
    title = ""
    excerpt = ""
    in_code = False
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if line.startswith("```"):
            in_code = not in_code
            continue
        if in_code or not line or line.startswith("<!--"):
            continue
        if line.startswith("# ") and not title:
            title = _clean_single_line(line[2:], max_len=160)
            continue
        if not line.startswith("#") and not line.startswith("|") and not line.startswith(">") and not excerpt:
            excerpt = _clean_single_line(line, max_len=240)
            if title:
                break
    return title, excerpt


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


def is_root_index_rel(rel: str, research_dir: str) -> bool:
    """Return True only for the top-level ``<research_dir>/INDEX.md`` path (case-insensitively), never nested files."""
    norm_rel = str(rel or "").strip("/")
    norm_root = str(research_dir or "").strip("/")
    if not norm_root:
        return norm_rel.casefold() == INDEX_FILENAME.casefold()
    return norm_rel.casefold() == f"{norm_root}/{INDEX_FILENAME}".casefold()


_DEFAULT_INDEX_HEADER = (
    "# Project Research Index\n\n"
    "<!-- Add custom project research conventions above or below the generated block. -->"
)


def _normalize_outer_region(region: str) -> str:
    """Strip only leading/trailing blank lines in O(N) while preserving Markdown-significant indentation."""
    lines = region.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    lo = 0
    hi = len(lines)
    while lo < hi and not lines[lo].strip():
        lo += 1
    while hi > lo and not lines[hi - 1].strip():
        hi -= 1
    return "\n".join(lines[lo:hi])


def _extract_index_custom_outer(text: str) -> tuple[str, str] | None:
    """Return ``(before, after)`` handwritten regions outside sentinels, or ``None`` if purely boilerplate."""
    try:
        span = _validate_index_sentinels(text)
    except ResearchError:
        norm = _normalize_outer_region(text)
        return (norm, "") if norm else None
    if span is None:
        norm = _normalize_outer_region(text)
        return (norm, "") if norm else None
    start_idx, end_idx = span
    before = _normalize_outer_region(text[:start_idx])
    after = _normalize_outer_region(text[end_idx + len(INDEX_END_MARKER) :])
    if before in ("", _DEFAULT_INDEX_HEADER) and not after:
        return None
    return (before, after)


def root_index_has_custom_content(
    worktree_root: str | Path,
    rel: str,
    research_dir: str,
    *,
    base_sha: str = "",
) -> bool:
    """Return True if a root ``<research_dir>/INDEX.md`` in ``worktree_root`` has unique handwritten notes."""
    if not is_root_index_rel(rel, research_dir):
        return False
    wt = Path(worktree_root).expanduser().resolve()
    parts = tuple(p for p in str(rel or "").strip("/").split("/") if p)
    if not parts:
        return False
    try:
        raw = read_regular_contained(wt, parts, max_bytes=MAX_RESEARCH_FILE_BYTES, allow_literal_backslash=True)
    except FileNotFoundError:
        return False
    except (ResearchPathError, OSError):
        return True
    wt_outer = _extract_index_custom_outer(raw.decode("utf-8", errors="surrogateescape"))
    if wt_outer is None:
        return False
    eff_base = str(base_sha or "").strip()
    if eff_base:
        base_proc = _run_git(wt, "show", f"{eff_base}:{rel}")
        if base_proc.returncode == 0:
            base_outer = _extract_index_custom_outer(base_proc.stdout)
            if base_outer == wt_outer:
                return False
    return True


def is_skippable_generated_root_index(
    worktree_root: str | Path,
    rel: str,
    research_dir: str,
    *,
    base_sha: str = "",
) -> bool:
    """Return True iff ``rel`` is the root ``INDEX.md`` and contains no unique handwritten user content."""
    return is_root_index_rel(rel, research_dir) and not root_index_has_custom_content(
        worktree_root, rel, research_dir, base_sha=base_sha,
    )


def _list_topic_documents_nofollow(
    workspace_root: Path,
    topic_rel_parts: tuple[str, ...],
    warnings: list[str],
    *,
    topic_rel_prefix: str = "",
    path_filter: Callable[[str], bool] | None = None,
) -> list[str]:
    docs = _walk_contained_rel_files_nofollow(
        workspace_root.resolve(),
        topic_rel_parts,
        skip_hidden=True,
        exclude_top_names=frozenset({SUMMARY_FILENAME}),
        warnings=warnings,
    )
    if path_filter is None:
        return docs
    prefix = topic_rel_prefix.rstrip("/")
    return [
        doc for doc in docs
        if path_filter(f"{prefix}/{doc}" if prefix else doc)
    ]


def _scan_topics(
    resolution: ResearchRootResolution,
    *,
    include_body_excerpts: bool = True,
    path_filter: Callable[[str], bool] | None = None,
) -> tuple[list[TopicRecord], list[str]]:
    """Scan all topic directories under ``resolution.research_root`` via ``dir_fd`` + ``O_NOFOLLOW``."""
    scan_warnings: list[str] = []
    research_parts = tuple(resolution.relative_dir.split("/"))
    try:
        rroot_fd = _open_dir_chain_nofollow(resolution.workspace_root, research_parts)
    except FileNotFoundError:
        return [], scan_warnings

    try:
        try:
            child_names = sorted(os.listdir(rroot_fd))
        except OSError as exc:
            raise ResearchPathError(
                f"Cannot list research directory {resolution.relative_dir}: {exc}"
            ) from exc

        topic_dir_names: list[str] = []
        for name in child_names:
            if name.startswith(".") or name == INDEX_FILENAME:
                continue
            try:
                st = os.lstat(name, dir_fd=rroot_fd)
            except OSError as exc:
                scan_warnings.append(f"Skipped unreadable entry {name}: {exc}")
                continue
            if stat.S_ISLNK(st.st_mode):
                scan_warnings.append(f"Skipped symlink entry under {resolution.relative_dir}: {name}")
                continue
            if stat.S_ISDIR(st.st_mode):
                topic_dir_names.append(name)
    finally:
        os.close(rroot_fd)

    topics: list[TopicRecord] = []
    for name in topic_dir_names:
        topic_warnings: list[str] = []
        topic_rel_parts = (*research_parts, name)

        dir_date = ""
        dir_slug = name
        date_match = _DATE_PREFIX_RE.fullmatch(name)
        if date_match:
            try:
                date_cls.fromisoformat(date_match.group(1))
                dir_date = date_match.group(1)
                dir_slug = date_match.group(2)
            except ValueError:
                pass

        fm: dict[str, Any] = {}
        body = ""
        has_summary = False
        has_frontmatter = False
        topic_rel_prefix = f"{resolution.relative_dir}/{name}"
        summary_rel = f"{topic_rel_prefix}/{SUMMARY_FILENAME}"
        if path_filter is None or path_filter(summary_rel):
            try:
                summary_bytes = read_regular_contained(
                    resolution.workspace_root, (*topic_rel_parts, SUMMARY_FILENAME),
                )
                has_summary = True
                summary_text = summary_bytes.decode("utf-8", errors="replace")
                fm, body = parse_frontmatter(summary_text)
                has_frontmatter = bool(fm)
            except FileNotFoundError:
                pass
            except ResearchPathError as exc:
                topic_warnings.append(f"Skipped unsafe {SUMMARY_FILENAME}: {exc}")

        discovered_docs = _list_topic_documents_nofollow(
            resolution.workspace_root,
            topic_rel_parts,
            topic_warnings,
            topic_rel_prefix=topic_rel_prefix,
            path_filter=path_filter,
        )
        if path_filter is not None and not has_summary and not discovered_docs:
            continue

        derived_title = ""
        derived_summary = ""
        if include_body_excerpts:
            derived_title, derived_summary = _extract_markdown_heading_and_excerpt(body) if body else ("", "")
            if not derived_title:
                first_md = next((d for d in discovered_docs if d.lower().endswith(".md")), "")
                if first_md:
                    try:
                        raw_md = read_regular_contained(
                            resolution.workspace_root, (*topic_rel_parts, *first_md.split("/")),
                            max_bytes=256 * 1024,
                        ).decode("utf-8", errors="replace")
                        md_fm, md_body = parse_frontmatter(raw_md)
                        derived_title = _clean_single_line(_scalar_str(md_fm.get("title")), max_len=160)
                        if not derived_title:
                            derived_title, fallback_sum = _extract_markdown_heading_and_excerpt(md_body)
                            if not derived_summary:
                                derived_summary = fallback_sum
                    except (FileNotFoundError, ResearchPathError):
                        pass
        if not derived_title:
            derived_title = dir_slug.replace("-", " ").replace("_", " ").title()

        fm_topic_id = _scalar_str(fm.get("topic_id"))
        if fm_topic_id and fm_topic_id != name:
            topic_warnings.append(
                f"Frontmatter topic_id {fm_topic_id!r} differs from directory name {name!r}"
            )

        raw_status = (_scalar_str(fm.get("status")) or "active").lower()
        if raw_status not in VALID_TOPIC_STATUSES:
            topic_warnings.append(f"Unknown topic status {raw_status!r}; treating as 'active'")
            raw_status = "active"

        topic_date = _scalar_str(fm.get("date")) or dir_date
        title_str = _clean_single_line(_scalar_str(fm.get("title")) or derived_title, max_len=160)
        fm_summary = _scalar_str(fm.get("summary"))
        summary_str = _clean_single_line(fm_summary) if fm_summary else derived_summary
        tags = _dedup_str_list(fm.get("tags"), lowercase=True)
        run_ids = _dedup_str_list(fm.get("run_ids"))
        base_sha = _scalar_str(fm.get("base_sha"))
        formation = _scalar_str(fm.get("formation"))
        updated_at = _scalar_str(fm.get("updated_at"))

        topics.append(
            TopicRecord(
                topic_id=name,
                slug=dir_slug,
                date=topic_date,
                title=title_str,
                status=raw_status,
                summary=summary_str,
                tags=tags,
                run_ids=run_ids,
                base_sha=base_sha,
                formation=formation,
                documents=discovered_docs,
                updated_at=updated_at,
                relative_path=f"{resolution.relative_dir}/{name}",
                has_summary=has_summary,
                has_frontmatter=has_frontmatter,
                warnings=topic_warnings,
            )
        )

    # Deterministic sort: (date DESC, topic_id ASC)
    topics.sort(key=lambda t: t.topic_id)
    topics.sort(key=lambda t: t.date, reverse=True)
    return topics, scan_warnings


def _find_topic(topics: Sequence[TopicRecord], topic_ref: str) -> TopicRecord:
    ref = str(topic_ref or "").strip()
    if not ref:
        raise ResearchError("Topic reference must not be empty")
    exact_id = [t for t in topics if t.topic_id == ref]
    if len(exact_id) == 1:
        return exact_id[0]
    exact_slug = [t for t in topics if t.slug == ref]
    if len(exact_slug) == 1:
        return exact_slug[0]
    if len(exact_slug) > 1:
        ids = ", ".join(t.topic_id for t in exact_slug)
        raise ResearchError(f"Ambiguous topic reference {ref!r}; matches: {ids}")
    try:
        norm = normalize_slug(ref)
    except ResearchError:
        norm = ""
    if norm:
        norm_matches = [t for t in topics if t.slug == norm]
        if len(norm_matches) == 1:
            return norm_matches[0]
        if len(norm_matches) > 1:
            ids = ", ".join(t.topic_id for t in norm_matches)
            raise ResearchError(f"Ambiguous topic reference {ref!r}; matches: {ids}")
    raise ResearchNotFoundError(f"Research topic not found: {ref!r}")


def _escape_md_cell(text: str) -> str:
    cleaned = _clean_single_line(text)
    return cleaned.replace("|", "\\|").replace("<!--", "&lt;!--").replace("-->", "--&gt;")


def _escape_md_link_label(text: str) -> str:
    return _escape_md_cell(text).replace("[", "\\[").replace("]", "\\]")


def _render_index_row(topic: TopicRecord) -> str:
    date_cell = _escape_md_cell(topic.date or "—")
    encoded_id = url_quote(topic.topic_id, safe="-_.~")
    link_target = (
        f"./{encoded_id}/{SUMMARY_FILENAME}"
        if topic.has_summary
        else f"./{encoded_id}/"
    )
    raw_slug = topic.slug or topic.topic_id
    slug_label = _escape_md_link_label(raw_slug)
    title_clean = _escape_md_cell(topic.title)
    if title_clean and title_clean.lower() != _escape_md_cell(raw_slug).lower():
        topic_cell = f"[{slug_label}]({link_target}) — {title_clean}"
    else:
        topic_cell = f"[{slug_label}]({link_target})"
    status_cell = f"`{_escape_md_cell(topic.status)}`"
    summary_cell = _escape_md_cell(topic.summary) or "—"
    docs_cell = str(len(topic.documents))
    runs_cell = ", ".join(f"`{_escape_md_cell(rid)}`" for rid in topic.run_ids) if topic.run_ids else "—"
    return f"| {date_cell} | {topic_cell} | {status_cell} | {summary_cell} | {docs_cell} | {runs_cell} |"


def _render_index_block(topics: Sequence[TopicRecord]) -> str:
    lines = [
        INDEX_START_MARKER,
        f"<!-- generated_by: hflow research index | schema_version: 1 | topics: {len(topics)} -->",
        "",
        "| Date | Topic | Status | Summary | Docs | Runs |",
        "| --- | --- | --- | --- | ---: | --- |",
    ]
    if not topics:
        lines.append("| — | *(No research topics yet)* | — | — | 0 | — |")
    else:
        for topic in topics:
            lines.append(_render_index_row(topic))
    lines.extend(["", INDEX_END_MARKER])
    return "\n".join(lines)


def _inline_code_span_ranges(text: str) -> list[tuple[int, int]]:
    """Return CommonMark inline backtick code-span ``[start, end)`` ranges within a paragraph."""
    ranges: list[tuple[int, int]] = []
    i = 0
    n = len(text)
    while i < n:
        if text[i] == "\\":
            bs_end = i
            while bs_end < n and text[bs_end] == "\\":
                bs_end += 1
            bs_count = bs_end - i
            if bs_count % 2 == 1 and bs_end < n and text[bs_end] == "`":
                # Odd number of backslashes before backtick escapes that single backtick.
                i = bs_end + 1
            else:
                # Even number of backslashes escape each other; following backtick stays active.
                i = bs_end
            continue
        if text[i] == "`":
            j = i
            while j < n and text[j] == "`":
                j += 1
            ticks = text[i:j]
            close = text.find(ticks, j)
            while close != -1:
                end_close = close + len(ticks)
                if (close == j or text[close - 1] != "`") and (end_close == n or text[end_close] != "`"):
                    break
                close = text.find(ticks, end_close)
            if close != -1:
                end_span = close + len(ticks)
                ranges.append((i, end_span))
                i = end_span
                continue
            i = j
        else:
            i += 1
    return ranges


def _is_indented_code_line(line: str) -> bool:
    """Return True when ``line`` starts with CommonMark indented code indentation (>= 4 spaces or a tab)."""
    cols = 0
    for ch in line:
        if ch == " ":
            cols += 1
            if cols >= 4:
                return True
        elif ch == "\t":
            return True
        else:
            return False
    return False


def _validate_index_sentinels(existing: str) -> tuple[int, int] | None:
    """Return ``(start_idx, end_idx)`` for standalone sentinels, ``None`` if absent, or raise on malformed state."""
    starts: list[int] = []
    ends: list[int] = []
    fence_char = ""
    fence_len = 0
    in_indented_code = False
    offset = 0
    paragraph_lines: list[tuple[int, str, str]] = []  # (line_offset, raw_line, stripped_line)

    def _flush_paragraph() -> None:
        if not paragraph_lines:
            return
        para_start = paragraph_lines[0][0]
        para_text = "".join(raw for _, raw, _ in paragraph_lines)
        code_ranges = _inline_code_span_ranges(para_text)
        for line_off, raw_line, line in paragraph_lines:
            rel_start = line_off - para_start
            rel_end = rel_start + len(line)
            non_code_parts: list[str] = []
            cursor = rel_start
            any_code_on_line = False
            for c_start, c_end in code_ranges:
                if c_end <= rel_start:
                    continue
                if c_start >= rel_end:
                    break
                any_code_on_line = True
                if c_start > cursor:
                    non_code_parts.append(para_text[cursor:c_start])
                cursor = max(cursor, min(c_end, rel_end))
            if cursor < rel_end:
                non_code_parts.append(para_text[cursor:rel_end])
            outside_code = "".join(non_code_parts)
            stripped = line.strip(" \t\r\n")
            if not any_code_on_line and not _is_indented_code_line(line) and stripped == INDEX_START_MARKER:
                starts.append(line_off + line.index(INDEX_START_MARKER))
            elif not any_code_on_line and not _is_indented_code_line(line) and stripped == INDEX_END_MARKER:
                ends.append(line_off + line.index(INDEX_END_MARKER))
            elif INDEX_START_MARKER in outside_code or INDEX_END_MARKER in outside_code:
                raise ResearchError("Malformed research index sentinel markers in INDEX.md")
        paragraph_lines.clear()

    # CommonMark 0.31.2 line endings are strictly CRLF, LF, or CR — never split on U+2028/U+2029.
    # Track active CommonMark block containers (blockquotes and list items with their exact content
    # column indentation) so container-nested <pre>/comments/declarations/fences with continuation
    # indentation are parsed accurately AND automatically terminate when their enclosing container ends.
    _thematic_break_re = re.compile(r"^ {0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*$")
    _setext_underline_re = re.compile(r"^ {0,3}(?:=+|-+)[ \t]*$")
    _list_marker_re = re.compile(r"^( {0,3})([-+*]|([0-9]{1,9})[.)])(?:([ \t]+)|$)")
    _bq_marker_re = re.compile(r"^ {0,3}>")
    # CommonMark §4.6 Rule 1: ANY of </pre>, </script>, </style>, </textarea> terminates Type 1.
    _html_type1_end_re = re.compile(r"</(?:pre|script|style|textarea)>", re.IGNORECASE)
    _html_type1_open_re = re.compile(r"^ {0,3}<(?:pre|script|style|textarea)(?:[ \t>]|$)", re.IGNORECASE)
    _html_type2_end_re = re.compile(r"-->")
    _html_type3_end_re = re.compile(r"\?>")
    _html_type4_end_re = re.compile(r">")
    _html_type5_end_re = re.compile(r"]]>")
    _html_type6_open_re = re.compile(
        r"^ {0,3}</?(?:address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup"
        r"|dd|details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset"
        r"|h[1-6]|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|noframes|ol"
        r"|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|thead|title|tr"
        r"|track|ul)(?:[ \t>]|/>|$)",
        re.IGNORECASE,
    )
    # CommonMark 0.31.2 §4.6 Rule 7: complete open or closing HTML tag on a line by itself
    # (cannot interrupt a paragraph; terminated by blank line or enclosing container exit).
    # Per CommonMark §6.6, unquoted attribute values forbid only ASCII spaces/tabs/newlines and
    # quotes/=/</>/`, so Unicode characters like NBSP (U+00A0) are valid inside unquoted values.
    _html_type7_open_re = re.compile(
        r"^(?: {0,3}<[A-Za-z][A-Za-z0-9-]*"
        r"(?:[ \t]+[A-Za-z_:][A-Za-z0-9_.:-]*"
        r"(?:[ \t]*=[ \t]*(?:[^ \t\r\n\"'=<>`]+|'[^']*'|\"[^\"]*\"))?)*"
        r"[ \t]*/?>[ \t]*|"
        r" {0,3}</[A-Za-z][A-Za-z0-9-]*[ \t]*>[ \t]*)$"
    )
    # CommonMark 0.31.2 §2.4: backslash escapes apply ONLY to ASCII punctuation characters.
    _cm_ascii_punct = frozenset("!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~")

    def _strip_leading_link_ref_defs(text: str) -> str:
        """Strip complete CommonMark 0.31.2 §4.7 link reference definitions from the start of ``text``."""
        pos = 0
        n = len(text)
        while pos < n:
            start = pos
            spaces = 0
            while pos < n and text[pos] == " " and spaces < 3:
                pos += 1
                spaces += 1
            if pos >= n or text[pos] != "[":
                return text[start:]
            pos += 1
            label_start = pos
            label_has_nonws = False
            label_ok = False
            while pos < n and (pos - label_start) <= 999:
                ch = text[pos]
                if ch == "\\" and pos + 1 < n and text[pos + 1] in _cm_ascii_punct:
                    label_has_nonws = True
                    pos += 2
                    continue
                if ch == "[":
                    break
                if ch == "]":
                    label_ok = label_has_nonws
                    pos += 1
                    break
                if ch not in " \t\r\n\v\f":
                    label_has_nonws = True
                pos += 1
            if not label_ok or pos >= n or text[pos] != ":":
                return text[start:]
            pos += 1

            # Optional spaces/tabs + at most one line ending + spaces/tabs before destination.
            while pos < n and text[pos] in " \t":
                pos += 1
            if pos < n and text[pos] in "\r\n":
                if text[pos] == "\r" and pos + 1 < n and text[pos + 1] == "\n":
                    pos += 2
                else:
                    pos += 1
                while pos < n and text[pos] in " \t":
                    pos += 1
            if pos >= n:
                return text[start:]

            # Link destination: <...> or balanced-paren non-whitespace token.
            if text[pos] == "<":
                pos += 1
                dest_ok = False
                while pos < n:
                    ch = text[pos]
                    if ch == "\\" and pos + 1 < n and text[pos + 1] in _cm_ascii_punct:
                        pos += 2
                        continue
                    if ch in "<\r\n":
                        break
                    if ch == ">":
                        pos += 1
                        dest_ok = True
                        break
                    pos += 1
                if not dest_ok:
                    return text[start:]
            else:
                dest_start = pos
                paren_depth = 0
                while pos < n:
                    ch = text[pos]
                    if ch == "\\" and pos + 1 < n and text[pos + 1] in _cm_ascii_punct:
                        pos += 2
                        continue
                    if ord(ch) <= 0x20 or ord(ch) == 0x7F:
                        break
                    if ch == "(":
                        paren_depth += 1
                        if paren_depth > 32:
                            break
                    elif ch == ")":
                        if paren_depth == 0:
                            break
                        paren_depth -= 1
                    pos += 1
                if pos == dest_start or paren_depth != 0:
                    return text[start:]

            after_dest = pos
            # Check if destination ends its line (only optional spaces/tabs before EOL/EOF).
            scan = after_dest
            while scan < n and text[scan] in " \t":
                scan += 1
            if scan >= n:
                dest_eol_ok = True
                after_dest_line = scan
            elif text[scan] in "\r\n":
                dest_eol_ok = True
                after_dest_line = scan + (2 if text[scan] == "\r" and scan + 1 < n and text[scan + 1] == "\n" else 1)
            else:
                dest_eol_ok = False
                after_dest_line = scan

            # Try optional link title preceded by whitespace (including at most one line ending).
            title_matched = False
            after_title_line = after_dest_line
            tpos = after_dest
            saw_ws = False
            while tpos < n and text[tpos] in " \t":
                tpos += 1
                saw_ws = True
            if tpos < n and text[tpos] in "\r\n":
                saw_ws = True
                tpos += 2 if (text[tpos] == "\r" and tpos + 1 < n and text[tpos + 1] == "\n") else 1
                while tpos < n and text[tpos] in " \t":
                    tpos += 1
            if saw_ws and tpos < n and text[tpos] in "\"'(":
                opener = text[tpos]
                closer = ")" if opener == "(" else opener
                tpos += 1
                closed = False
                while tpos < n:
                    ch = text[tpos]
                    if ch == "\\" and tpos + 1 < n and text[tpos + 1] in _cm_ascii_punct:
                        tpos += 2
                        continue
                    if opener == "(" and ch == "(":
                        break
                    if ch == closer:
                        tpos += 1
                        closed = True
                        break
                    if ch in "\r\n":
                        # Disallow blank lines inside a title.
                        nl = 2 if (ch == "\r" and tpos + 1 < n and text[tpos + 1] == "\n") else 1
                        nxt = tpos + nl
                        while nxt < n and text[nxt] in " \t":
                            nxt += 1
                        if nxt < n and text[nxt] in "\r\n":
                            break
                        tpos += nl
                        continue
                    tpos += 1
                if closed:
                    while tpos < n and text[tpos] in " \t":
                        tpos += 1
                    if tpos >= n:
                        title_matched = True
                        after_title_line = tpos
                    elif text[tpos] in "\r\n":
                        title_matched = True
                        after_title_line = tpos + (
                            2 if text[tpos] == "\r" and tpos + 1 < n and text[tpos + 1] == "\n" else 1
                        )

            if title_matched:
                pos = after_title_line
                continue
            if dest_eol_ok:
                pos = after_dest_line
                continue
            return text[start:]
        return ""

    def _strip_cols(text: str, base_col: int, target_cols: int) -> tuple[bool, str, int]:
        """Consume exactly ``target_cols`` leading whitespace columns (expanding tabs to 4-col stops)."""
        col = base_col
        consumed = 0
        idx = 0
        n = len(text)
        while idx < n and consumed < target_cols:
            ch = text[idx]
            if ch == " ":
                col += 1
                consumed += 1
                idx += 1
            elif ch == "\t":
                step = 4 - (col % 4)
                if consumed + step > target_cols:
                    leftover = (consumed + step) - target_cols
                    return True, (" " * leftover) + text[idx + 1 :], base_col + target_cols
                col += step
                consumed += step
                idx += 1
            else:
                return False, text, base_col
        if consumed < target_cols:
            return False, text, base_col
        return True, text[idx:], base_col + target_cols

    def _match_bq(text: str, base_col: int) -> tuple[bool, str, int]:
        m = _bq_marker_re.match(text)
        if not m:
            return False, text, base_col
        after = text[m.end() :]
        col = base_col + m.end()
        if after.startswith(" "):
            return True, after[1:], col + 1
        if after.startswith("\t"):
            step = 4 - (col % 4)
            return True, (" " * (step - 1)) + after[1:], col + 1
        return True, after, col

    def _match_list_open(text: str, base_col: int, *, in_para: bool) -> tuple[bool, int, str, int]:
        if _thematic_break_re.match(text):
            return False, 0, text, base_col
        m = _list_marker_re.match(text)
        if not m:
            return False, 0, text, base_col
        lead = len(m.group(1))
        marker = m.group(2)
        digits = m.group(3)
        ws = m.group(4) or ""
        after_marker = text[m.end(2) :]
        is_empty_item = not after_marker.strip(" \t")
        if in_para:
            # CommonMark §5.2: only non-empty unordered items or ordered items starting at 1 interrupt paragraphs.
            if is_empty_item:
                return False, 0, text, base_col
            if digits is not None and int(digits) != 1:
                return False, 0, text, base_col
        marker_end_col = base_col + lead + len(marker)
        if is_empty_item:
            return True, lead + len(marker) + 1, "", marker_end_col + 1
        # Measure whitespace columns after the marker.
        ws_cols = 0
        c = marker_end_col
        for ch in ws:
            step = (4 - (c % 4)) if ch == "\t" else 1
            ws_cols += step
            c += step
        if ws_cols >= 5:
            # CommonMark indented-code-after-marker rule: only 1 column belongs to the marker.
            _, rest_after_one, new_col = _strip_cols(after_marker, marker_end_col, 1)
            return True, lead + len(marker) + 1, rest_after_one, new_col
        return True, lead + len(marker) + ws_cols, text[m.end() :], marker_end_col + ws_cols

    containers: list[tuple[str, int]] = []  # ("bq", 0) or ("list", req_indent_cols)
    active_block: tuple[str, Any, int] | None = None
    in_indented_code_depth: int | None = None
    container_para_lines: list[str] = []

    def _has_active_paragraph() -> bool:
        # CommonMark 0.31.2 §2.2: only ASCII spaces/tabs/line-endings are blank — a line
        # containing only NBSP (U+00A0) IS non-blank paragraph text (so a following === is a Setext heading).
        if containers:
            if not container_para_lines:
                return False
            return bool(_strip_leading_link_ref_defs("".join(container_para_lines)).strip(" \t\r\n"))
        if not paragraph_lines:
            return False
        raw_para = "".join(raw for _, raw, _ in paragraph_lines)
        return bool(_strip_leading_link_ref_defs(raw_para).strip(" \t\r\n"))

    for raw_line in (m.group(0) for m in re.finditer(r"[^\r\n]*(?:\r\n|\r|\n|$)", existing) if m.group(0)):
        line = raw_line.rstrip("\r\n")
        stripped = line.strip(" \t\r\n")

        # Step 1: Match continuing open containers from outermost to innermost.
        rest = line
        cur_col = 0
        matched_depth = 0
        for kind, req_indent in containers:
            if kind == "bq":
                ok_bq, next_rest, next_col = _match_bq(rest, cur_col)
                if not ok_bq:
                    break
                rest, cur_col = next_rest, next_col
                matched_depth += 1
            else:
                if not rest.strip(" \t"):
                    # Blank line stays inside an open list item (until next non-blank line checks indent).
                    rest = ""
                    matched_depth += 1
                else:
                    ok_ind, next_rest, next_col = _strip_cols(rest, cur_col, req_indent)
                    if not ok_ind:
                        break
                    rest, cur_col = next_rest, next_col
                    matched_depth += 1

        rest_stripped = rest.strip(" \t\r\n")
        has_closed_bq = any(kind == "bq" for kind, _ in containers[matched_depth:])

        # Step 2: Close container-scoped blocks when their enclosing container ended.
        if active_block is not None:
            b_kind, b_arg, b_depth = active_block
            if matched_depth < b_depth and (rest_stripped or has_closed_bq):
                active_block = None
            elif b_kind == "html_blank" and not rest_stripped:
                active_block = None
        if in_indented_code_depth is not None:
            if matched_depth < in_indented_code_depth and (rest_stripped or has_closed_bq):
                in_indented_code_depth = None

        # Step 3: If an active fence or HTML block continues on this line, consume it.
        if active_block is not None:
            b_kind, b_arg, b_depth = active_block
            if b_kind == "fence":
                f_char, f_len = b_arg
                if re.match(rf"^ {{0,3}}{re.escape(f_char)}{{{f_len},}}[ \t]*$", rest):
                    active_block = None
                offset += len(raw_line)
                continue
            if b_kind == "html":
                if b_arg.search(rest):
                    active_block = None
                offset += len(raw_line)
                continue
            if b_kind == "html_blank":
                offset += len(raw_line)
                continue

        # Step 4: Drop containers that ended on this line.
        if matched_depth < len(containers):
            if rest_stripped or has_closed_bq:
                container_para_lines.clear()
                if paragraph_lines:
                    _flush_paragraph()
                containers = containers[:matched_depth]

        # Step 5: Handle active indented code block.
        if in_indented_code_depth is not None:
            if not rest_stripped or _is_indented_code_line(rest):
                offset += len(raw_line)
                continue
            in_indented_code_depth = None

        # Step 6: Blank lines flush paragraphs and end container paragraphs.
        if not rest_stripped:
            _flush_paragraph()
            container_para_lines.clear()
            offset += len(raw_line)
            continue

        # Step 6b: CommonMark §4.3 Setext heading underline closes an active paragraph immediately
        # (ONLY when real paragraph text remains after stripping §4.7 link reference definitions).
        if _has_active_paragraph() and _setext_underline_re.match(rest):
            _flush_paragraph()
            container_para_lines.clear()
            offset += len(raw_line)
            continue

        # Step 7: Open any new nested containers (blockquotes / list items) on this line.
        opened_container = False
        while True:
            in_para_now = _has_active_paragraph()
            ok_bq, next_rest, next_col = _match_bq(rest, cur_col)
            if ok_bq:
                if not opened_container:
                    _flush_paragraph()
                    container_para_lines.clear()
                    opened_container = True
                containers.append(("bq", 0))
                rest, cur_col = next_rest, next_col
                if not rest.strip(" \t"):
                    break
                continue
            ok_li, req_ind, next_rest, next_col = _match_list_open(rest, cur_col, in_para=in_para_now)
            if ok_li:
                if not opened_container:
                    _flush_paragraph()
                    container_para_lines.clear()
                    opened_container = True
                containers.append(("list", req_ind))
                rest, cur_col = next_rest, next_col
                if not rest.strip(" \t"):
                    break
                continue
            break

        rest_stripped = rest.strip(" \t\r\n")
        if not rest_stripped:
            offset += len(raw_line)
            continue

        in_para_now = _has_active_paragraph()
        # Step 8: Indented code block (cannot interrupt a paragraph).
        if not in_para_now and _is_indented_code_line(rest):
            _flush_paragraph()
            container_para_lines.clear()
            in_indented_code_depth = len(containers)
            offset += len(raw_line)
            continue

        # Step 9: Fenced code block opener (``` or ~~~).
        open_match = re.match(r"^ {0,3}(`{3,}|~{3,})", rest)
        if open_match:
            marker = open_match.group(1)
            after_fence = rest[open_match.end() :]
            if marker[0] != "`" or "`" not in after_fence:
                _flush_paragraph()
                container_para_lines.clear()
                active_block = ("fence", (marker[0], len(marker)), len(containers))
                offset += len(raw_line)
                continue

        # Step 10: CommonMark 0.31.2 §4.6 Raw HTML Blocks (Types 1–7).
        # Type 1: <pre>, <script>, <style>, <textarea>
        if _html_type1_open_re.match(rest):
            _flush_paragraph()
            container_para_lines.clear()
            if not _html_type1_end_re.search(rest):
                active_block = ("html", _html_type1_end_re, len(containers))
            offset += len(raw_line)
            continue
        # Type 2: <!-- ... -->
        if re.match(r"^ {0,3}<!--", rest):
            if containers:
                # Inside a list item or blockquote: never a valid top-level generated sentinel.
                _flush_paragraph()
                container_para_lines.clear()
                if not _html_type2_end_re.search(rest):
                    active_block = ("html", _html_type2_end_re, len(containers))
                offset += len(raw_line)
                continue
            # Top-level HTML comment (excluding standalone sentinels and single-line malformed markers).
            if stripped not in (INDEX_START_MARKER, INDEX_END_MARKER):
                if not _html_type2_end_re.search(rest):
                    _flush_paragraph()
                    active_block = ("html", _html_type2_end_re, 0)
                    offset += len(raw_line)
                    continue
                if INDEX_START_MARKER not in rest and INDEX_END_MARKER not in rest:
                    # Single-line top-level HTML Type 2 block ends any preceding paragraph.
                    _flush_paragraph()
                    offset += len(raw_line)
                    continue
        # Type 3: <? ... ?>
        if re.match(r"^ {0,3}<\?", rest):
            _flush_paragraph()
            container_para_lines.clear()
            if not _html_type3_end_re.search(rest):
                active_block = ("html", _html_type3_end_re, len(containers))
            offset += len(raw_line)
            continue
        # Type 5: <![CDATA[ ... ]]>
        if re.match(r"^ {0,3}<!\[CDATA\[", rest):
            _flush_paragraph()
            container_para_lines.clear()
            if not _html_type5_end_re.search(rest):
                active_block = ("html", _html_type5_end_re, len(containers))
            offset += len(raw_line)
            continue
        # Type 4: <![A-Za-z] ... > (CommonMark 0.31.2 allows any ASCII letter, including <!doctype)
        if re.match(r"^ {0,3}<![A-Za-z]", rest):
            _flush_paragraph()
            container_para_lines.clear()
            if not _html_type4_end_re.search(rest):
                active_block = ("html", _html_type4_end_re, len(containers))
            offset += len(raw_line)
            continue
        # Type 6: standard block HTML tags (terminated by blank line or container exit)
        if _html_type6_open_re.match(rest):
            _flush_paragraph()
            container_para_lines.clear()
            active_block = ("html_blank", None, len(containers))
            offset += len(raw_line)
            continue
        # Type 7: complete custom open/closing HTML tag on its own line (cannot interrupt a paragraph)
        if not in_para_now and _html_type7_open_re.match(rest):
            _flush_paragraph()
            container_para_lines.clear()
            active_block = ("html_blank", None, len(containers))
            offset += len(raw_line)
            continue

        # Step 11: ATX heading or thematic break leaf blocks.
        if re.match(r"^ {0,3}#{1,6}(?:[ \t]|$)", rest) or _thematic_break_re.match(rest):
            _flush_paragraph()
            container_para_lines.clear()
            if not containers:
                paragraph_lines.append((offset, raw_line, line))
                _flush_paragraph()
            offset += len(raw_line)
            continue

        if containers:
            container_para_lines.append(rest + "\n")
        else:
            paragraph_lines.append((offset, raw_line, line))
        offset += len(raw_line)

    _flush_paragraph()
    if active_block is not None and active_block[0] == "fence" and active_block[2] == 0:
        raise ResearchError("Malformed research index sentinel markers in INDEX.md")
    if not starts and not ends:
        return None
    if len(starts) != 1 or len(ends) != 1 or ends[0] < starts[0] + len(INDEX_START_MARKER):
        raise ResearchError("Malformed research index sentinel markers in INDEX.md")
    return starts[0], ends[0]


def _splice_index_document(existing: str | None, block: str, warnings: list[str]) -> str:
    if existing is None:
        return (
            "# Project Research Index\n\n"
            "<!-- Add custom project research conventions above or below the generated block. -->\n\n"
            + block
            + "\n"
        )
    span = _validate_index_sentinels(existing)
    if span is not None:
        start_idx, end_idx = span
        return existing[:start_idx] + block + existing[end_idx + len(INDEX_END_MARKER) :]
    warnings.append(
        f"{INDEX_FILENAME} lacked valid sentinel markers; appended generated block without clobbering existing content."
    )
    prefix = existing.rstrip("\n")
    if not prefix:
        return block + "\n"
    return prefix + "\n\n" + block + "\n"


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
        from . import ledger as ledger_mod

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


def _resolve_existing_index_leaf(workspace_root: Path, research_parts: tuple[str, ...]) -> str:
    """Return existing on-disk root index filename casing (e.g. ``index.md`` on APFS) or ``INDEX.md``."""
    try:
        dir_fd = _open_dir_chain_nofollow(workspace_root, research_parts)
    except (FileNotFoundError, ResearchPathError, OSError):
        return INDEX_FILENAME
    try:
        entries = os.listdir(dir_fd)
    except OSError:
        return INDEX_FILENAME
    finally:
        os.close(dir_fd)
    if INDEX_FILENAME in entries:
        return INDEX_FILENAME
    target_cf = INDEX_FILENAME.casefold()
    for name in sorted(entries):
        if name.casefold() == target_cf:
            return name
    return INDEX_FILENAME


def sync_index(
    repo_path: str | Path,
    *,
    check_only: bool = False,
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
    run_id: str = "",
    ledger: Any = None,
    path_filter: Callable[[str], bool] | None = None,
    emit_event: bool = True,
    snapshot_out: dict[str, Any] | None = None,
    index_filename: str | None = None,
) -> dict[str, Any]:
    """Deterministically rebuild or drift-check ``<research_dir>/INDEX.md``."""
    resolution = resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    topics, base_warnings = _scan_topics(resolution, path_filter=path_filter)
    research_parts = tuple(resolution.relative_dir.split("/"))
    explicit_leaf: str | None = None
    if index_filename is not None and str(index_filename).strip():
        cand_leaf = str(index_filename).strip()
        if (
            "/" in cand_leaf
            or "\\" in cand_leaf
            or "\0" in cand_leaf
            or cand_leaf.casefold() != INDEX_FILENAME.casefold()
        ):
            raise ResearchPathError(f"Invalid index filename override: {index_filename!r}")
        explicit_leaf = cand_leaf
    index_leaf = explicit_leaf or _resolve_existing_index_leaf(resolution.workspace_root, research_parts)
    index_parts = (*research_parts, index_leaf)
    index_rel = f"{resolution.relative_dir}/{index_leaf}"
    block = _render_index_block(topics)

    def _read_existing_index() -> tuple[
        bool, bytes | None, tuple[int, int, int, int, int] | None, int | None, str | None,
    ]:
        try:
            fd, info = open_regular_contained_nofollow(resolution.workspace_root, index_parts)
        except FileNotFoundError:
            return False, None, None, None, None
        try:
            if info.st_size > MAX_RESEARCH_FILE_BYTES:
                raise ResearchPathError(f"Index file exceeds size cap: {index_rel}")
            before_st = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            prior_mode = stat.S_IMODE(info.st_mode)
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_RESEARCH_FILE_BYTES:
                    raise ResearchPathError(f"Index file exceeded size cap while reading: {index_rel}")
                chunks.append(chunk)
            after_info = os.fstat(fd)
            after_st = (
                after_info.st_dev,
                after_info.st_ino,
                after_info.st_size,
                after_info.st_mtime_ns,
                after_info.st_ctime_ns,
            )
            if after_st != before_st:
                raise ResearchConflictError(f"Index file changed concurrently while reading: {index_rel}")
            raw_bytes = b"".join(chunks)
            # Use surrogateescape so non-UTF-8 handwritten bytes outside sentinels round-trip verbatim.
            return True, raw_bytes, before_st, prior_mode, raw_bytes.decode("utf-8", errors="surrogateescape")
        finally:
            os.close(fd)

    if check_only or dry_run:
        warnings = list(base_warnings)
        _, prior_bytes, _, _, existing = _read_existing_index()
        rendered = _splice_index_document(existing, block, warnings)
        rendered_bytes = rendered.encode("utf-8", errors="surrogateescape")
        changed = prior_bytes != rendered_bytes
        if check_only:
            return {
                "ok": not changed,
                "action": "index",
                "check_only": True,
                "dry_run": False,
                "repo_root": str(resolution.workspace_root),
                "research_dir": resolution.relative_dir,
                "root_source": resolution.source,
                "index_path": index_rel,
                "topic_count": len(topics),
                "stale": changed,
                "changed": changed,
                "updated": False,
                "warnings": warnings,
            }
        return {
            "ok": True,
            "action": "index",
            "check_only": False,
            "dry_run": True,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "index_path": index_rel,
            "topic_count": len(topics),
            "stale": changed,
            "changed": changed,
            "would_write": changed,
            "updated": False,
            "warnings": warnings,
        }

    updated = False
    changed = False
    event_id = ""
    written_stat: tuple[int, int, int, int, int] | None = None
    written_sha256 = ""
    warnings = list(base_warnings)
    for attempt_no in range(3):
        warnings = list(base_warnings)
        index_leaf = explicit_leaf or _resolve_existing_index_leaf(resolution.workspace_root, research_parts)
        index_parts = (*research_parts, index_leaf)
        index_rel = f"{resolution.relative_dir}/{index_leaf}"
        try:
            had_before, prior_bytes, prior_stat, prior_mode, existing = _read_existing_index()
        except ResearchConflictError:
            if attempt_no >= 2:
                raise
            continue
        rendered = _splice_index_document(existing, block, warnings)
        rendered_bytes = rendered.encode("utf-8", errors="surrogateescape")
        changed = prior_bytes != rendered_bytes
        if not changed:
            break
        try:
            _, written_stat, written_sha256 = _atomic_write_contained_with_stat(
                resolution.workspace_root,
                index_parts,
                rendered_bytes,
                exclusive=not had_before,
                expected_prior_stat=prior_stat if had_before else None,
                expected_prior_sha256=hashlib.sha256(prior_bytes).hexdigest() if (had_before and prior_bytes is not None) else None,
                preserve_mode=prior_mode if had_before else None,
                lock_home=_effective_home(home, os.environ if env is None else env),
            )
        except ResearchConflictError:
            if attempt_no >= 2:
                raise
            continue
        updated = True
        if snapshot_out is not None:
            snapshot_out["had_before"] = had_before
            snapshot_out["prior_bytes"] = prior_bytes
            snapshot_out["prior_mode"] = prior_mode
            snapshot_out["written_stat"] = written_stat
            snapshot_out["written_sha256"] = written_sha256
            snapshot_out["index_name"] = index_leaf
        if emit_event:
            event_id = _emit_research_event(
                ledger,
                run_id,
                "research.indexed",
                {
                    "research_dir": resolution.relative_dir,
                    "index_path": index_rel,
                    "topic_count": len(topics),
                },
                home=home,
            )
        break

    return {
        "ok": True,
        "action": "index",
        "check_only": False,
        "dry_run": False,
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "index_path": index_rel,
        "topic_count": len(topics),
        "stale": False,
        "changed": changed,
        "updated": updated,
        "written_stat": written_stat,
        "written_sha256": written_sha256,
        "event_id": event_id,
        "warnings": warnings,
    }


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


def init_topic(
    repo_path: str | Path,
    slug: str,
    *,
    title: str = "",
    date: str = "",
    tags: Sequence[str] = (),
    status: str = "",
    summary: str = "",
    run_id: str = "",
    docs: Sequence[str] = (),
    reuse: bool = False,
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
    ledger: Any = None,
    formation: str = "",
) -> dict[str, Any]:
    """Scaffold ``<research_dir>/<YYYY-MM-DD>-<slug>/SUMMARY.md`` (+ optional stubs) and update ``INDEX.md``."""
    resolution = resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    norm_slug = normalize_slug(slug)
    date_str = _validate_iso_date(date)
    requested_status = str(status or "").strip().lower()
    if requested_status and requested_status not in VALID_TOPIC_STATUSES:
        raise ResearchError(
            f"Invalid topic status {status!r}; expected one of: {', '.join(VALID_TOPIC_STATUSES)}"
        )

    topic_id = f"{date_str}-{norm_slug}"
    research_parts = tuple(resolution.relative_dir.split("/"))
    topic_parts = (*research_parts, topic_id)
    verify_contained_dir_nofollow(resolution.workspace_root, topic_parts)

    validated_docs: list[tuple[str, ...]] = []
    for doc_name in docs:
        doc_parts = _validate_topic_subpath(doc_name, allow_nested=True, forbid_summary=True)
        validated_docs.append(doc_parts)

    from contextlib import nullcontext

    eff_home = _effective_home(home, os.environ if env is None else env)
    lock_cm: Any = (
        nullcontext()
        if dry_run
        else _research_repo_lock(resolution.workspace_root, eff_home=eff_home)
    )
    with lock_cm:
        return _init_topic_locked(
            resolution=resolution,
            norm_slug=norm_slug,
            date_str=date_str,
            requested_status=requested_status,
            topic_id=topic_id,
            research_parts=research_parts,
            topic_parts=topic_parts,
            validated_docs=validated_docs,
            title=title,
            tags=tags,
            summary=summary,
            run_id=run_id,
            reuse=reuse,
            dry_run=dry_run,
            spec_policy=spec_policy,
            home=home,
            env=env,
            ledger=ledger,
            formation=formation,
        )


def _init_topic_locked(
    *,
    resolution: ResearchRootResolution,
    norm_slug: str,
    date_str: str,
    requested_status: str,
    topic_id: str,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    validated_docs: list[tuple[str, ...]],
    title: str,
    tags: Sequence[str],
    summary: str,
    run_id: str,
    reuse: bool,
    dry_run: bool,
    spec_policy: Any,
    home: Path | None,
    env: Mapping[str, str] | None,
    ledger: Any,
    formation: str,
) -> dict[str, Any]:
    existed, is_sym = _lstat_contained_exists(resolution.workspace_root, topic_parts)
    if is_sym:
        raise ResearchPathError(f"Topic path is a symbolic link: {'/'.join(topic_parts)}")
    if existed and not reuse:
        raise ResearchConflictError(
            f"Research topic already exists: {resolution.relative_dir}/{topic_id} (pass --reuse to update)"
        )

    existing_fm: dict[str, Any] = {}
    existing_body = ""
    summary_exists = False
    if existed:
        try:
            raw_sum = read_regular_contained(
                resolution.workspace_root, (*topic_parts, SUMMARY_FILENAME),
            ).decode("utf-8", errors="replace")
            existing_fm, existing_body = parse_frontmatter(raw_sum)
            summary_exists = True
        except FileNotFoundError:
            summary_exists = False

    norm_status = requested_status or _scalar_str(existing_fm.get("status")).lower() or "active"
    if norm_status not in VALID_TOPIC_STATUSES:
        norm_status = "active"

    topic_title = _clean_single_line(
        title or _scalar_str(existing_fm.get("title")) or norm_slug.replace("-", " ").title(),
        max_len=160,
    )
    merged_tags = _dedup_str_list(
        [*(_dedup_str_list(existing_fm.get("tags"), lowercase=True)), *tags],
        lowercase=True,
        sort_items=True,
    )
    merged_runs = _dedup_str_list(
        [*(_dedup_str_list(existing_fm.get("run_ids"))), *([run_id] if run_id.strip() else [])],
    )
    base_sha = _scalar_str(existing_fm.get("base_sha")) or _git_head_sha(resolution.workspace_root)
    eff_formation = str(formation or _scalar_str(existing_fm.get("formation"))).strip()
    eff_summary = _clean_single_line(summary or _scalar_str(existing_fm.get("summary")))

    existing_docs: list[str] = []
    warnings: list[str] = []
    if existed:
        existing_docs = _list_topic_documents_nofollow(resolution.workspace_root, topic_parts, warnings)
    topic_probe_path = resolution.workspace_root.joinpath(*topic_parts)
    ci_fs = _fs_is_case_insensitive(topic_probe_path)
    existing_doc_by_key: dict[str, str] = {
        _fs_rel_key(d, ci_fs=ci_fs): d for d in existing_docs
    }
    effective_validated_docs: list[tuple[str, ...]] = []
    effective_doc_rels: set[str] = set(existing_docs)
    for doc_parts in validated_docs:
        rel = "/".join(doc_parts)
        key = _fs_rel_key(rel, ci_fs=ci_fs)
        if key in existing_doc_by_key:
            continue
        existing_doc_by_key[key] = rel
        effective_doc_rels.add(rel)
        effective_validated_docs.append(doc_parts)
    # Reject file-vs-directory conflicts among existing docs and requested stubs (e.g., 'Notes'
    # alongside 'notes/details.md' on a case-insensitive or Unicode-normalizing volume) BEFORE dry_run.
    file_part_keys: dict[tuple[str, ...], str] = {
        (_fs_rel_key(SUMMARY_FILENAME, ci_fs=ci_fs),): SUMMARY_FILENAME,
    }
    dir_prefix_keys: dict[tuple[str, ...], str] = {}
    for rel in sorted(effective_doc_rels):
        key_parts = tuple(_fs_rel_key(seg, ci_fs=ci_fs) for seg in rel.split("/"))
        file_part_keys[key_parts] = rel
        for depth in range(1, len(key_parts)):
            dir_prefix_keys.setdefault(key_parts[:depth], rel)
    for f_key, f_rel in file_part_keys.items():
        if f_key in dir_prefix_keys:
            raise ResearchPathError(
                f"Conflicting file and directory stub paths: {f_rel!r} vs {dir_prefix_keys[f_key]!r}"
            )
    for doc_parts in effective_validated_docs:
        for depth in range(1, len(doc_parts)):
            anc_parts = (*topic_parts, *doc_parts[:depth])
            anc_exists, anc_is_sym = _lstat_contained_exists(resolution.workspace_root, anc_parts)
            if anc_is_sym:
                raise ResearchPathError(f"Stub parent path is a symbolic link: {'/'.join(anc_parts)}")
            if anc_exists:
                anc_path = resolution.workspace_root.joinpath(*anc_parts)
                if not anc_path.is_dir():
                    raise ResearchPathError(
                        f"Stub parent conflicts with existing non-directory: {'/'.join(doc_parts[:depth])}"
                    )
        leaf_parts = (*topic_parts, *doc_parts)
        leaf_exists, leaf_is_sym = _lstat_contained_exists(resolution.workspace_root, leaf_parts)
        if leaf_is_sym:
            raise ResearchPathError(f"Stub path is a symbolic link: {'/'.join(leaf_parts)}")
        if leaf_exists and resolution.workspace_root.joinpath(*leaf_parts).is_dir():
            raise ResearchPathError(
                f"Stub path conflicts with existing directory: {'/'.join(doc_parts)}"
            )
    planned_doc_rels = sorted(effective_doc_rels)

    # Start from existing_fm so superseded_by and custom keys survive --reuse
    meta: dict[str, Any] = dict(existing_fm)
    meta.update({
        "schema_version": 1,
        "topic_id": topic_id,
        "title": topic_title,
        "date": date_str,
        "status": norm_status,
        "summary": eff_summary,
    })
    if merged_tags:
        meta["tags"] = merged_tags
    if merged_runs:
        meta["run_ids"] = merged_runs
    if base_sha:
        meta["base_sha"] = base_sha
    if eff_formation:
        meta["formation"] = eff_formation
    if planned_doc_rels:
        meta["documents"] = planned_doc_rels
    meta["updated_at"] = utc_now_iso()

    body = existing_body.lstrip("\n") if existing_body.strip() else (
        f"# {topic_title}\n\n"
        f"{eff_summary or '<!-- Summarize key findings, decisions, and references here. -->'}\n"
    )
    summary_content = render_frontmatter(meta) + "\n" + body
    if not summary_content.endswith("\n"):
        summary_content += "\n"
    summary_utf8_len = len(summary_content.encode("utf-8"))
    if summary_utf8_len > MAX_TEXT_READ_BYTES:
        raise ResearchPathError(
            f"{SUMMARY_FILENAME} exceeds {MAX_TEXT_READ_BYTES} byte limit ({summary_utf8_len} bytes)"
        )

    summary_rel = f"{resolution.relative_dir}/{topic_id}/{SUMMARY_FILENAME}"
    created_files: list[str] = []
    if not summary_exists:
        created_files.append(summary_rel)
    for doc_parts in effective_validated_docs:
        full_doc_parts = (*topic_parts, *doc_parts)
        doc_exists, doc_is_sym = _lstat_contained_exists(resolution.workspace_root, full_doc_parts)
        if doc_is_sym:
            raise ResearchPathError(f"Stub path is a symbolic link: {'/'.join(full_doc_parts)}")
        if not doc_exists:
            created_files.append(f"{resolution.relative_dir}/{topic_id}/{'/'.join(doc_parts)}")

    # Validate existing root index sentinel integrity (matching exact on-disk casing such as
    # lowercase index.md on case-sensitive FS) BEFORE dry_run or creating any scaffold files.
    preflight_index_leaf = _resolve_existing_index_leaf(resolution.workspace_root, research_parts)
    try:
        existing_index_raw = read_regular_contained(
            resolution.workspace_root, (*research_parts, preflight_index_leaf),
        ).decode("utf-8", errors="surrogateescape")
    except FileNotFoundError:
        existing_index_raw = None
    if existing_index_raw is not None:
        _validate_index_sentinels(existing_index_raw)

    if dry_run:
        return {
            "ok": True,
            "action": "init",
            "dry_run": True,
            "reused": existed,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "topic_id": topic_id,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "summary_path": summary_rel,
            "created_files": created_files,
            "index_updated": True,
            "warnings": warnings,
        }

    if existing_index_raw is not None:
        cur_topics, _ = _scan_topics(resolution)
        prosp_init_docs = [
            d for d in planned_doc_rels
            if not any(part.startswith(".") for part in d.split("/"))
        ]
        prosp_init_summary_readable = len(summary_content.encode("utf-8")) <= MAX_TEXT_READ_BYTES
        prosp_init_derived_title, prosp_init_derived_summary = (
            _extract_markdown_heading_and_excerpt(body)
            if prosp_init_summary_readable and body
            else ("", "")
        )
        if not prosp_init_derived_title:
            first_md = next((d for d in prosp_init_docs if d.lower().endswith(".md")), "")
            if first_md:
                stub_rels = {"/".join(parts) for parts in effective_validated_docs}
                raw_md = ""
                try:
                    raw_md = read_regular_contained(
                        resolution.workspace_root, (*topic_parts, *first_md.split("/")),
                        max_bytes=256 * 1024,
                    ).decode("utf-8", errors="replace")
                except FileNotFoundError:
                    if first_md in stub_rels:
                        stem_title = Path(first_md).stem.replace("-", " ").replace("_", " ").title()
                        raw_md = f"# {stem_title}\n"
                except ResearchPathError:
                    raw_md = ""
                if raw_md:
                    md_fm, md_body = parse_frontmatter(raw_md)
                    prosp_init_derived_title = _clean_single_line(_scalar_str(md_fm.get("title")), max_len=160)
                    if not prosp_init_derived_title:
                        prosp_init_derived_title, fallback_sum = _extract_markdown_heading_and_excerpt(md_body)
                        if not prosp_init_derived_summary:
                            prosp_init_derived_summary = fallback_sum
        if not prosp_init_derived_title:
            prosp_init_derived_title = norm_slug.replace("-", " ").replace("_", " ").title()
        prosp_init_summary = (
            (eff_summary or prosp_init_derived_summary)
            if prosp_init_summary_readable
            else prosp_init_derived_summary
        )
        prosp_init_title = _clean_single_line(
            (_scalar_str(meta.get("title")) if prosp_init_summary_readable else "")
            or prosp_init_derived_title
            or norm_slug.replace("-", " ").title(),
            max_len=160,
        )
        prospective_init_topic = TopicRecord(
            topic_id=topic_id,
            slug=norm_slug,
            date=date_str,
            title=prosp_init_title,
            status=norm_status if prosp_init_summary_readable else "active",
            summary=prosp_init_summary,
            tags=merged_tags if prosp_init_summary_readable else [],
            run_ids=merged_runs if prosp_init_summary_readable else [],
            base_sha=base_sha if prosp_init_summary_readable else "",
            formation=eff_formation if prosp_init_summary_readable else "",
            documents=prosp_init_docs,
            updated_at=_scalar_str(meta.get("updated_at")) if prosp_init_summary_readable else "",
            relative_path=f"{resolution.relative_dir}/{topic_id}",
            has_summary=prosp_init_summary_readable,
            has_frontmatter=prosp_init_summary_readable,
        )
        prosp_topics = [t for t in cur_topics if t.topic_id != topic_id]
        prosp_topics.append(prospective_init_topic)
        prosp_topics.sort(key=lambda t: t.topic_id)
        prosp_topics.sort(key=lambda t: t.date, reverse=True)
        prosp_rendered = _splice_index_document(existing_index_raw, _render_index_block(prosp_topics), [])
        if existing_index_raw.encode("utf-8", errors="surrogateescape") != prosp_rendered.encode("utf-8", errors="surrogateescape"):
            if not _probe_atomic_exchange_supported(resolution.workspace_root, research_parts):
                raise ResearchPathError(
                    f"Atomic exchange unavailable for conflict-checked update of {resolution.relative_dir}/{preflight_index_leaf}"
                )

    created_topic_ino: tuple[int, int] | None = None
    if not reuse:
        # Atomically claim the brand-new topic directory at the VFS level (and publish SUMMARY.md
        # exclusively) so concurrent non-reuse init calls can never overwrite each other's content.
        mkdir_contained_nofollow(resolution.workspace_root, research_parts)
        rroot_fd = _open_dir_chain_nofollow(resolution.workspace_root, research_parts)
        try:
            try:
                os.mkdir(topic_id, dir_fd=rroot_fd)
            except FileExistsError as exc:
                raise ResearchConflictError(
                    f"Research topic already exists: {resolution.relative_dir}/{topic_id} (pass --reuse to update)"
                ) from exc
            st_topic = os.lstat(topic_id, dir_fd=rroot_fd)
            created_topic_ino = (st_topic.st_dev, st_topic.st_ino)
        finally:
            os.close(rroot_fd)
    else:
        mkdir_contained_nofollow(resolution.workspace_root, topic_parts)
    written_rel_files: list[tuple[str, ...]] = []
    attempted_rel_dirs: set[tuple[str, ...]] = set()
    try:
        atomic_write_contained(
            resolution.workspace_root,
            (*topic_parts, SUMMARY_FILENAME),
            summary_content,
            exclusive=(not reuse),
        )
        written_rel_files.append((SUMMARY_FILENAME,))
        for doc_parts in effective_validated_docs:
            full_doc_parts = (*topic_parts, *doc_parts)
            try:
                fd, _ = open_regular_contained_nofollow(resolution.workspace_root, full_doc_parts)
                os.close(fd)
            except FileNotFoundError:
                for depth in range(1, len(doc_parts)):
                    attempted_rel_dirs.add(doc_parts[:depth])
                stem_title = Path(doc_parts[-1]).stem.replace("-", " ").replace("_", " ").title()
                try:
                    atomic_write_contained(
                        resolution.workspace_root, full_doc_parts, f"# {stem_title}\n", exclusive=True,
                    )
                    written_rel_files.append(doc_parts)
                except ResearchConflictError:
                    if not reuse:
                        raise
    except BaseException:
        if not reuse and created_topic_ino is not None:
            # Surgically roll back ONLY the files created by this call inside the exact topic
            # directory inode we created, then rmdir empty subdirs/topic dir (never rmtree).
            dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
            try:
                rb_root_fd = _open_dir_chain_nofollow(resolution.workspace_root, research_parts)
                try:
                    topic_fd = os.open(topic_id, dir_flags, dir_fd=rb_root_fd)
                    try:
                        cur_st = os.fstat(topic_fd)
                        if (cur_st.st_dev, cur_st.st_ino) == created_topic_ino:
                            for rel_parts in reversed(written_rel_files):
                                p_fd = topic_fd
                                opened_chain: list[int] = []
                                try:
                                    for seg in rel_parts[:-1]:
                                        nxt = os.open(seg, dir_flags, dir_fd=p_fd)
                                        opened_chain.append(nxt)
                                        p_fd = nxt
                                    os.unlink(rel_parts[-1], dir_fd=p_fd)
                                except OSError:
                                    pass
                                finally:
                                    for fd_i in reversed(opened_chain):
                                        os.close(fd_i)
                            sub_dirs: set[tuple[str, ...]] = set(attempted_rel_dirs)
                            for rel_parts in written_rel_files:
                                for depth in range(1, len(rel_parts)):
                                    sub_dirs.add(rel_parts[:depth])
                            for sub in sorted(sub_dirs, key=len, reverse=True):
                                p_fd = topic_fd
                                opened_chain = []
                                try:
                                    for seg in sub[:-1]:
                                        nxt = os.open(seg, dir_flags, dir_fd=p_fd)
                                        opened_chain.append(nxt)
                                        p_fd = nxt
                                    os.rmdir(sub[-1], dir_fd=p_fd)
                                except OSError:
                                    pass
                                finally:
                                    for fd_i in reversed(opened_chain):
                                        os.close(fd_i)
                    finally:
                        os.close(topic_fd)
                    try:
                        cur_lstat = os.lstat(topic_id, dir_fd=rb_root_fd)
                        if (cur_lstat.st_dev, cur_lstat.st_ino) == created_topic_ino:
                            os.rmdir(topic_id, dir_fd=rb_root_fd)
                    except OSError:
                        pass
                finally:
                    os.close(rb_root_fd)
            except OSError:
                pass
        raise

    index_res = sync_index(
        resolution.workspace_root,
        dry_run=False,
        cli_research_dir=resolution.relative_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
    )
    event_id = _emit_research_event(
        ledger,
        run_id,
        "research.initialized",
        {
            "topic_id": topic_id,
            "research_dir": resolution.relative_dir,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "reused": existed,
        },
        subject_sha=base_sha,
        home=home,
    )
    return {
        "ok": True,
        "action": "init",
        "dry_run": False,
        "reused": existed,
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "topic_id": topic_id,
        "topic_path": f"{resolution.relative_dir}/{topic_id}",
        "summary_path": summary_rel,
        "created_files": created_files,
        "index_updated": bool(index_res.get("updated", False)),
        "event_id": event_id,
        "warnings": [*warnings, *index_res.get("warnings", [])],
    }


def list_topics(
    repo_path: str | Path,
    *,
    status: str = "",
    tag: str = "",
    run_id: str = "",
    since: str = "",
    limit: int | None = None,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """List research topics in the repository with optional filters (read-only)."""
    norm_status = str(status or "").strip().lower()
    if norm_status and norm_status not in VALID_TOPIC_STATUSES:
        raise ResearchError(
            f"Invalid status filter {status!r}; expected one of: {', '.join(VALID_TOPIC_STATUSES)}"
        )
    norm_since = _validate_iso_date(since) if str(since or "").strip() else ""
    norm_tag = str(tag or "").strip().lower()
    norm_run = str(run_id or "").strip()

    resolution = resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    topics, warnings = _scan_topics(resolution)
    filtered: list[TopicRecord] = []
    for topic in topics:
        if norm_status and topic.status != norm_status:
            continue
        if norm_tag and norm_tag not in topic.tags:
            continue
        if norm_run and norm_run not in topic.run_ids:
            continue
        if norm_since and (not topic.date or topic.date < norm_since):
            continue
        filtered.append(topic)

    total = len(filtered)
    if limit is not None and limit >= 0:
        filtered = filtered[:limit]

    return {
        "ok": True,
        "action": "list",
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "total": total,
        "topics": [t.to_dict() for t in filtered],
        "warnings": warnings,
    }


def show_topic(
    repo_path: str | Path,
    topic_ref: str,
    *,
    full: bool = False,
    doc: str = "",
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Read a topic's metadata, ``SUMMARY.md``, document inventory, or a specific document."""
    resolution = resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=True,
    )
    topics, warnings = _scan_topics(resolution)
    topic = _find_topic(topics, topic_ref)
    research_parts = tuple(resolution.relative_dir.split("/"))
    topic_parts = (*research_parts, topic.topic_id)

    result: dict[str, Any] = {
        "ok": True,
        "action": "show",
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "topic": topic.to_dict(),
        "warnings": [*warnings, *topic.warnings],
    }

    if doc and doc.strip():
        doc_parts = _validate_topic_subpath(doc, allow_nested=True, forbid_summary=False)
        try:
            raw = read_regular_contained(resolution.workspace_root, (*topic_parts, *doc_parts))
        except FileNotFoundError as exc:
            raise ResearchNotFoundError(
                f"Document {doc!r} not found in topic {topic.topic_id}"
            ) from exc
        doc_rel = "/".join(doc_parts)
        result["doc"] = doc_rel
        result["doc_path"] = f"{topic.relative_path}/{doc_rel}"
        result["doc_content"] = raw.decode("utf-8", errors="replace")
        return result

    summary_markdown = ""
    if topic.has_summary:
        try:
            summary_markdown = read_regular_contained(
                resolution.workspace_root, (*topic_parts, SUMMARY_FILENAME),
            ).decode("utf-8", errors="replace")
        except FileNotFoundError:
            summary_markdown = ""
    result["summary_markdown"] = summary_markdown

    if full:
        docs_content: dict[str, str] = {}
        for doc_rel in topic.documents:
            if not doc_rel.lower().endswith((".md", ".markdown", ".txt")):
                continue
            try:
                raw_doc = read_regular_contained(
                    resolution.workspace_root, (*topic_parts, *doc_rel.split("/")),
                )
                docs_content[doc_rel] = raw_doc.decode("utf-8", errors="replace")
            except (FileNotFoundError, ResearchPathError) as exc:
                result["warnings"].append(f"Skipped document {doc_rel}: {exc}")
        result["documents_content"] = docs_content

    return result


# ---------------------------------------------------------------------------
# Promotion engine (Coordinator-only)
# ---------------------------------------------------------------------------


@dataclass
class _CandidateSource:
    source: str
    default_rel: str
    data: bytes
    sha256: str
    origin: str  # artifact | note | worktree | external


def _read_external_regular_nofollow(path: Path, *, max_bytes: int = MAX_RESEARCH_FILE_BYTES) -> bytes:
    """Open an external regular file with ``O_NOFOLLOW | O_NONBLOCK`` and enforce size cap."""
    raw_str = str(path)
    if "\0" in raw_str:
        raise ResearchPathError(f"Invalid NUL byte in source path: {raw_str!r}")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError as exc:
        raise ResearchNotFoundError(f"Source file not found: {path}") from exc
    except OSError as exc:
        raise ResearchPathError(f"Refusing to open symlink or inaccessible file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ResearchPathError(f"Source path is not a regular file: {path}")
        if info.st_size > max_bytes:
            raise ResearchPathError(f"Source file exceeds {max_bytes} byte limit: {path}")
        chunks: list[bytes] = []
        total = 0
        with os.fdopen(fd, "rb", closefd=False) as stream:
            for chunk in iter(lambda: stream.read(65536), b""):
                total += len(chunk)
                if total > max_bytes:
                    raise ResearchPathError(f"Source file exceeded {max_bytes} byte limit: {path}")
                chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _walk_dir_fd_nofollow(
    root_fd: int,
    base_display: Path,
    *,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
    origin: str = "external",
    rel_prefix_start: tuple[str, ...] = (),
    strip_research_dir: str = "",
) -> None:
    """Recursively collect regular files from an already-opened ``dir_fd`` without following symlinks."""

    def _recurse(dir_fd: int, rel_parts: tuple[str, ...]) -> None:
        try:
            names = sorted(os.listdir(dir_fd))
        except OSError as exc:
            raise ResearchPathError(f"Cannot list source directory {base_display}: {exc}") from exc
        for name in names:
            if name.lower() in _IGNORED_SCRATCH_BASENAMES:
                continue
            rel_next = (*rel_parts, name)
            rel_posix = "/".join(rel_next)
            if _is_sensitive_source_path(rel_posix):
                raise ResearchPathError(f"Refusing to promote sensitive source path: {rel_posix}")
            try:
                st = os.lstat(name, dir_fd=dir_fd)
            except OSError as exc:
                warnings.append(f"Skipped unreadable source entry {rel_posix}: {exc}")
                continue
            if stat.S_ISLNK(st.st_mode):
                raise ResearchPathError(f"Refusing to promote symbolic link inside source directory: {rel_posix}")
            if stat.S_ISDIR(st.st_mode):
                try:
                    sub_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
                except OSError as exc:
                    raise ResearchPathError(f"Cannot traverse source subdirectory {rel_posix}: {exc}") from exc
                try:
                    _recurse(sub_fd, rel_next)
                finally:
                    os.close(sub_fd)
            elif stat.S_ISREG(st.st_mode):
                if strip_research_dir and is_root_index_rel(rel_posix, strip_research_dir):
                    continue
                if len(candidates) >= MAX_PROMOTE_FILES:
                    raise ResearchPathError(
                        f"Promotion exceeds maximum file count ({MAX_PROMOTE_FILES})"
                    )
                try:
                    file_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
                except OSError as exc:
                    raise ResearchPathError(f"Cannot open source file {rel_posix}: {exc}") from exc
                try:
                    info = os.fstat(file_fd)
                    if not stat.S_ISREG(info.st_mode):
                        raise ResearchPathError(f"Source entry is not a regular file: {rel_posix}")
                    if info.st_size > MAX_RESEARCH_FILE_BYTES:
                        raise ResearchPathError(f"Source file exceeds {MAX_RESEARCH_FILE_BYTES} bytes: {rel_posix}")
                    if total_bytes[0] + info.st_size > MAX_PROMOTE_TOTAL_BYTES:
                        raise ResearchPathError(
                            f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)"
                        )
                    chunks: list[bytes] = []
                    size = 0
                    with os.fdopen(file_fd, "rb", closefd=False) as stream:
                        for chunk in iter(lambda: stream.read(65536), b""):
                            size += len(chunk)
                            if size > MAX_RESEARCH_FILE_BYTES or total_bytes[0] + size > MAX_PROMOTE_TOTAL_BYTES:
                                raise ResearchPathError(f"Source file exceeded size cap during read: {rel_posix}")
                            chunks.append(chunk)
                    data = b"".join(chunks)
                    total_bytes[0] += size
                    default_rel = (
                        _strip_research_topic_prefix(rel_posix, strip_research_dir)
                        if strip_research_dir
                        else rel_posix
                    )
                    candidates.append(
                        _CandidateSource(
                            source=str(base_display.joinpath(*rel_next)),
                            default_rel=default_rel,
                            data=data,
                            sha256=hashlib.sha256(data).hexdigest(),
                            origin=origin,
                        )
                    )
                finally:
                    os.close(file_fd)

    _recurse(root_fd, rel_prefix_start)


def _walk_external_dir_nofollow(
    base_dir: Path,
    *,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
) -> None:
    """Open ``base_dir`` with ``O_DIRECTORY | O_NOFOLLOW`` and collect files safely."""
    try:
        root_fd = os.open(base_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError as exc:
        raise ResearchNotFoundError(f"Source directory not found: {base_dir}") from exc
    except OSError as exc:
        raise ResearchPathError(f"Refusing to open symlink or non-directory {base_dir}: {exc}") from exc
    try:
        _walk_dir_fd_nofollow(
            root_fd,
            base_dir,
            candidates=candidates,
            total_bytes=total_bytes,
            warnings=warnings,
            origin="external",
        )
    finally:
        os.close(root_fd)


def _strip_research_topic_prefix(rel_posix: str, research_dir: str) -> str:
    norm = rel_posix.lstrip("/")
    prefix = f"{research_dir}/"
    if norm.startswith(prefix) or norm.casefold().startswith(prefix.casefold()):
        rest = norm[len(prefix) :]
        parts = rest.split("/", 1)
        if len(parts) == 2 and parts[1]:
            return parts[1]
        return rest
    return norm


def _decode_text_variants_for_privacy(name: str, data: bytes) -> list[str]:
    """Decode text payloads (including UTF-16 BOM and text-ext files with NUL bytes) for privacy scanning."""
    if not data:
        return []
    raw_text: str | None = None
    if data.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        raw_text = data.decode("utf-16", errors="replace")
    elif data.startswith((codecs.BOM_UTF32_LE, codecs.BOM_UTF32_BE)):
        raw_text = data.decode("utf-32", errors="replace")
    elif Path(name).suffix.lower() in _TEXT_EXTS:
        raw_text = data.decode("utf-8", errors="replace")
    else:
        sample = data[:8192]
        if b"\x00" in sample:
            return []
        try:
            codecs.getincrementaldecoder("utf-8")().decode(sample, final=False)
        except UnicodeDecodeError:
            return []
        raw_text = data.decode("utf-8", errors="replace")
    if "\x00" not in raw_text:
        return [raw_text]
    return [raw_text.replace("\x00", " "), raw_text.replace("\x00", "")]


def _collect_run_notes(ledger: Any, run_id: str, task_id: str = "") -> list[dict[str, Any]]:
    notes: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    query_all = getattr(ledger, "_all", None)
    if callable(query_all):
        try:
            if task_id:
                rows = query_all(
                    "SELECT note_id, run_id, task_id, attempt_id, author, content, path, created_at "
                    "FROM notes WHERE run_id = ? AND task_id = ? ORDER BY rowid",
                    (run_id, task_id),
                )
            else:
                rows = query_all(
                    "SELECT note_id, run_id, task_id, attempt_id, author, content, path, created_at "
                    "FROM notes WHERE run_id = ? ORDER BY rowid",
                    (run_id,),
                )
            for row in rows:
                rec = dict(row)
                nid = str(rec.get("note_id") or "")
                if nid:
                    seen_ids.add(nid)
                notes.append(rec)
        except Exception:
            pass
    if not notes and hasattr(ledger, "list_events"):
        try:
            events = ledger.list_events(
                run_id,
                event_types=["note.added"],
                task_id=(task_id or None),
                limit=500,
            )
            for ev in events:
                payload = ev.payload if isinstance(ev.payload, dict) else {}
                nid = str(payload.get("note_id") or ev.event_id)
                if nid in seen_ids:
                    continue
                seen_ids.add(nid)
                content = str(payload.get("content") or payload.get("text") or "")
                path_str = str(ev.payload_ref or payload.get("path") or "")
                if not content and path_str:
                    p = Path(path_str)
                    try:
                        content = _read_external_regular_nofollow(p, max_bytes=MAX_TEXT_READ_BYTES).decode(
                            "utf-8", errors="replace",
                        )
                    except ResearchError:
                        content = ""
                if content:
                    notes.append({
                        "note_id": nid,
                        "task_id": ev.task_id,
                        "attempt_id": ev.attempt_id,
                        "author": ev.actor,
                        "content": content,
                        "path": path_str,
                        "created_at": ev.ts,
                    })
        except Exception:
            pass
    return notes


def _collect_from_worktree(
    worktree_path: Path,
    *,
    research_dir: str,
    worktree_paths: Sequence[str],
    include_ignored: bool,
    base_sha: str,
    candidates: list[_CandidateSource],
    total_bytes: list[int],
    warnings: list[str],
) -> None:
    raw_wt = worktree_path.expanduser()
    if raw_wt.is_symlink():
        raise ResearchPathError(f"Refusing to promote from symbolic link worktree: {worktree_path}")
    if not raw_wt.exists():
        raise ResearchNotFoundError(f"Worktree directory not found: {worktree_path}")
    if not raw_wt.is_dir():
        raise ResearchPathError(f"Worktree path is not a directory: {worktree_path}")
    wt = raw_wt.resolve()

    rel_targets: list[str] = []
    if worktree_paths:
        for raw_rel in worktree_paths:
            parts = _validate_worktree_rel_path(raw_rel)
            rel_posix = "/".join(parts)
            if is_root_index_rel(rel_posix, research_dir):
                raise ResearchPathError(f"Refusing to promote generated root index: {rel_posix}")
            if _is_sensitive_source_path(rel_posix):
                raise ResearchPathError(f"Refusing to promote sensitive worktree path: {rel_posix}")
            try:
                parent_fd = _open_dir_chain_nofollow(wt, parts[:-1])
            except FileNotFoundError as exc:
                raise ResearchNotFoundError(f"Worktree path not found: {rel_posix}") from exc
            try:
                try:
                    st = os.lstat(parts[-1], dir_fd=parent_fd)
                except FileNotFoundError as exc:
                    raise ResearchNotFoundError(f"Worktree path not found: {rel_posix}") from exc
                if stat.S_ISLNK(st.st_mode):
                    raise ResearchPathError(f"Refusing to promote symlink from worktree: {rel_posix}")
                if stat.S_ISDIR(st.st_mode):
                    try:
                        sub_fd = os.open(
                            parts[-1], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd,
                        )
                    except OSError as exc:
                        raise ResearchPathError(f"Cannot open worktree subdirectory {rel_posix}: {exc}") from exc
                    try:
                        _walk_dir_fd_nofollow(
                            sub_fd,
                            wt,
                            candidates=candidates,
                            total_bytes=total_bytes,
                            warnings=warnings,
                            origin="worktree",
                            rel_prefix_start=parts,
                            strip_research_dir=research_dir,
                        )
                    finally:
                        os.close(sub_fd)
                elif stat.S_ISREG(st.st_mode):
                    rel_targets.append(rel_posix)
                else:
                    raise ResearchPathError(f"Unsupported worktree entry type: {rel_posix}")
            finally:
                os.close(parent_fd)
    else:
        disc = discover_worktree_research(wt, research_dir=research_dir, base_sha=base_sha)
        seen: set[str] = set()
        buckets = ("committed_new", "dirty_tracked", "untracked", *(("ignored",) if include_ignored else ()))
        for bucket in buckets:
            for rel in disc.get(bucket, ()):
                if is_root_index_rel(rel, disc["research_dir"]):
                    continue
                if rel not in seen:
                    seen.add(rel)
                    rel_targets.append(rel)
        if not rel_targets:
            status_args = [
                "--no-optional-locks", "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all",
            ]
            if include_ignored:
                status_args.append("--ignored")
            res = _run_git(wt, *status_args)
            if res.returncode == 0 and res.stdout:
                for entry in res.stdout.split("\0"):
                    if len(entry) < 4:
                        continue
                    code = entry[:2]
                    rel = entry[3:].lstrip("/")
                    if rel.startswith(".hflow/") or is_root_index_rel(rel, research_dir):
                        continue
                    if rel.endswith("/"):
                        if code == "!!" and include_ignored:
                            dir_parts = tuple(p for p in rel.strip("/").split("/") if p)
                            if dir_parts and not _is_sensitive_source_path(rel):
                                try:
                                    for sub in _walk_contained_rel_files_nofollow(wt, dir_parts, skip_hidden=False):
                                        full_sub = f"{'/'.join(dir_parts)}/{sub}"
                                        if (
                                            full_sub.lower().endswith(".md")
                                            and not is_root_index_rel(full_sub, research_dir)
                                            and full_sub not in seen
                                        ):
                                            seen.add(full_sub)
                                            rel_targets.append(full_sub)
                                except ResearchPathError:
                                    pass
                        continue
                    if not rel.lower().endswith(".md"):
                        continue
                    if rel not in seen:
                        seen.add(rel)
                        rel_targets.append(rel)

    for rel in rel_targets:
        if _is_sensitive_source_path(rel):
            raise ResearchPathError(f"Refusing to promote sensitive worktree path: {rel}")
        if len(candidates) >= MAX_PROMOTE_FILES:
            raise ResearchPathError(f"Promotion exceeds maximum file count ({MAX_PROMOTE_FILES})")
        parts = tuple(p for p in rel.split("/") if p)
        try:
            data = read_regular_contained(
                wt, parts, max_bytes=MAX_RESEARCH_FILE_BYTES, allow_literal_backslash=True,
            )
        except FileNotFoundError:
            warnings.append(f"Skipped missing worktree file: {rel}")
            continue
        if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
            raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
        total_bytes[0] += len(data)
        default_rel = _strip_research_topic_prefix(rel, research_dir)
        candidates.append(
            _CandidateSource(
                source=str(wt.joinpath(*parts)),
                default_rel=default_rel,
                data=data,
                sha256=hashlib.sha256(data).hexdigest(),
                origin="worktree",
            )
        )


def _route_destination_rel(default_rel: str, *, target_name: str, assets_subdir: bool) -> str:
    if target_name:
        parts = _validate_topic_subpath(target_name, allow_nested=True, forbid_summary=False)
        cleaned = "/".join(parts)
        if cleaned.casefold() == SUMMARY_FILENAME.casefold():
            return SUMMARY_FILENAME
        if assets_subdir and len(parts) == 1 and Path(cleaned).suffix.lower() in _ASSETS_MEDIA_EXTS:
            return f"assets/{cleaned}"
        return cleaned
    parts = _validate_topic_subpath(default_rel, allow_nested=True, forbid_summary=False)
    cleaned = "/".join(parts)
    if cleaned.casefold() == SUMMARY_FILENAME.casefold():
        return SUMMARY_FILENAME
    if (
        assets_subdir
        and parts[0].lower() != "assets"
        and Path(cleaned).suffix.lower() in _ASSETS_MEDIA_EXTS
    ):
        return f"assets/{parts[-1]}"
    return cleaned


def _next_renamed_rel(
    workspace_root: Path,
    topic_parts: tuple[str, ...],
    dest_rel: str,
    reserved: set[str],
    reserved_cf: set[str] | None = None,
) -> str:
    dest_path = Path(dest_rel)
    parent_str = dest_path.parent.as_posix()
    prefix = "" if parent_str in ("", ".") else f"{parent_str}/"
    stem = dest_path.stem
    suffix = dest_path.suffix
    taken_cf = {item.casefold() for item in reserved}
    if reserved_cf:
        taken_cf.update(reserved_cf)
    counter = 2
    while True:
        candidate = f"{prefix}{stem}-{counter}{suffix}"
        cand_parts = (*topic_parts, *candidate.split("/"))
        exists, _ = _lstat_contained_exists(workspace_root, cand_parts)
        if candidate not in reserved and candidate.casefold() not in taken_cf and not exists:
            return candidate
        counter += 1


def promote_research(
    repo_path: str | Path,
    *,
    topic_ref: str,
    create_topic: bool = False,
    title: str = "",
    date: str = "",
    from_run: str = "",
    artifact_id: str = "",
    task_id: str = "",
    kind: str = "",
    include_notes: bool = False,
    from_worktree: str | Path | None = None,
    worktree_paths: Sequence[str] = (),
    include_ignored: bool = False,
    from_paths: Sequence[str | Path] = (),
    target_name: str = "",
    assets_subdir: bool = True,
    on_conflict: str = "fail",
    privacy_check: str = "",
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    ledger: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Promote research files from a run, isolated worktree, or external paths into a project topic."""
    if on_conflict not in ("fail", "overwrite", "rename"):
        raise ResearchError(f"Invalid on_conflict mode {on_conflict!r}; expected fail, overwrite, or rename")

    has_source = bool(from_run.strip() or from_worktree is not None or list(from_paths))
    if not has_source:
        raise ResearchError("At least one source is required (--from-run, --from-worktree, or --from)")

    environ = os.environ if env is None else env
    eff_home = _effective_home(home, environ)
    resolution = resolve_research_root(
        repo_path,
        cli_research_dir=cli_research_dir,
        spec_policy=spec_policy,
        home=eff_home,
        env=environ,
        strict_config=True,
    )
    eff_privacy = (
        privacy_check.strip().lower()
        if isinstance(privacy_check, str) and privacy_check.strip()
        else str(resolution.effective_policy.get("privacy_check") or DEFAULT_RESEARCH_PRIVACY_CHECK)
    )
    if eff_privacy not in RESEARCH_PRIVACY_MODES:
        raise ResearchError(
            f"Invalid privacy_check mode {eff_privacy!r}; expected one of: {', '.join(RESEARCH_PRIVACY_MODES)}"
        )

    topics, scan_warnings = _scan_topics(resolution)
    warnings: list[str] = list(scan_warnings)

    topic_created = False
    existing_topic: TopicRecord | None = None
    try:
        existing_topic = _find_topic(topics, topic_ref)
        topic_id = existing_topic.topic_id
        topic_date = existing_topic.date
        topic_slug = existing_topic.slug
    except ResearchNotFoundError:
        if not create_topic:
            raise ResearchNotFoundError(
                f"Research topic not found: {topic_ref!r} (pass --create to initialize it)"
            )
        ref_clean = str(topic_ref or "").strip()
        date_match = _DATE_PREFIX_RE.fullmatch(ref_clean)
        if date_match:
            try:
                prefix_date = _validate_iso_date(date_match.group(1))
                topic_date = _validate_iso_date(date) if date.strip() else prefix_date
                topic_slug = normalize_slug(date_match.group(2), allow_hash_fallback=bool(title))
            except ResearchError:
                topic_date = _validate_iso_date(date)
                topic_slug = normalize_slug(ref_clean, allow_hash_fallback=bool(title))
        else:
            topic_date = _validate_iso_date(date)
            topic_slug = normalize_slug(ref_clean, allow_hash_fallback=bool(title))
        topic_id = f"{topic_date}-{topic_slug}"
        existing_match = next(
            (t for t in topics if t.topic_id.casefold() == topic_id.casefold()),
            None,
        )
        if existing_match is not None:
            existing_topic = existing_match
            topic_id = existing_match.topic_id
            topic_date = existing_match.date or topic_date
            topic_slug = existing_match.slug or topic_slug
            topic_created = False
        else:
            dir_exists, _ = _lstat_contained_exists(
                resolution.workspace_root, (*tuple(resolution.relative_dir.split("/")), topic_id),
            )
            topic_created = not dir_exists

    research_parts = tuple(resolution.relative_dir.split("/"))
    topic_parts = (*research_parts, topic_id)
    verify_contained_dir_nofollow(resolution.workspace_root, topic_parts)

    candidates: list[_CandidateSource] = []
    total_bytes = [0]
    active_ledger = ledger

    # Source 1: --from-run (read-only during Phase 0; RW only on final event write)
    run_id_clean = from_run.strip()
    if run_id_clean:
        if active_ledger is None:
            from . import ledger as ledger_mod

            db_path = (eff_home / "ledger.db") if eff_home is not None else ledger_mod.default_ledger_path()
            if not db_path.is_file():
                raise ResearchNotFoundError(f"Ledger database not found for run {run_id_clean}: {db_path}")
            active_ledger = ledger_mod.Ledger(db_path=db_path, read_only=True)
        run_rec = active_ledger.get_run(run_id_clean)
        if run_rec is None:
            raise ResearchNotFoundError(f"Unknown run: {run_id_clean}")

        manifests = active_ledger.list_manifests(run_id_clean, task_id=(task_id.strip() or None))
        seen_uris: set[str] = set()
        for manifest in manifests:
            if artifact_id.strip() and manifest.manifest_id != artifact_id.strip():
                continue
            for entry in manifest.entries:
                if kind.strip():
                    if entry.kind != kind.strip():
                        continue
                elif not artifact_id.strip():
                    if entry.kind not in RESEARCH_ARTIFACT_KINDS and (
                        entry.kind.startswith(_NON_RESEARCH_UI_PREFIX) or entry.kind in _NON_RESEARCH_AUTO_KINDS
                    ):
                        continue
                uri = str(entry.uri or "").strip()
                if not uri or uri in seen_uris:
                    continue
                seen_uris.add(uri)
                src_path = Path(uri)
                if _is_sensitive_source_path(src_path.name):
                    raise ResearchPathError(f"Refusing to promote sensitive artifact: {src_path.name}")
                if len(candidates) >= MAX_PROMOTE_FILES:
                    raise ResearchPathError(f"Promotion exceeds maximum file count ({MAX_PROMOTE_FILES})")
                try:
                    data = _read_external_regular_nofollow(src_path, max_bytes=MAX_RESEARCH_FILE_BYTES)
                except ResearchNotFoundError:
                    warnings.append(f"Skipped missing artifact file: {uri}")
                    continue
                if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                    raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
                total_bytes[0] += len(data)
                candidates.append(
                    _CandidateSource(
                        source=uri,
                        default_rel=src_path.name,
                        data=data,
                        sha256=hashlib.sha256(data).hexdigest(),
                        origin="artifact",
                    )
                )

        if include_notes:
            for note in _collect_run_notes(active_ledger, run_id_clean, task_id=task_id.strip()):
                content = str(note.get("content") or "").strip()
                if not content:
                    continue
                if len(candidates) >= MAX_PROMOTE_FILES:
                    raise ResearchPathError(f"Promotion exceeds maximum file count ({MAX_PROMOTE_FILES})")
                nid = str(note.get("note_id") or "note")
                ntask = str(note.get("task_id") or "").strip()
                safe_name = f"note-{ntask}-{nid}.md" if ntask else f"{nid}.md"
                safe_name = re.sub(r"[^A-Za-z0-9._-]+", "-", safe_name)
                data = (content + "\n").encode("utf-8")
                if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                    raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
                total_bytes[0] += len(data)
                candidates.append(
                    _CandidateSource(
                        source=str(note.get("path") or f"note:{nid}"),
                        default_rel=safe_name,
                        data=data,
                        sha256=hashlib.sha256(data).hexdigest(),
                        origin="note",
                    )
                )

        # Surviving local attempt worktrees (only when neither --artifact nor --kind restricts selection)
        if not artifact_id.strip() and not kind.strip():
            run_base_sha = str(run_rec.get("base_sha") or "")
            seen_wts: set[Path] = {resolution.workspace_root}
            try:
                attempts = active_ledger.list_attempts(run_id_clean, task_id=(task_id.strip() or None))
            except Exception:
                attempts = []
            for attempt in attempts:
                if str(attempt.get("host") or "local") not in ("", "local"):
                    continue
                raw_wt = attempt.get("work_dir")
                if not isinstance(raw_wt, str) or not raw_wt.strip() or "\0" in raw_wt:
                    continue
                wt_path = Path(raw_wt).expanduser()
                if wt_path.is_symlink() or not wt_path.is_dir():
                    continue
                wt_resolved = wt_path.resolve()
                if wt_resolved in seen_wts:
                    continue
                seen_wts.add(wt_resolved)
                try:
                    disc = discover_worktree_research(
                        wt_resolved, research_dir=resolution.relative_dir, base_sha=run_base_sha,
                    )
                except ResearchError as exc:
                    warnings.append(f"Skipped attempt worktree {wt_resolved.name}: {exc}")
                    continue
                wt_files = list(dict.fromkeys([
                    *disc["committed_new"],
                    *disc["dirty_tracked"],
                    *disc["untracked"],
                    *(disc["ignored"] if include_ignored else ()),
                ]))
                for rel in wt_files:
                    if is_root_index_rel(rel, disc["research_dir"]):
                        continue
                    if _is_sensitive_source_path(rel):
                        raise ResearchPathError(f"Refusing to promote sensitive worktree file: {rel}")
                    if len(candidates) >= MAX_PROMOTE_FILES:
                        raise ResearchPathError(f"Promotion exceeds maximum file count ({MAX_PROMOTE_FILES})")
                    try:
                        data = read_regular_contained(
                            wt_resolved,
                            tuple(p for p in rel.split("/") if p),
                            max_bytes=MAX_RESEARCH_FILE_BYTES,
                            allow_literal_backslash=True,
                        )
                    except (FileNotFoundError, ResearchPathError) as exc:
                        warnings.append(f"Skipped attempt worktree file {rel}: {exc}")
                        continue
                    if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                        raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
                    total_bytes[0] += len(data)
                    candidates.append(
                        _CandidateSource(
                            source=str(wt_resolved / rel),
                            default_rel=_strip_research_topic_prefix(rel, resolution.relative_dir),
                            data=data,
                            sha256=hashlib.sha256(data).hexdigest(),
                            origin="worktree",
                        )
                    )

    # Source 2: --from-worktree
    if from_worktree is not None:
        wt_base_sha = ""
        if not worktree_paths:
            wt_p = Path(from_worktree).expanduser()
            repo_head = _git_head_sha(resolution.workspace_root)
            if repo_head and wt_p.is_dir() and not wt_p.is_symlink():
                wt_res = wt_p.resolve()
                mb = _run_git(wt_res, "merge-base", repo_head, "HEAD")
                if mb.returncode == 0 and mb.stdout.strip():
                    wt_base_sha = mb.stdout.strip()
                else:
                    cat = _run_git(wt_res, "cat-file", "-e", f"{repo_head}^{{commit}}")
                    if cat.returncode == 0:
                        wt_base_sha = repo_head
        _collect_from_worktree(
            Path(from_worktree),
            research_dir=resolution.relative_dir,
            worktree_paths=worktree_paths,
            include_ignored=include_ignored,
            base_sha=wt_base_sha,
            candidates=candidates,
            total_bytes=total_bytes,
            warnings=warnings,
        )

    # Source 3: --from <file|dir>
    for raw_src in from_paths:
        src = Path(raw_src).expanduser()
        if "\0" in str(src):
            raise ResearchPathError(f"Invalid NUL byte in source path: {raw_src!r}")
        try:
            st = os.lstat(src)
        except FileNotFoundError as exc:
            raise ResearchNotFoundError(f"Source path not found: {raw_src}") from exc
        except OSError as exc:
            raise ResearchPathError(f"Cannot stat source path {raw_src}: {exc}") from exc
        if stat.S_ISLNK(st.st_mode):
            raise ResearchPathError(f"Refusing to promote symbolic link: {raw_src}")
        if stat.S_ISDIR(st.st_mode):
            if _is_sensitive_source_path(src.name):
                raise ResearchPathError(f"Refusing to promote sensitive directory: {src.name}")
            _walk_external_dir_nofollow(src, candidates=candidates, total_bytes=total_bytes, warnings=warnings)
        elif stat.S_ISREG(st.st_mode):
            if _is_sensitive_source_path(src.name):
                raise ResearchPathError(f"Refusing to promote sensitive file: {src.name}")
            if len(candidates) >= MAX_PROMOTE_FILES:
                raise ResearchPathError(f"Promotion exceeds maximum file count ({MAX_PROMOTE_FILES})")
            data = _read_external_regular_nofollow(src, max_bytes=MAX_RESEARCH_FILE_BYTES)
            if total_bytes[0] + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                raise ResearchPathError(f"Promotion exceeds maximum total size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
            total_bytes[0] += len(data)
            candidates.append(
                _CandidateSource(
                    source=str(src),
                    default_rel=src.name,
                    data=data,
                    sha256=hashlib.sha256(data).hexdigest(),
                    origin="external",
                )
            )
        else:
            raise ResearchPathError(f"Unsupported source file type: {raw_src}")

    if target_name.strip() and len(candidates) > 1:
        raise ResearchError("--as / target_name can only be used when promoting a single file")

    if not candidates:
        return {
            "ok": True,
            "action": "promote",
            "dry_run": dry_run,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "topic_id": topic_id,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "topic_created": False,
            "privacy_check": eff_privacy,
            "items": [],
            "index_updated": False,
            "event_id": "",
            "warnings": [*warnings, "No matching research files found to promote."],
        }

    # Phase 1: Privacy check across all candidates BEFORE any filesystem mutation
    privacy_failures: list[dict[str, Any]] = []
    item_violations: list[list[str]] = []
    selftest_mod = None
    if eff_privacy in ("block", "warn"):
        from . import selftest as selftest_mod

    for cand in candidates:
        violations: list[str] = []
        if selftest_mod is not None:
            seen_v: set[str] = set()
            for decoded_text in _decode_text_variants_for_privacy(cand.default_rel, cand.data):
                for item in selftest_mod.assert_privacy_clean(
                    decoded_text, strict=True, allow_test_placeholders=False,
                ):
                    if item not in seen_v:
                        seen_v.add(item)
                        violations.append(item)
        item_violations.append(violations)
        if violations:
            if eff_privacy == "block":
                privacy_failures.append({"source": cand.source, "violations": violations})
            else:
                warnings.append(
                    f"Privacy warning in {cand.default_rel}: {', '.join(violations[:5])}"
                )

    if privacy_failures:
        detail = "; ".join(
            f"{entry['source']} ({', '.join(entry['violations'][:3])})"
            for entry in privacy_failures[:5]
        )
        raise ResearchPrivacyError(
            f"Privacy check blocked promotion of {len(privacy_failures)} file(s): {detail}",
            violations=privacy_failures,
        )

    # Phase 2 & 3: Serialize planning, conflict checks, atomic writes, and index sync per repo
    with _research_repo_lock(resolution.workspace_root, eff_home=eff_home, acquire_file_lock=not dry_run):
        if not dry_run:
            # Refresh topic list under the repo lock so concurrent topic creations are visible.
            topics, _ = _scan_topics(resolution)
            if topic_created:
                existing_match = next(
                    (t for t in topics if t.topic_id.casefold() == topic_id.casefold()),
                    None,
                )
                if existing_match is not None:
                    existing_topic = existing_match
                    topic_id = existing_match.topic_id
                    topic_parts = (*research_parts, topic_id)
                    topic_created = False
                else:
                    dir_exists, _ = _lstat_contained_exists(resolution.workspace_root, topic_parts)
                    topic_created = not dir_exists
        return _execute_promote_phases_2_and_3(
            resolution=resolution,
            topics=topics,
            warnings=warnings,
            topic_created=topic_created,
            existing_topic=existing_topic,
            topic_id=topic_id,
            topic_date=topic_date,
            topic_slug=topic_slug,
            research_parts=research_parts,
            topic_parts=topic_parts,
            candidates=candidates,
            item_violations=item_violations,
            selftest_mod=selftest_mod,
            eff_privacy=eff_privacy,
            eff_home=eff_home,
            environ=environ,
            spec_policy=spec_policy,
            active_ledger=active_ledger,
            run_id_clean=run_id_clean,
            title=title,
            target_name=target_name,
            assets_subdir=assets_subdir,
            on_conflict=on_conflict,
            dry_run=dry_run,
        )


def _execute_promote_phases_2_and_3(
    *,
    resolution: ResearchRootResolution,
    topics: list[TopicRecord],
    warnings: list[str],
    topic_created: bool,
    existing_topic: TopicRecord | None,
    topic_id: str,
    topic_date: str,
    topic_slug: str,
    research_parts: tuple[str, ...],
    topic_parts: tuple[str, ...],
    candidates: list[_CandidateSource],
    item_violations: list[list[str]],
    selftest_mod: Any,
    eff_privacy: str,
    eff_home: Path | None,
    environ: Mapping[str, str],
    spec_policy: Any,
    active_ledger: Any,
    run_id_clean: str,
    title: str,
    target_name: str,
    assets_subdir: bool,
    on_conflict: str,
    dry_run: bool,
) -> dict[str, Any]:
    # Phase 2: Destination planning, SHA-256 idempotency, conflict validation, and overwrite superseding
    @dataclass
    class _PlannedWrite:
        dest_rel: str
        cand: _CandidateSource
        status: str
        violations: list[str]
        superseded: bool = False

    planned_writes: list[_PlannedWrite] = []
    reserved_dests: dict[str, str] = {}
    reserved_dest_names: dict[str, str] = {}
    disk_shas: dict[str, str | None] = {}
    active_by_dest: dict[str, list[int]] = {}

    existing_disk_docs = (
        _list_topic_documents_nofollow(resolution.workspace_root, topic_parts, [])
        if not topic_created
        else []
    )
    existing_disk_all = (
        _walk_contained_rel_files_nofollow(
            resolution.workspace_root.resolve(),
            topic_parts,
            skip_hidden=False,
            exclude_top_names=frozenset(),
        )
        if not topic_created
        else []
    )
    existing_disk_cf: dict[str, str] = {}
    for doc in existing_disk_all:
        key = doc.casefold()
        if key not in existing_disk_cf or doc == SUMMARY_FILENAME:
            existing_disk_cf[key] = doc

    disk_bytes_by_key: dict[str, bytes | None] = {}
    _auto_summary_fm_keys = frozenset({
        "schema_version", "topic_id", "title", "date", "status",
        "summary", "run_ids", "base_sha", "documents", "updated_at",
    })
    _auto_rewritten_summary_keys = frozenset({
        "topic_id", "documents", "updated_at", "run_ids", "base_sha", "schema_version",
    })

    def _norm_summary_body(text: str) -> str:
        return text.replace("\r\n", "\n").replace("\r", "\n").strip("\n").lstrip("\ufeff").strip("\n")

    def _summary_matches_promoted_disk(existing_raw: bytes | None, cand_raw: bytes) -> bool:
        if existing_raw is None or len(existing_raw) > MAX_TEXT_READ_BYTES:
            return False
        try:
            disk_text = existing_raw.decode("utf-8")
            cand_text = cand_raw.decode("utf-8")
        except UnicodeDecodeError:
            return False
        disk_fm, disk_body = parse_frontmatter(disk_text)
        cand_fm, cand_body = parse_frontmatter(cand_text)
        if not disk_fm:
            return False
        if set(disk_fm.keys()) - _auto_summary_fm_keys - set(cand_fm.keys()):
            return False
        cand_body_norm = _norm_summary_body(cand_body)
        disk_body_norm = _norm_summary_body(disk_body)
        if cand_body_norm.strip():
            if disk_body_norm != cand_body_norm:
                return False
        else:
            expected_title = _clean_single_line(
                title
                or _scalar_str(cand_fm.get("title"))
                or (existing_topic.title if existing_topic else topic_slug.replace("-", " ").title()),
                max_len=160,
            )
            expected_stub = _norm_summary_body(
                f"# {expected_title}\n\n"
                "<!-- Summarize key findings, decisions, and references here. -->"
            )
            if disk_body_norm != expected_stub:
                return False
        if cand_fm:
            for key, val in cand_fm.items():
                if key in _auto_rewritten_summary_keys:
                    continue
                if disk_fm.get(key) != val:
                    return False
            return True
        return (
            not _scalar_str(disk_fm.get("summary"))
            and (_scalar_str(disk_fm.get("status")).lower() or "active") == "active"
        )

    for cand, violations in zip(candidates, item_violations):
        dest_rel = _route_destination_rel(
            cand.default_rel, target_name=target_name.strip(), assets_subdir=assets_subdir,
        )
        dest_key = dest_rel.casefold()
        disk_rel = existing_disk_cf.get(dest_key, dest_rel)
        dest_parts = (*topic_parts, *disk_rel.split("/"))
        dest_repo_rel = f"{resolution.relative_dir}/{topic_id}/{dest_rel}"

        if dest_key not in disk_shas:
            try:
                existing_bytes = read_regular_contained(
                    resolution.workspace_root, dest_parts, max_bytes=MAX_RESEARCH_FILE_BYTES,
                )
                disk_bytes_by_key[dest_key] = existing_bytes
                disk_shas[dest_key] = hashlib.sha256(existing_bytes).hexdigest()
            except FileNotFoundError:
                disk_bytes_by_key[dest_key] = None
                disk_shas[dest_key] = None
            except ResearchPathError:
                # Allow --overwrite recovery when an existing destination regular file exceeds
                # MAX_RESEARCH_FILE_BYTES (100 MiB); symlinks/special files still raise.
                try:
                    d_fd, d_info = open_regular_contained_nofollow(resolution.workspace_root, dest_parts)
                    os.close(d_fd)
                except FileNotFoundError:
                    disk_bytes_by_key[dest_key] = None
                    disk_shas[dest_key] = None
                else:
                    if d_info.st_size > MAX_RESEARCH_FILE_BYTES:
                        disk_bytes_by_key[dest_key] = None
                        disk_shas[dest_key] = f"oversized:{d_info.st_size}"
                    else:
                        raise

        existing_sha = reserved_dests[dest_key] if dest_key in reserved_dests else disk_shas[dest_key]
        idx = len(planned_writes)

        if existing_sha is not None:
            # Never allow promoting a run artifact onto its own storage inode (e.g. project-local
            # HFLOW_HOME overlapping the research destination), which would let prune unlink the only copy.
            if cand.origin == "artifact" and cand.source:
                try:
                    src_st = os.lstat(Path(cand.source))
                    dst_st = os.lstat(resolution.workspace_root.joinpath(*topic_parts, *disk_rel.split("/")))
                    if (src_st.st_dev, src_st.st_ino) == (dst_st.st_dev, dst_st.st_ino):
                        raise ResearchPathError(
                            f"Refusing to promote run artifact onto its own storage path: {dest_repo_rel}"
                        )
                except OSError:
                    pass
            is_idempotent_summary = (
                dest_key == SUMMARY_FILENAME.casefold()
                and dest_key not in reserved_dests
                and disk_rel == SUMMARY_FILENAME
                and _summary_matches_promoted_disk(disk_bytes_by_key.get(dest_key), cand.data)
            )
            if existing_sha == cand.sha256 or is_idempotent_summary:
                dest_rel = reserved_dest_names.get(dest_key, disk_rel)
                status = "unchanged"
                active_by_dest.setdefault(dest_key, []).append(idx)
            elif on_conflict == "fail":
                raise ResearchConflictError(
                    f"Destination file already exists with different content: {dest_repo_rel} "
                    "(use --overwrite or --rename-on-conflict)"
                )
            elif on_conflict == "overwrite":
                for prev_idx in active_by_dest.get(dest_key, ()):
                    planned_writes[prev_idx].status = "superseded"
                    planned_writes[prev_idx].superseded = True
                if dest_key in existing_disk_cf and dest_key != SUMMARY_FILENAME.casefold():
                    # Reuse the existing on-disk casing so overwrite replaces one file on case-sensitive FS too.
                    dest_rel = existing_disk_cf[dest_key]
                active_by_dest[dest_key] = [idx]
                status = "would_overwrite" if dry_run else "overwritten"
            else:
                dest_rel = _next_renamed_rel(
                    resolution.workspace_root,
                    topic_parts,
                    dest_rel,
                    set(reserved_dest_names.values()),
                    reserved_cf=set(reserved_dests.keys()) | set(existing_disk_cf.keys()),
                )
                dest_key = dest_rel.casefold()
                disk_shas.setdefault(dest_key, None)
                status = "would_create" if dry_run else "renamed"
                active_by_dest.setdefault(dest_key, []).append(idx)
        else:
            status = "would_create" if dry_run else "created"
            active_by_dest.setdefault(dest_key, []).append(idx)

        reserved_dests[dest_key] = cand.sha256
        reserved_dest_names[dest_key] = dest_rel
        planned_writes.append(_PlannedWrite(dest_rel, cand, status, violations, superseded=False))

    items_out = [
        {
            "source": plan.cand.source,
            "origin": plan.cand.origin,
            "dest": f"{resolution.relative_dir}/{topic_id}/{plan.dest_rel}",
            "sha256": plan.cand.sha256,
            "size_bytes": len(plan.cand.data),
            "status": plan.status,
            "superseded": plan.superseded,
            "surviving": not plan.superseded,
            "privacy_violations": plan.violations,
        }
        for plan in planned_writes
    ]

    # Phase 2b: Pre-render prospective SUMMARY.md & INDEX.md row and run privacy scan BEFORE any writes
    summary_parts = (*topic_parts, SUMMARY_FILENAME)
    has_sum_on_disk = False
    existing_summary_oversized = False
    raw_summary_disk_bytes = b""
    raw_summary_disk = ""
    if not topic_created:
        try:
            raw_summary_disk_bytes = read_regular_contained(
                resolution.workspace_root, summary_parts,
            )
            raw_summary_disk = raw_summary_disk_bytes.decode("utf-8", errors="replace")
            has_sum_on_disk = True
        except FileNotFoundError:
            has_sum_on_disk = False
        except ResearchPathError:
            # Distinguish a manually placed oversized (>16 MiB) SUMMARY.md regular file from
            # symlinks/special files so oversized summaries never brick follow-up promotions.
            try:
                s_fd, s_info = open_regular_contained_nofollow(resolution.workspace_root, summary_parts)
                os.close(s_fd)
            except FileNotFoundError:
                has_sum_on_disk = False
            else:
                if s_info.st_size > MAX_TEXT_READ_BYTES:
                    existing_summary_oversized = True
                    has_sum_on_disk = True
                else:
                    raise

    promoted_summary_plan = next(
        (
            plan for plan in reversed(planned_writes)
            if not plan.superseded
            and plan.status != "unchanged"
            and plan.dest_rel.casefold() == SUMMARY_FILENAME.casefold()
        ),
        None,
    )
    if promoted_summary_plan is not None:
        raw_summary = promoted_summary_plan.cand.data.decode("utf-8", errors="replace")
        fm, body = parse_frontmatter(raw_summary)
        has_sum = True
    elif has_sum_on_disk and not existing_summary_oversized:
        raw_summary = raw_summary_disk
        fm, body = parse_frontmatter(raw_summary)
        has_sum = True
    else:
        raw_summary, fm, body, has_sum = "", {}, "", False
        if existing_summary_oversized:
            warnings.append(
                f"Skipped updating oversized {SUMMARY_FILENAME} (exceeds {MAX_TEXT_READ_BYTES} bytes)"
            )

    prospective_docs = sorted(
        set(existing_disk_docs)
        | {
            plan.dest_rel
            for plan in planned_writes
            if not plan.superseded
            and plan.dest_rel.casefold() != SUMMARY_FILENAME.casefold()
            and not any(part.startswith(".") for part in plan.dest_rel.split("/"))
        }
    )
    prior_runs = _dedup_str_list(fm.get("run_ids"))
    prior_docs = _dedup_str_list(fm.get("documents"))
    merged_runs = _dedup_str_list([*prior_runs, *([run_id_clean] if run_id_clean else [])])
    topic_title_str = _clean_single_line(
        title
        or _scalar_str(fm.get("title"))
        or (existing_topic.title if existing_topic else topic_slug.replace("-", " ").title()),
        max_len=160,
    )
    wrote_any_planned = any(
        not plan.superseded
        and plan.status != "unchanged"
        and disk_shas.get(plan.dest_rel.casefold()) != plan.cand.sha256
        for plan in planned_writes
    )

    updated_fm: dict[str, Any] = {}
    prospective_summary = ""
    meta_changed = False
    summary_body = ""
    if has_sum or topic_created:
        updated_fm = dict(fm)
        updated_fm.setdefault("schema_version", 1)
        updated_fm["topic_id"] = topic_id
        updated_fm.setdefault("title", topic_title_str)
        updated_fm.setdefault("date", topic_date)
        updated_fm.setdefault("status", existing_topic.status if existing_topic else "active")
        updated_fm.setdefault("summary", _scalar_str(fm.get("summary")))
        if merged_runs:
            updated_fm["run_ids"] = merged_runs
        if topic_created and not updated_fm.get("base_sha"):
            head_sha = _git_head_sha(resolution.workspace_root)
            if head_sha:
                updated_fm["base_sha"] = head_sha
        updated_fm["documents"] = prospective_docs
        meta_changed = (
            wrote_any_planned
            or topic_created
            or merged_runs != prior_runs
            or prospective_docs != prior_docs
        )
        if meta_changed:
            updated_fm["updated_at"] = utc_now_iso()
        cleaned_body = body.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n").lstrip("\n")
        summary_body = cleaned_body if cleaned_body.strip() else (
            f"# {topic_title_str}\n\n"
            "<!-- Summarize key findings, decisions, and references here. -->\n"
        )
        prospective_summary = render_frontmatter(updated_fm) + "\n" + summary_body
        if not prospective_summary.endswith("\n"):
            prospective_summary += "\n"

    will_write_summary = (has_sum or topic_created) and (
        meta_changed or not has_sum_on_disk or promoted_summary_plan is not None
    )
    prospective_summary_utf8_len = len(prospective_summary.encode("utf-8")) if will_write_summary else 0
    if will_write_summary and prospective_summary_utf8_len > MAX_TEXT_READ_BYTES:
        raise ResearchPathError(
            f"{SUMMARY_FILENAME} exceeds {MAX_TEXT_READ_BYTES} byte limit "
            f"({prospective_summary_utf8_len} bytes)"
        )
    if will_write_summary:
        prosp_summary_readable = True
    elif has_sum_on_disk and not existing_summary_oversized:
        prosp_summary_readable = len(raw_summary_disk_bytes) <= MAX_TEXT_READ_BYTES
    else:
        prosp_summary_readable = False
    topic_dir_date = ""
    _tdm = _DATE_PREFIX_RE.fullmatch(topic_id)
    if _tdm:
        try:
            date_cls.fromisoformat(_tdm.group(1))
            topic_dir_date = _tdm.group(1)
        except ValueError:
            pass
    prosp_status = (
        _scalar_str(updated_fm.get("status")).lower()
        if prosp_summary_readable
        else "active"
    ) or "active"
    if prosp_status not in VALID_TOPIC_STATUSES:
        prosp_status = "active"
    prosp_fm_title = _scalar_str(updated_fm.get("title")) if prosp_summary_readable else ""
    prosp_fm_summary = _scalar_str(updated_fm.get("summary")) if prosp_summary_readable else ""
    prosp_derived_title, prosp_derived_summary = (
        _extract_markdown_heading_and_excerpt(summary_body)
        if prosp_summary_readable and summary_body
        else ("", "")
    )
    if not prosp_derived_title:
        first_md = next((d for d in prospective_docs if d.lower().endswith(".md")), "")
        if first_md:
            planned_first = next(
                (p for p in reversed(planned_writes) if not p.superseded and p.dest_rel == first_md),
                None,
            )
            raw_md = ""
            if planned_first is not None:
                # Match _scan_topics' exact 256 KiB read cap so preflight never predicts a derived
                # title/summary that _scan_topics will skip on oversized replacement notes.
                if len(planned_first.cand.data) <= 256 * 1024:
                    raw_md = planned_first.cand.data.decode("utf-8", errors="replace")
            else:
                try:
                    raw_md = read_regular_contained(
                        resolution.workspace_root, (*topic_parts, *first_md.split("/")),
                        max_bytes=256 * 1024,
                    ).decode("utf-8", errors="replace")
                except (FileNotFoundError, ResearchPathError):
                    raw_md = ""
            if raw_md:
                md_fm, md_body = parse_frontmatter(raw_md)
                prosp_derived_title = _clean_single_line(_scalar_str(md_fm.get("title")), max_len=160)
                if not prosp_derived_title:
                    prosp_derived_title, fallback_sum = _extract_markdown_heading_and_excerpt(md_body)
                    if not prosp_derived_summary:
                        prosp_derived_summary = fallback_sum
    if not prosp_derived_title:
        prosp_derived_title = topic_slug.replace("-", " ").replace("_", " ").title()
    prosp_title = _clean_single_line(
        (prosp_fm_title or prosp_derived_title or topic_title_str)
        if prosp_summary_readable
        else prosp_derived_title,
        max_len=160,
    )
    prosp_summary = _clean_single_line(prosp_fm_summary) if prosp_fm_summary else prosp_derived_summary
    prosp_tags = _dedup_str_list(
        updated_fm.get("tags") if prosp_summary_readable else (),
        lowercase=True,
    )
    prospective_topic = TopicRecord(
        topic_id=topic_id,
        slug=topic_slug,
        date=(_scalar_str(updated_fm.get("date")) if prosp_summary_readable else "") or topic_dir_date,
        title=prosp_title,
        status=prosp_status,
        summary=prosp_summary,
        tags=prosp_tags,
        run_ids=merged_runs if prosp_summary_readable else [],
        base_sha=_scalar_str(updated_fm.get("base_sha")) if prosp_summary_readable else "",
        formation=_scalar_str(updated_fm.get("formation")) if prosp_summary_readable else "",
        documents=prospective_docs,
        updated_at=_scalar_str(updated_fm.get("updated_at")) if prosp_summary_readable else "",
        relative_path=f"{resolution.relative_dir}/{topic_id}",
        has_summary=prosp_summary_readable,
        has_frontmatter=bool(updated_fm) if prosp_summary_readable else False,
    )
    prospective_all_topics = [t for t in topics if t.topic_id != topic_id]
    prospective_all_topics.append(prospective_topic)
    prospective_all_topics.sort(key=lambda t: t.topic_id)
    prospective_all_topics.sort(key=lambda t: t.date, reverse=True)
    prospective_index_block = _render_index_block(prospective_all_topics)

    # Pre-check existing root index sentinel integrity (matching exact on-disk casing such as
    # lowercase index.md on case-sensitive FS) BEFORE privacy/dry_run or any writes.
    preflight_index_leaf = _resolve_existing_index_leaf(resolution.workspace_root, research_parts)
    try:
        existing_index_raw = read_regular_contained(
            resolution.workspace_root, (*research_parts, preflight_index_leaf),
        ).decode("utf-8", errors="surrogateescape")
    except FileNotFoundError:
        existing_index_raw = None
    if existing_index_raw is not None:
        _validate_index_sentinels(existing_index_raw)

    if selftest_mod is not None:
        meta_targets: list[tuple[str, str]] = [
            ("metadata:topic_id", topic_id),
            ("metadata:title", title),
            ("metadata:title", prosp_title),
            ("metadata:summary", prosp_summary),
            ("metadata:tags", "\n".join(prosp_tags)),
        ]
        if prospective_summary:
            meta_targets.append((SUMMARY_FILENAME, prospective_summary))
        meta_targets.append((INDEX_FILENAME, prospective_index_block))

        meta_violations_by_source: dict[str, list[str]] = {}
        for label, text_val in meta_targets:
            if not text_val:
                continue
            found = selftest_mod.assert_privacy_clean(
                text_val, strict=True, allow_test_placeholders=False,
            )
            if not found:
                continue
            bucket = meta_violations_by_source.setdefault(label, [])
            for v in found:
                if v not in bucket:
                    bucket.append(v)

        if meta_violations_by_source:
            if eff_privacy == "block":
                meta_failures = [
                    {"source": label, "violations": vlist}
                    for label, vlist in meta_violations_by_source.items()
                ]
                detail = "; ".join(
                    f"{entry['source']} ({', '.join(entry['violations'][:3])})"
                    for entry in meta_failures[:5]
                )
                raise ResearchPrivacyError(
                    f"Privacy check blocked promotion due to unsafe metadata ({len(meta_failures)}): {detail}",
                    violations=meta_failures,
                )
            for label, vlist in meta_violations_by_source.items():
                warnings.append(f"Privacy warning in {label}: {', '.join(vlist[:5])}")

    # Deduplicate surviving items per case-folded destination and pre-plan byte-bounded
    # research.promoted event payloads BEFORE any writes so ledger's 16 KiB cap can never truncate.
    surviving_by_dest: dict[str, dict[str, Any]] = {}
    for item in items_out:
        if item["surviving"]:
            surviving_by_dest[item["dest"].casefold()] = item
    surviving_event_items = list(surviving_by_dest.values())

    def _build_promotion_payload(chunk_items: list[dict[str, Any]], *, include_sources: bool = True) -> dict[str, Any]:
        payload_obj: dict[str, Any] = {
            "topic_id": topic_id,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "promoted_files": [it["dest"] for it in chunk_items],
            "sha256s": [it["sha256"] for it in chunk_items],
        }
        if include_sources:
            payload_obj["source_uris"] = [it["source"] for it in chunk_items]
        return payload_obj

    def _payload_utf8_bytes(obj: dict[str, Any]) -> int:
        return len(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))

    promotion_payloads: list[dict[str, Any]] = []
    if run_id_clean and surviving_event_items:
        cur_chunk: list[dict[str, Any]] = []
        for item in surviving_event_items:
            cand_chunk = [*cur_chunk, item]
            if (
                len(cand_chunk) <= _PROMOTE_EVENT_CHUNK_SIZE
                and _payload_utf8_bytes(_build_promotion_payload(cand_chunk, include_sources=True))
                <= _PROMOTE_EVENT_MAX_PAYLOAD_BYTES
            ):
                cur_chunk = cand_chunk
                continue
            if cur_chunk:
                promotion_payloads.append(_build_promotion_payload(cur_chunk, include_sources=True))
                cur_chunk = []
            single_with_src = _build_promotion_payload([item], include_sources=True)
            if _payload_utf8_bytes(single_with_src) <= _PROMOTE_EVENT_MAX_PAYLOAD_BYTES:
                cur_chunk = [item]
                continue
            single_min = _build_promotion_payload([item], include_sources=False)
            if _payload_utf8_bytes(single_min) <= _PROMOTE_EVENT_MAX_PAYLOAD_BYTES:
                promotion_payloads.append(single_min)
                continue
            raise ResearchError(
                f"Promoted destination record exceeds 12 KiB promotion event payload budget: {item['dest']}"
            )
        if cur_chunk:
            promotion_payloads.append(_build_promotion_payload(cur_chunk, include_sources=True))

    # Pre-validate every planned promotion payload against ledger.shrink_event_payload BEFORE
    # writing any files or updating INDEX.md so a payload can never be published and then truncated.
    if promotion_payloads:
        from . import ledger as ledger_mod

        for payload_obj in promotion_payloads:
            shrunk = ledger_mod.shrink_event_payload(dict(payload_obj))
            if not isinstance(shrunk, dict) or shrunk.get("truncated") or shrunk != payload_obj:
                raise ResearchError(
                    "Planned research.promoted ledger event would be truncated; aborting before writes"
                )

    if dry_run:
        any_mutation = topic_created or any(
            not plan.superseded and plan.status != "unchanged" for plan in planned_writes
        )
        return {
            "ok": True,
            "action": "promote",
            "dry_run": True,
            "repo_root": str(resolution.workspace_root),
            "research_dir": resolution.relative_dir,
            "root_source": resolution.source,
            "topic_id": topic_id,
            "topic_path": f"{resolution.relative_dir}/{topic_id}",
            "topic_created": topic_created,
            "privacy_check": eff_privacy,
            "items": items_out,
            "index_updated": any_mutation,
            "event_id": "",
            "warnings": warnings,
        }

    # Phase 3: Commit writes atomically (skip superseded items so only surviving payloads are written).
    # Preflight filesystem atomic-exchange support BEFORE mutating any topic files ONLY when an
    # existing INDEX.md will actually be rewritten (idempotent no-op promotions do not rewrite it).
    if existing_index_raw is not None:
        prospective_index_rendered = _splice_index_document(existing_index_raw, prospective_index_block, [])
        if existing_index_raw.encode("utf-8", errors="surrogateescape") != prospective_index_rendered.encode("utf-8", errors="surrogateescape"):
            if not _probe_atomic_exchange_supported(resolution.workspace_root, research_parts):
                raise ResearchPathError(
                    f"Atomic exchange unavailable for conflict-checked update of {resolution.relative_dir}/{preflight_index_leaf}"
                )

    mkdir_contained_nofollow(resolution.workspace_root, topic_parts)
    if topic_created and run_id_clean:
        _emit_research_event(
            active_ledger,
            run_id_clean,
            "research.initialized",
            {
                "topic_id": topic_id,
                "research_dir": resolution.relative_dir,
                "topic_path": f"{resolution.relative_dir}/{topic_id}",
                "reused": False,
            },
            subject_sha=_git_head_sha(resolution.workspace_root),
            home=eff_home,
        )

    # Hold the shared ledger I/O lock across file publication + research.promoted SQLite commits
    # so concurrent prune --apply (which holds LOCK_EX around its final live check + delete) can
    # never race between writing destination files and committing their SQLite protection events.
    from contextlib import nullcontext

    promo_lock_cm: Any = nullcontext()
    if run_id_clean:
        from . import ledger as ledger_mod

        lock_db_path: Path | None = None
        if active_ledger is not None and getattr(active_ledger, "db_path", None):
            lock_db_path = Path(active_ledger.db_path)
        elif eff_home is not None:
            lock_db_path = Path(eff_home).expanduser().resolve() / "ledger.db"
        else:
            lock_db_path = ledger_mod.default_ledger_path()
        if lock_db_path is not None:
            promo_lock_cm = ledger_mod.ledger_io_lock(lock_db_path, exclusive=False)

    event_ids: list[str] = []
    with promo_lock_cm:
        for plan in planned_writes:
            if plan.superseded or plan.status == "unchanged":
                continue
            dest_key = plan.dest_rel.casefold()
            if will_write_summary and dest_key == SUMMARY_FILENAME.casefold():
                continue
            if disk_shas.get(dest_key) == plan.cand.sha256:
                continue
            atomic_write_contained(
                resolution.workspace_root,
                (*topic_parts, *plan.dest_rel.split("/")),
                plan.cand.data,
                exclusive=(on_conflict != "overwrite" and plan.status in ("created", "renamed")),
            )

        if will_write_summary:
            summary_exclusive = (not has_sum_on_disk) and (on_conflict != "overwrite")
            atomic_write_contained(
                resolution.workspace_root,
                summary_parts,
                prospective_summary,
                exclusive=summary_exclusive,
            )

        # Record research.promoted events IMMEDIATELY after topic files are published (and BEFORE
        # sync_index) while still holding the shared ledger lock so prune cannot delete written files.
        if run_id_clean:
            for payload_obj in promotion_payloads:
                eid = _emit_research_event(
                    active_ledger,
                    run_id_clean,
                    "research.promoted",
                    payload_obj,
                    home=eff_home,
                    reject_truncated=True,
                )
                if eid:
                    event_ids.append(eid)

    index_res = sync_index(
        resolution.workspace_root,
        dry_run=False,
        cli_research_dir=resolution.relative_dir,
        spec_policy=spec_policy,
        home=eff_home,
        env=environ,
    )

    return {
        "ok": True,
        "action": "promote",
        "dry_run": False,
        "repo_root": str(resolution.workspace_root),
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "topic_id": topic_id,
        "topic_path": f"{resolution.relative_dir}/{topic_id}",
        "topic_created": topic_created,
        "privacy_check": eff_privacy,
        "items": items_out,
        "index_updated": bool(index_res.get("updated", False)),
        "event_id": event_ids[0] if event_ids else "",
        "event_ids": event_ids,
        "warnings": [*warnings, *index_res.get("warnings", [])],
    }


# ---------------------------------------------------------------------------
# Worker prompt directive & bounded INDEX.md continuity context builders
# ---------------------------------------------------------------------------


def _resolve_runner_cli(runner: str) -> str:
    raw = (runner or "").strip()
    if not raw:
        return ""
    base = raw.partition(":")[0].strip().lower()
    if base == "mock":
        return "mock"
    slot = canonical_slot(base)
    rule = DEFAULT_SLOT_RULES.get(slot)
    if rule is not None:
        return rule.cli
    if base.startswith("cursor") or base in ("opus", "sonnet", "glm", "glm-5.2"):
        return "cursor-agent"
    for prefix in ("agy", "codex", "claude", "grok", "omp"):
        if base == prefix or base.startswith(f"{prefix}-"):
            return prefix
    return base


def _is_qa_fix_role(role: str | None) -> bool:
    return str(role or "").strip().lower() in ("qa_fix", "qa-fix")


def _escape_glob_literal(path_str: str) -> str:
    """Escape glob metacharacters so a literal directory path is matched literally by _ScopePattern."""
    out: list[str] = []
    for ch in path_str:
        if ch in ("*", "?", "["):
            out.append(f"[{ch}]")
        else:
            out.append(ch)
    return "".join(out)


def _classify_research_write_scope(
    allowed_paths: Sequence[str],
    research_dir: str,
) -> tuple[str, list[str]]:
    """Classify worker write scope relative to ``research_dir``: ``'dir'``, ``'files'``, or ``'none'``.

    Uses exact NFA inclusion against the escaped literal ``research_dir`` so glob
    metacharacters in custom research roots and meaningful whitespace in scopes are
    never misinterpreted.
    """
    non_empty_raw = [str(raw or "") for raw in allowed_paths if str(raw or "")]
    if not non_empty_raw:
        return "dir", []

    entries: list[tuple[str, bool]] = []
    for text in non_empty_raw:
        if text.startswith("/") or "\\" in text or "\0" in text or ntpath.splitdrive(text)[0]:
            continue  # Invalid absolute/backslash scope pattern: fail closed instead of normalizing to relative.
        trailing_slash = text.endswith("/")
        raw_parts = [p for p in text.split("/") if p and p != "."]
        if any(p == ".." for p in raw_parts):
            continue
        if not raw_parts:
            return "dir", []  # "." or "./" covers the entire repo
        entries.append(("/".join(raw_parts), trailing_slash))
    if not entries:
        return "none", []

    target = research_dir.strip("/")
    escaped_target = _escape_glob_literal(target)
    try:
        from . import memory as memory_mod
    except Exception:
        memory_mod = None

    def _covers_full_research_root(pattern: str) -> bool:
        if memory_mod is not None:
            try:
                # Exact NFA inclusion: True iff EVERY path under literal target/** matches pattern.
                return not bool(memory_mod._scope_search([f"{escaped_target}/**"], [pattern], outside=True))
            except Exception:
                return False
        if pattern in ("*", "**"):
            return True
        target_has_glob = any(ch in target for ch in "*?[")
        if not target_has_glob and (pattern == target or pattern == f"{target}/**"):
            return True
        if target.startswith(f"{pattern}/") and not any(ch in pattern for ch in "*?["):
            return True
        return False

    def _overlaps_target(pattern: str) -> bool:
        if memory_mod is not None:
            try:
                return bool(memory_mod.paths_overlap([pattern], [escaped_target, f"{escaped_target}/**"]))
            except Exception:
                return False
        return (
            pattern in ("*", "**")
            or pattern == target
            or pattern.startswith(f"{target}/")
            or target.startswith(f"{pattern}/")
        )

    matched_scopes: list[str] = []
    for pattern, trailing_slash in entries:
        if not _overlaps_target(pattern):
            continue
        if _covers_full_research_root(pattern):
            return "dir", [pattern]
        display = f"{pattern}/" if trailing_slash else pattern
        if display not in matched_scopes:
            matched_scopes.append(display)

    if matched_scopes:
        return "files", matched_scopes
    return "none", []


def _allowed_paths_cover_research_dir(allowed_paths: Sequence[str], research_dir: str) -> bool:
    mode, _ = _classify_research_write_scope(allowed_paths, research_dir)
    return mode == "dir"


def build_worker_research_persistence_directive(
    *,
    research_dir: str = DEFAULT_RESEARCH_DIR,
    runner: str = "",
    role: str = "worker",
    readonly: bool = False,
    allowed_paths: Sequence[str] = (),
    topic_dir: str = "",
    is_v1: bool = False,
) -> str:
    """Build mandatory role- and scope-aware research persistence instructions for workers.

    Returns ``""`` for ``mock`` runners so mock tests stay untouched.
    """
    if _resolve_runner_cli(runner) == "mock":
        return ""
    norm_dir = normalize_research_root_dir(research_dir) or DEFAULT_RESEARCH_DIR

    if _is_qa_fix_role(role):
        return (
            f"{WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 禁止将排查结论、报告或计划写入 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch` 或 `/tmp` 等私有/临时目录。\n"
            "- 本次为定点修复，仅修改缺陷相关文件，简短结论通过 `hflow note add` 或最终回复反馈主控。"
        )

    if readonly:
        return (
            f"{WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 当前为只读角色，严格保持仓库文件只读不动（Keep all repository files unchanged）。\n"
            "- 禁止将最终调研/审计结论仅存放在 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`.gemini/`、`.codex/` 或 `/tmp`（`$TMPDIR`）等私有临时目录。\n"
            "- 所有发现、证据与建议统一输出在结构化 verdict 的 `summary`/`defects`（或 `hflow note add`）中，由外层主控沉淀至项目内 "
            f"`{norm_dir}/`。"
        )

    scope_mode, matched_files = _classify_research_write_scope(allowed_paths, norm_dir)
    if scope_mode == "dir":
        safe_topic_dir = ""
        raw_td = str(topic_dir or "").strip()
        if raw_td and "`" not in raw_td and "\\" not in raw_td and "\0" not in raw_td and not any(ord(c) < 32 for c in raw_td):
            cleaned_td = raw_td.strip("/")
            prefix_td = f"{norm_dir}/"
            if cleaned_td.startswith(prefix_td):
                rest_td = cleaned_td[len(prefix_td) :]
                rest_segs = [s for s in rest_td.split("/") if s]
                if (
                    rest_segs
                    and all(
                        _SAFE_TOPIC_SLUG_HINT_RE.fullmatch(s)
                        and ".." not in s
                        and s.lower() not in FORBIDDEN_RESEARCH_ROOTS
                        for s in rest_segs
                    )
                ):
                    safe_topic_dir = f"{norm_dir}/{'/'.join(rest_segs)}/"
        dest_hint = safe_topic_dir or f"{norm_dir}/<YYYY-MM-DD>-<slug>/"
        return (
            f"{WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 严禁将最终研究报告、架构设计、RFC 或调研结论沉淀在 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`.gemini/`、`.codex/`、`/tmp`（`$TMPDIR`）或仅留在 `$HFLOW_HOME/runs/<id>/artifacts`。\n"
            f"- 最终 Markdown 研究文档直接写入项目仓库内的 `{dest_hint}`，文中一律使用隐私干净的仓库相对路径（禁止个人家目录路径、内网地址或凭据）。\n"
            "- `hflow note add` 仅用于简短交接摘要（下游仅可见最近 2 条且截断至 280 字符），不要替代完整研究文档。"
        )

    if scope_mode == "files":
        def _format_scope_pattern(pattern: str) -> str:
            return pattern.replace("\r", " ").replace("\n", " ").replace("`", "")[:240]

        allowed_files_desc = "、".join(
            f"`{_format_scope_pattern(p)}`" for p in matched_files
        )
        all_exact_files = all(
            not p.endswith("/")
            and not any(ch in p for ch in "*?[")
            and bool(Path(p.rsplit("/", 1)[-1]).suffix)
            for p in matched_files
        )
        scope_label = "精确指定的研究文件路径" if all_exact_files else "受限的研究路径范围"
        scope_target = "允许文件" if all_exact_files else "允许路径/模式匹配的位置"
        if is_v1:
            overflow = (
                "若产生超出上述允许范围的新调研文档，请精炼写入最终回复交由外层主控通过 `hflow research promote` 沉淀。"
            )
        else:
            overflow = (
                "若产生超出上述允许范围的新调研文档，请通过 `hflow artifact add --file <path> --kind research` 发布，"
                "并在 `hflow note add` 留下路径指引，由外层主控通过 `hflow research promote` 沉淀。"
            )
        return (
            f"{WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
            "- 严禁将最终研究报告、架构设计、RFC 或调研结论沉淀在 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`.gemini/`、`.codex/`、`/tmp`（`$TMPDIR`）或仅留在 `$HFLOW_HOME/runs/<id>/artifacts`。\n"
            f"- 当前 `allowed_paths` 仅允许写入{scope_label}：{allowed_files_desc}。请仅写入上述{scope_target}，文中一律使用隐私干净的仓库相对路径，严禁在 `{norm_dir}/` 下的其它路径新建或修改文件。\n"
            f"- {overflow}"
        )

    if is_v1:
        escalation = "若产生超出当前改动范围的深度调研结论，请精炼写入最终回复交由外层主控通过 `hflow research promote` 沉淀。"
    else:
        escalation = (
            "若产生超出当前改动范围的深度调研报告，请暂存于工作区并通过 `hflow artifact add --file <path> --kind research` 发布，"
            "同时在 `hflow note add` 留下路径指引，由外层主控通过 `hflow research promote` 沉淀。"
        )
    return (
        f"{WORKER_RESEARCH_PERSISTENCE_HEADER}\n"
        f"- 严禁将调研报告或计划写入 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch` 或 `/tmp`（`$TMPDIR`）；"
        f"同时严格遵守 `allowed_paths`，不要越界直接写入 `{norm_dir}/`。\n"
        f"- {escalation}"
    )


def _sanitize_context_field(text: str, *, max_len: int, selftest_mod: Any = None) -> str:
    raw = str(text or "")
    if not raw:
        return ""
    if selftest_mod is None:
        from . import selftest as selftest_mod
    redacted = selftest_mod.redact_incident_text(raw)
    cleaned = re.sub(r"[\x00-\x1f\x7f]+", " ", redacted)
    cleaned = cleaned.replace("```", "").replace("`", "'").replace("[", "(").replace("]", ")")
    collapsed = " ".join(cleaned.split()).strip()
    if len(collapsed) > max_len:
        collapsed = collapsed[: max_len - 1].rstrip() + "…"
    if collapsed and selftest_mod.assert_privacy_clean(
        collapsed, strict=True, allow_test_placeholders=False,
    ):
        return ""
    return collapsed


def format_briefing_research_context(
    repo_path: str | Path,
    *,
    research_dir: str | None = None,
    max_topics: int | None = None,
    max_chars: int | None = None,
    role: str = "worker",
    runner: str = "",
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> str:
    """Format a bounded, sanitized read-only summary of existing research topics for briefings.

    Derives metadata strictly from sanitized ``SUMMARY.md`` frontmatter / topic directory
    names (never raw document body excerpts) and scrubs/verifies every rendered field via
    ``selftest.redact_incident_text`` + ``selftest.assert_privacy_clean``.

    Returns ``""`` when disabled via ``HFLOW_RESEARCH_CONTEXT=0`` or policy, for
    ``qa_fix`` / ``mock`` workers, or when 0 eligible topics exist.
    """
    if _is_qa_fix_role(role) or _resolve_runner_cli(runner) == "mock":
        return ""
    environ = os.environ if env is None else env
    env_flag = _coerce_bool_env(environ.get(ENV_HFLOW_RESEARCH_CONTEXT))
    if env_flag is False:
        return ""

    try:
        resolution = resolve_research_root(
            repo_path,
            cli_research_dir=research_dir,
            spec_policy=spec_policy,
            home=home,
            env=environ,
            strict_config=False,
        )
    except ResearchError:
        return ""

    eff_inject = True if env_flag is True else bool(resolution.effective_policy.get("inject_context", True))
    if not eff_inject:
        return ""

    eff_max_topics = (
        _clamp_int(max_topics, 0, 50, DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS)
        if max_topics is not None
        else _clamp_int(
            resolution.effective_policy.get("max_context_topics"),
            0, 50, DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
        )
    )
    eff_max_chars = (
        _clamp_int(max_chars, 0, 8000, DEFAULT_RESEARCH_MAX_CONTEXT_CHARS)
        if max_chars is not None
        else _clamp_int(
            resolution.effective_policy.get("max_context_chars"),
            0, 8000, DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
        )
    )
    if eff_max_topics <= 0 or eff_max_chars <= 0:
        return ""

    try:
        # Never extract raw Markdown body excerpts into worker briefings
        topics, _ = _scan_topics(resolution, include_body_excerpts=False)
    except ResearchError:
        return ""

    active = [t for t in topics if t.status == "active"]
    completed = [t for t in topics if t.status == "completed"]
    ordered = [*active, *completed][:eff_max_topics]
    if not ordered:
        return ""

    from . import selftest as selftest_mod

    safe_rel_dir = _sanitize_context_field(resolution.relative_dir, max_len=160, selftest_mod=selftest_mod)
    if not safe_rel_dir:
        return ""

    header_lines = [
        RESEARCH_CONTEXT_HEADER,
        f"目录: `{safe_rel_dir}/`（只读历史研究索引；如需详情请运行 `hflow research show <topic_id>` 或直接读取对应文件；请以当前代码库现状为准。）",
    ]
    base_text = "\n".join(header_lines)
    if len(base_text) >= eff_max_chars:
        return ""
    if selftest_mod.assert_privacy_clean(base_text, strict=True, allow_test_placeholders=False):
        return ""

    lines = list(header_lines)
    current_len = len(base_text)
    added_topics = 0
    for topic in ordered:
        tid = _sanitize_context_field(topic.topic_id, max_len=96, selftest_mod=selftest_mod)
        if not tid:
            continue
        tdate = _sanitize_context_field(topic.date or "undated", max_len=16, selftest_mod=selftest_mod) or "undated"
        tstatus = _sanitize_context_field(topic.status, max_len=16, selftest_mod=selftest_mod) or "active"
        ttitle = _sanitize_context_field(topic.title, max_len=100, selftest_mod=selftest_mod)
        tsummary = _sanitize_context_field(topic.summary, max_len=140, selftest_mod=selftest_mod)
        doc_count = len(topic.documents)
        entry = f"- {tdate} `{tid}` ({tstatus}, {doc_count} docs)"
        if ttitle:
            entry = f"{entry}: {ttitle}"
        if tsummary:
            entry = f"{entry} — {tsummary}"
        if selftest_mod.assert_privacy_clean(entry, strict=True, allow_test_placeholders=False):
            continue
        needed = 1 + len(entry)
        if current_len + needed > eff_max_chars:
            remaining = eff_max_chars - current_len - 1
            if remaining >= 32:
                truncated = entry[: remaining - 1].rstrip() + "…"
                if not selftest_mod.assert_privacy_clean(
                    truncated, strict=True, allow_test_placeholders=False,
                ):
                    lines.append(truncated)
                    added_topics += 1
            break
        lines.append(entry)
        current_len += needed
        added_topics += 1

    if added_topics == 0:
        return ""
    rendered = "\n".join(lines)[:eff_max_chars]
    if selftest_mod.assert_privacy_clean(rendered, strict=True, allow_test_placeholders=False):
        return ""
    return rendered


# ---------------------------------------------------------------------------
# Lifecycle discovery, audit, and pre-teardown salvage helpers
# ---------------------------------------------------------------------------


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


def _worktree_is_case_insensitive(wt: Path) -> bool:
    """Return True when ``wt`` resides on a case-insensitive filesystem (e.g. APFS/HFS+)."""
    cfg = _run_git(wt, "config", "--bool", "--get", "core.ignorecase")
    if cfg.returncode == 0 and cfg.stdout.strip().lower() == "true":
        return True
    try:
        wt_st = os.stat(wt)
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


def discover_worktree_research(
    worktree_path: str | Path,
    *,
    research_dir: str = "",
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Return committed_new, dirty_tracked, untracked, and ignored files under ``<research_dir>``."""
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
    ls_res = _run_git(wt, "ls-files", "-z")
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

    status_res = _run_git(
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
                            for sub in _walk_contained_rel_files_nofollow(wt, dir_parts, skip_hidden=False):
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
                                for sub in _walk_contained_rel_files_nofollow(wt, ondisk_parts, skip_hidden=False):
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
        for sub in _walk_contained_rel_files_nofollow(wt, ondisk_parts, skip_hidden=True):
            untracked.append(f"{ondisk_rel_dir}/{sub}")

    clean_base = base_sha.strip()
    if clean_base and not clean_base.startswith("-"):
        # Query without pathspec filtering and match in Python against literal & inode-verified
        # case-alias prefixes so committed files whose tracked spelling differs from both
        # configured and on-disk spellings on APFS are never missed.
        diff_res = _run_git(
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


def audit_run_research(
    repo_path: str | Path,
    *,
    ledger: Any = None,
    run_id: str = "",
    work_dir: str | Path | None = None,
    research_dir: str | None = None,
    spec_policy: Any = None,
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Summarize committed, dirty, unpromoted artifact, secondary-worktree research files & INDEX staleness."""
    primary_root = Path(work_dir).expanduser().resolve() if work_dir is not None else Path(repo_path).expanduser().resolve()
    resolution = resolve_research_root(
        primary_root,
        cli_research_dir=research_dir,
        spec_policy=spec_policy,
        home=home,
        env=env,
        strict_config=False,
    )

    eff_base_sha = base_sha.strip()
    active_ledger = ledger
    if not eff_base_sha and active_ledger is not None and run_id:
        try:
            run_rec = active_ledger.get_run(run_id)
            if isinstance(run_rec, dict):
                eff_base_sha = str(run_rec.get("base_sha") or "")
        except Exception:
            pass

    primary = discover_worktree_research(
        resolution.workspace_root,
        research_dir=resolution.relative_dir,
        base_sha=eff_base_sha,
        home=home,
        env=env,
    )

    index_stale = False
    try:
        topics, _ = _scan_topics(resolution)
        idx_exists, _ = _lstat_contained_exists(
            resolution.workspace_root, (*tuple(resolution.relative_dir.split("/")), INDEX_FILENAME),
        )
        if topics or idx_exists:
            idx_check = sync_index(
                resolution.workspace_root,
                check_only=True,
                cli_research_dir=resolution.relative_dir,
                spec_policy=spec_policy,
                home=home,
                env=env,
            )
            index_stale = bool(idx_check.get("stale", False))
    except ResearchError:
        index_stale = False

    promoted_sha256s: set[str] = set()
    promoted_uris: set[str] = set()
    unpromoted_artifacts: list[dict[str, Any]] = []
    secondary_worktrees: list[dict[str, Any]] = []

    if active_ledger is not None and run_id:
        try:
            for ev in active_ledger.list_events(run_id, event_types=["research.promoted"], limit=500):
                payload = ev.payload if isinstance(ev.payload, dict) else {}
                for sha in payload.get("sha256s") or ():
                    if isinstance(sha, str) and sha:
                        promoted_sha256s.add(sha)
                for uri in payload.get("source_uris") or ():
                    if isinstance(uri, str) and uri:
                        promoted_uris.add(uri)
        except Exception:
            pass

        try:
            for manifest in active_ledger.list_manifests(run_id):
                for entry in manifest.entries:
                    if entry.kind not in RESEARCH_ARTIFACT_KINDS:
                        continue
                    if entry.sha256 in promoted_sha256s or entry.uri in promoted_uris:
                        continue
                    unpromoted_artifacts.append({
                        "manifest_id": manifest.manifest_id,
                        "task_id": manifest.task_id,
                        "attempt_id": manifest.attempt_id,
                        "kind": entry.kind,
                        "uri": entry.uri,
                        "sha256": entry.sha256,
                        "size_bytes": entry.size_bytes,
                    })
        except Exception:
            pass

        try:
            repo_ws = _resolve_workspace_root(repo_path)
        except ResearchError:
            repo_ws = Path(repo_path).expanduser().resolve()
        seen_wts = {resolution.workspace_root, repo_ws}
        try:
            attempts = active_ledger.list_attempts(run_id)
        except Exception:
            attempts = []
        for attempt in attempts:
            if str(attempt.get("host") or "local") not in ("", "local"):
                continue
            raw_wt = attempt.get("work_dir")
            if not isinstance(raw_wt, str) or not raw_wt.strip() or "\0" in raw_wt:
                continue
            wt_path = Path(raw_wt).expanduser()
            if wt_path.is_symlink() or not wt_path.is_dir():
                continue
            wt_resolved = wt_path.resolve()
            if wt_resolved in seen_wts:
                continue
            seen_wts.add(wt_resolved)
            try:
                sec = discover_worktree_research(
                    wt_resolved,
                    research_dir=resolution.relative_dir,
                    base_sha=eff_base_sha,
                    home=home,
                    env=env,
                )
            except ResearchError:
                continue
            sec_files = [
                f for f in sec["all_files"]
                if not is_skippable_generated_root_index(
                    wt_resolved, f, sec["research_dir"], base_sha=eff_base_sha,
                )
            ]
            if sec_files:
                secondary_worktrees.append({
                    "attempt_id": str(attempt.get("attempt_id") or ""),
                    "task_id": str(attempt.get("task_id") or ""),
                    "work_dir": str(wt_resolved),
                    "branch": str(attempt.get("branch") or ""),
                    "files": sec_files,
                })

    dirty_files = sorted(set(primary["dirty_tracked"]) | set(primary["untracked"]) | set(primary["ignored"]))
    committed_files = list(primary["committed_new"])
    secondary_file_count = sum(len(item["files"]) for item in secondary_worktrees)

    notes: list[str] = []
    branch_files = sorted(set(committed_files) | set(dirty_files))
    if branch_files:
        notes.append(f"Research docs in branch: {len(branch_files)} file(s) under {resolution.relative_dir}")
    if index_stale:
        notes.append(f"Research {INDEX_FILENAME} is stale and will be updated on --apply")
    if unpromoted_artifacts:
        hint = f"hflow research promote --from-run {run_id} --topic <slug>" if run_id else "hflow research promote"
        notes.append(f"Unpromoted research artifacts ({len(unpromoted_artifacts)}) — run: {hint}")
    if secondary_file_count:
        notes.append(
            f"Secondary worktree research files ({secondary_file_count}) will be salvaged to run artifacts before cleanup"
        )

    has_activity = bool(branch_files or index_stale or unpromoted_artifacts or secondary_worktrees)
    promote_hint = (
        f"hflow research promote --from-run {run_id} --topic <slug>"
        if run_id and (unpromoted_artifacts or secondary_worktrees)
        else ""
    )
    return {
        "run_id": run_id,
        "research_dir": resolution.relative_dir,
        "root_source": resolution.source,
        "primary_worktree": primary,
        "committed_files": committed_files,
        "dirty_files": dirty_files,
        "index_stale": index_stale,
        "unpromoted_artifacts": unpromoted_artifacts,
        "secondary_worktrees": secondary_worktrees,
        "promoted_count": len(promoted_sha256s),
        "has_activity": has_activity,
        "notes": notes,
        "promote_hint": promote_hint,
    }


def salvage_worktree_research(
    worktree_path: str | Path,
    *,
    ledger: Any,
    memory: Any = None,
    run_id: str,
    task_id: str,
    attempt_id: str,
    research_dir: str = "",
    base_sha: str = "",
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Before force-removing a worktree, copy unmerged/untracked/ignored research files into run artifacts."""
    raw_wt = Path(worktree_path).expanduser()
    if raw_wt.is_symlink():
        raise ResearchPathError(f"Worktree path must not be a symbolic link: {worktree_path}")
    wt = raw_wt.resolve()
    disc = discover_worktree_research(
        wt, research_dir=research_dir, base_sha=base_sha, home=home, env=env,
    )
    rel_files = [
        f for f in disc["all_files"]
        if not is_skippable_generated_root_index(wt, f, disc["research_dir"], base_sha=base_sha)
    ]
    if not rel_files:
        return {
            "salvaged": False,
            "count": 0,
            "manifest_id": "",
            "files": [],
            "uris": [],
            "event_id": "",
            "promote_hint": "",
            "skipped": [],
            "errors": [],
            "complete": True,
        }

    attempt = ledger.get_attempt(attempt_id) if hasattr(ledger, "get_attempt") else None
    attempt_matches_wt = bool(
        isinstance(attempt, dict)
        and attempt.get("work_dir")
        and Path(str(attempt["work_dir"])).expanduser().resolve() == wt
    )
    direct_wt_publish = attempt_matches_wt and not any("\\" in r for r in rel_files)

    verified_rels: list[str] = []
    verified_payloads: list[tuple[str, bytes]] = []
    skipped: list[str] = []
    errors: list[str] = []
    total_size = 0
    for rel in rel_files:
        if len(verified_rels) >= MAX_PROMOTE_FILES:
            skipped.append(rel)
            errors.append(f"{rel}: exceeds max salvage file count ({MAX_PROMOTE_FILES})")
            continue
        parts = tuple(p for p in rel.split("/") if p)
        if direct_wt_publish:
            try:
                fd, info = open_regular_contained_nofollow(wt, parts, allow_literal_backslash=True)
                os.close(fd)
            except (FileNotFoundError, ResearchPathError, OSError) as exc:
                skipped.append(rel)
                errors.append(f"{rel}: {exc}")
                continue
            if info.st_size > MAX_RESEARCH_FILE_BYTES:
                skipped.append(rel)
                errors.append(f"{rel}: exceeds max file size ({MAX_RESEARCH_FILE_BYTES} bytes)")
                continue
            if total_size + info.st_size > MAX_PROMOTE_TOTAL_BYTES:
                skipped.append(rel)
                errors.append(f"{rel}: exceeds max total salvage size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
                continue
            total_size += info.st_size
            verified_rels.append(rel)
        else:
            try:
                data = read_regular_contained(
                    wt, parts, max_bytes=MAX_RESEARCH_FILE_BYTES, allow_literal_backslash=True,
                )
            except (FileNotFoundError, ResearchPathError, OSError) as exc:
                skipped.append(rel)
                errors.append(f"{rel}: {exc}")
                continue
            if total_size + len(data) > MAX_PROMOTE_TOTAL_BYTES:
                skipped.append(rel)
                errors.append(f"{rel}: exceeds max total salvage size ({MAX_PROMOTE_TOTAL_BYTES} bytes)")
                continue
            total_size += len(data)
            verified_rels.append(rel)
            verified_payloads.append((rel, data))

    if not verified_rels:
        return {
            "salvaged": False,
            "count": 0,
            "manifest_id": "",
            "files": [],
            "uris": [],
            "event_id": "",
            "promote_hint": "",
            "skipped": skipped,
            "errors": errors,
            "complete": False,
        }

    mem = memory
    if mem is None:
        from . import memory as memory_mod

        mem = memory_mod.SharedMemory(ledger)

    head_sha = _git_head_sha(wt)
    run_dir = ledger.run_dir(run_id)
    if run_dir.is_symlink():
        raise ResearchPathError(f"Run directory must not be a symbolic link: {run_dir}")
    run_dir.mkdir(parents=True, exist_ok=True)

    staged_dir: Path | None = None
    try:
        publish_files: list[tuple[str, Path | str]] = []
        if direct_wt_publish:
            for rel in verified_rels:
                publish_files.append(("research_salvage", wt.joinpath(*rel.split("/"))))
        else:
            staged_dir = Path(tempfile.mkdtemp(prefix=".salvage-", dir=run_dir))
            used_names_cf: set[str] = set()
            for rel, data in verified_payloads:
                base_name = Path(rel).name.replace("\\", "_") or "salvaged"
                name = base_name
                counter = 2
                while name.casefold() in used_names_cf or (staged_dir / name).exists():
                    name = f"{counter}-{base_name}"
                    counter += 1
                used_names_cf.add(name.casefold())
                dest = staged_dir / name
                fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    handle = os.fdopen(fd, "wb")
                except BaseException:
                    os.close(fd)
                    raise
                with handle:
                    handle.write(data)
                publish_files.append(("research_salvage", dest))

        manifest = mem.publish_artifact(
            run_id,
            task_id,
            attempt_id,
            base_sha=base_sha,
            subject_sha=head_sha,
            files=publish_files,
            actor="coordinator",
        )
    except Exception as exc:
        errors.append(f"publish_artifact failed: {exc}")
        return {
            "salvaged": False,
            "count": 0,
            "manifest_id": "",
            "files": [],
            "uris": [],
            "event_id": "",
            "promote_hint": "",
            "skipped": list(dict.fromkeys([*skipped, *verified_rels])),
            "errors": errors,
            "complete": False,
        }
    finally:
        if staged_dir is not None:
            shutil.rmtree(staged_dir, ignore_errors=True)

    if len(manifest.entries) != len(verified_rels):
        errors.append(
            f"Published {len(manifest.entries)} artifact entry(ies) for {len(verified_rels)} verified file(s)"
        )

    complete = (
        not skipped
        and not errors
        and len(verified_rels) == len(rel_files)
        and len(manifest.entries) == len(rel_files)
    )
    promote_hint = f"hflow research promote --from-run {run_id} --topic <slug>"
    event_id = _emit_research_event(
        ledger,
        run_id,
        "research.salvaged",
        {
            "worktree_path": str(wt),
            "research_dir": disc["research_dir"],
            "manifest_id": manifest.manifest_id,
            "files": verified_rels,
            "uris": [entry.uri for entry in manifest.entries],
            "skipped": skipped,
            "errors": errors,
            "complete": complete,
            "promote_hint": promote_hint,
        },
        task_id=task_id,
        attempt_id=attempt_id,
        subject_sha=head_sha,
        home=home,
    )
    return {
        "salvaged": True,
        "count": len(manifest.entries),
        "manifest_id": manifest.manifest_id,
        "files": verified_rels,
        "uris": [entry.uri for entry in manifest.entries],
        "event_id": event_id,
        "promote_hint": promote_hint,
        "skipped": skipped,
        "errors": errors,
        "complete": complete,
    }


__all__ = [
    "DEFAULT_RESEARCH_DIR",
    "RESEARCH_CONFIG_REL",
    "INDEX_FILENAME",
    "is_root_index_rel",
    "root_index_has_custom_content",
    "is_skippable_generated_root_index",
    "SUMMARY_FILENAME",
    "INDEX_START_MARKER",
    "INDEX_END_MARKER",
    "WORKER_RESEARCH_PERSISTENCE_HEADER",
    "RESEARCH_CONTEXT_HEADER",
    "VALID_TOPIC_STATUSES",
    "RESEARCH_ARTIFACT_KINDS",
    "FORBIDDEN_RESEARCH_ROOTS",
    "RESEARCH_PRIVACY_MODES",
    "MAX_RESEARCH_FILE_BYTES",
    "MAX_PROMOTE_FILES",
    "MAX_PROMOTE_TOTAL_BYTES",
    "ResearchError",
    "ResearchConfigError",
    "ResearchNotFoundError",
    "ResearchPathError",
    "ResearchStagingCleanupError",
    "ResearchConflictError",
    "ResearchPrivacyError",
    "ResearchRootResolution",
    "TopicRecord",
    "validate_relative_research_dir",
    "verify_contained_dir_nofollow",
    "mkdir_contained_nofollow",
    "open_regular_contained_nofollow",
    "read_regular_contained",
    "atomic_write_contained",
    "resolve_research_root",
    "parse_frontmatter",
    "render_frontmatter",
    "normalize_slug",
    "init_topic",
    "list_topics",
    "show_topic",
    "sync_index",
    "promote_research",
    "build_worker_research_persistence_directive",
    "format_briefing_research_context",
    "discover_worktree_research",
    "audit_run_research",
    "salvage_worktree_research",
]
