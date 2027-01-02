"""Stdlib-only disk GC and orphaned temporary cleanup.

Disk cleanup covers UI scratch, media, rule evidence, retro bundles, evolve
backups and direct children of temp roots with an hflow prefix. Retro checkouts
and active undo backups are never deletion candidates. The evolve queue file is
never deleted; apply may atomically compact expired/excess terminal proposals
while keeping every pending one.

Apply mode also reaps deliveries stuck in ``judging`` past the stale
threshold by marking them ``failed``. It does not delete delivery rows or
verdicts. Dry-run only reports those rows.

A non-probe temp directory that contains a git worktree is never removed by
blind ``rmtree``. When temp cleanup is enabled, inactive and dead-coordinator
runs get a safe git worktree plan (``discard_unmerged`` stays false). Apply
removes only the planned checkouts, prunes stale registrations, and then
cancels dead-coordinator ``running``/``paused`` runs.

Apply mode also removes finished Herdr terminals with ``hc rm``. It never
uses ``hc kill`` or pane close. By default only finished ``hf-*`` terminals
whose run is not active are removed. ``include_all_finished_terminals`` also
removes other finished terminals. The caller's ``HC_TERMINAL_ID`` is kept.
Listing reads Herdr's on-disk ``terminals.json`` and does not start the core.
``HC_SOCKET`` selects that session directory when set; otherwise
``HC_SESSION`` does. Open legacy spawn batches stay, including batches under
the default home when ``HFLOW_HOME`` points elsewhere. Live ``ui-verify``
locks, machine-qualified addresses, and terminals bound to another ledger
stay unless every owning run is inactive or gone. Any active alias keeps the
terminal. Ownership is re-read from SQLite immediately before ``hc rm``.
"""

from __future__ import annotations

from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Iterable, Iterator, NamedTuple, Sequence

from .contracts import (
    DEFAULT_DELIVERY_STALE_JUDGING_SECS,
    ENV_HFLOW_LEDGER_DB,
    delivery_config,
    hflow_home,
    utc_now_iso,
)


# Longer prefixes first so classification matches the most specific rule.
SAFE_TMP_PREFIXES: tuple[str, ...] = (
    "hflow-ui-probe-",
    "hflow-ui-pub-",
    "hflow-ui-",
    "hflow-audit-",
    "hflow-vlm-",
    "hflow-shard-check-",
    "hflow-",
)
PROBE_PUB_PREFIXES: tuple[str, ...] = ("hflow-ui-probe-", "hflow-ui-pub-")
EPHEMERAL_AUDIT_PREFIXES: tuple[str, ...] = ("hflow-audit-",)
_HEAVY_NON_GIT_DIRS: frozenset[str] = frozenset({
    "node_modules",
    "target",
    ".venv",
    "venv",
    "__pycache__",
    ".next",
    "dist",
    "build",
    ".git",
})
RULE_EVIDENCE_SCRATCH_NAMES: frozenset[str] = frozenset({"settings-pinned"})
RULE_EVIDENCE_SCRATCH_PREFIXES: tuple[str, ...] = ("baseline-",)
_RETRO_BUNDLE_RE = re.compile(r"retro-[0-9]{8}-[0-9]{6}-[0-9a-fA-F]+")
_BACKUP_MAX_AGE_SECS = 30 * 86400
# Terminal evolve proposals keep their audit value but not unbounded disk cost.
_EVOLVE_QUEUE_TERMINAL_STATUSES: frozenset[str] = frozenset({
    "applied", "dismissed", "rejected", "expired", "superseded",
})
MEDIA_SUFFIXES: frozenset[str] = frozenset({".mp4", ".webm", ".png", ".jpg", ".jpeg", ".webp"})
PROTECTED_JSON_NAMES: frozenset[str] = frozenset({
    "review.json",
    "result.json",
    "telemetry.json",
    "manifest.json",
    "pruned.json",
})
# Manual closeout still needs the recorded worktree. Protect that status
# alongside runs that are actively executing.
ACTIVE_RUN_STATUSES: frozenset[str] = frozenset({"planned", "running", "paused", "awaiting_closeout", "blocked"})

_RESEARCH_MANIFEST_MAX_BYTES = 4 * 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")
# None marks a known manifest whose ownership could not be decoded.
_ManifestEntries = dict[str, tuple[str, str]]
_ManifestIndex = dict[str, _ManifestEntries | None]


def _read_json_nofollow(path: Path, *, max_bytes: int = _RESEARCH_MANIFEST_MAX_BYTES) -> dict[str, Any] | None:
    """Read a regular JSON file without following a symlink, bounded in size."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    fd = -1
    try:
        fd = os.open(path, flags)
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > max_bytes:
            return None
        with os.fdopen(fd, "rb") as stream:
            fd = -1
            raw = stream.read(max_bytes + 1)
            if len(raw) > max_bytes:
                return None
            data = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError, TypeError, RecursionError):
        return None
    finally:
        if fd >= 0:
            os.close(fd)
    return data if isinstance(data, dict) else None


def _manifest_entries(data: Any, run_id: str, manifest_id: str) -> _ManifestEntries | None:
    """Decode both ledger and sidecar entries. Never let a duplicate hide a research entry."""
    if not isinstance(data, dict) or data.get("run_id", run_id) != run_id:
        return None
    if data.get("manifest_id", manifest_id) != manifest_id:
        return None
    rows = data.get("entries")
    if not isinstance(rows, list) or not rows:
        return None
    entries: _ManifestEntries = {}
    for entry in rows:
        if not isinstance(entry, dict):
            return None
        uri, kind, sha = entry.get("uri"), entry.get("kind"), entry.get("sha256")
        if not isinstance(uri, str) or not uri.strip() or "\x00" in uri:
            return None
        if not isinstance(kind, str) or not kind.strip() or kind != kind.strip():
            return None
        if not isinstance(sha, str) or not _SHA256.fullmatch(sha):
            return None
        name = Path(uri).name
        if not name or name in entries:
            return None
        entries[name] = (kind, sha)
    return entries


def _research_manifest_entries(
    artifact_dir: Path, run_id: str, manifests: _ManifestIndex,
) -> _ManifestEntries | None:
    """None protects the bundle; an empty mapping is ordinary loose UI media."""
    manifest_id = artifact_dir.name
    path = artifact_dir.parent / f"{manifest_id}.json"
    sidecar = _manifest_entries(_read_json_nofollow(path), run_id, manifest_id)
    if manifest_id in manifests:
        recorded = manifests[manifest_id]
        # A broken sidecar can be recovered from SQLite, but a conflicting
        # sidecar or an undecodable ledger row cannot authorize deletion.
        if sidecar is not None and sidecar != recorded:
            return None
        return recorded
    if sidecar is not None:
        return sidecar
    # Generated artifact IDs are always ledger-backed. A missing, malformed,
    # or unreadable sidecar therefore protects the whole bundle. Older test/UI
    # bundles without a manifest remain ordinary media when no ledger record
    # can associate them with research.
    if manifest_id.startswith("artifact-"):
        return None
    return {}


_PromotionTarget = tuple[str, str, str]  # (repo_root, dest_rel, sha256)
_ShaDestinations = dict[str, list[tuple[str, str]]]  # sha256 -> [(repo_root, dest_rel), ...]


def _parse_promotion_payload_strict(
    payload: Any,
    fallback_repo: str = "",
) -> tuple[list[_PromotionTarget], bool]:
    """Validate and parse a ``research.promoted`` payload strictly.

    Returns ``(targets, is_valid)``. Digest-only, truncated, empty, or structurally
    malformed payloads return ``([], False)`` so strict destructive guards fail closed
    instead of mistaking damaged promotion evidence for an empty protection set.
    """
    if not isinstance(payload, dict) or payload.get("truncated"):
        return [], False
    values = payload.get("sha256s")
    if (
        not isinstance(values, list)
        or not values
        or not all(isinstance(v, str) and _SHA256.fullmatch(v) for v in values)
    ):
        return [], False
    files = payload.get("promoted_files")
    if not isinstance(files, list) or len(files) != len(values):
        return [], False
    norm_files: list[str] = []
    for f in files:
        if not isinstance(f, str) or not f.strip():
            return [], False
        rel = f.replace("\\", "/").strip("/")
        parts = [p for p in rel.split("/") if p]
        if not parts or any(p in (".", "..") or "\x00" in p for p in parts):
            return [], False
        norm_files.append("/".join(parts))
    if len({nf.casefold() for nf in norm_files}) != len(norm_files):
        return [], False
    raw_repo = payload.get("repo_root")
    if not isinstance(raw_repo, str) or not raw_repo.strip():
        raw_repo = fallback_repo if isinstance(fallback_repo, str) else ""
    if not raw_repo.strip():
        return [], False
    return [(raw_repo, nf, sha) for nf, sha in zip(norm_files, values)], True


def _decode_promotion_event_row(
    row_run_id: str,
    raw_env: Any,
    *,
    fallback_repo: str = "",
) -> tuple[list[_PromotionTarget], bool]:
    """Decode and strictly validate one ``events`` row of type ``research.promoted``.

    Shared by both snapshot (``_read_only_ledger``) and live (``_collect_protected_research_destinations``)
    readers so both agree identically on malformed JSON, mismatched ``type`` or ``run_id``,
    and truncated/malformed promotion payloads.
    """
    try:
        event = json.loads(raw_env)
    except (TypeError, ValueError, RecursionError):
        return [], False
    if not isinstance(event, dict):
        return [], False
    if event.get("type") != "research.promoted":
        return [], False
    env_run_id = event.get("run_id")
    if not isinstance(env_run_id, str) or env_run_id != row_run_id:
        return [], False
    return _parse_promotion_payload_strict(event.get("payload"), fallback_repo=fallback_repo)


def _parse_promotion_payload(
    payload: Any,
    fallback_repo: str = "",
) -> list[_PromotionTarget]:
    """Parse ``research.promoted`` payload into live destination records.

    Digest-only records without concrete destinations are rejected fail-closed so
    prune never authorizes deletion without verifying a live copy on disk.
    """
    targets, _valid = _parse_promotion_payload_strict(payload, fallback_repo=fallback_repo)
    return targets


def _promotion_digests(payload: Any) -> list[str]:
    """Only the producer's surviving SHA list backed by concrete destinations is valid."""
    return [sha for _repo, _dest, sha in _parse_promotion_payload(payload, fallback_repo="__any__")]


def _matches_promoted_destination(
    repo_root: str,
    dest_rel: str,
    expected_sha: str,
    *,
    source_dev_ino: tuple[int, int] | None = None,
) -> bool:
    """Verify the promoted destination file still exists inside ``repo_root`` with ``expected_sha``.

    When ``source_dev_ino`` is supplied, requires the surviving destination to be a distinct inode
    from the source artifact so pruning can never unlink the only surviving copy.
    """
    raw_repo = str(repo_root or "")
    norm_dest = str(dest_rel or "").replace("\\", "/").strip("/")
    if not raw_repo.strip() or not norm_dest:
        return False
    parts = [p for p in norm_dest.split("/") if p]
    if not parts or any(p in (".", "..") or "\x00" in p for p in parts):
        return False
    repo_path = Path(raw_repo).expanduser()
    try:
        if repo_path.is_symlink() or not repo_path.is_dir():
            return False
        repo_resolved = repo_path.resolve()
    except OSError:
        return False
    try:
        from . import research as research_mod
        fd, _ = research_mod.open_regular_contained_nofollow(repo_resolved, tuple(parts))
    except Exception:
        return False
    try:
        with os.fdopen(fd, "rb") as stream:
            st_open = os.fstat(stream.fileno())
            if not stat.S_ISREG(st_open.st_mode):
                return False
            if source_dev_ino is not None and (st_open.st_dev, st_open.st_ino) == source_dev_ino:
                return False
            digest = hashlib.sha256()
            while chunk := stream.read(256 * 1024):
                digest.update(chunk)
            if digest.hexdigest() != expected_sha:
                return False
            # Re-verify both the open fd and live path (including ctime) after hashing so neither
            # a concurrent atomic replace nor an in-place edit preserving size/mtime can authorize
            # deleting the last surviving copy.
            st_after_open = os.fstat(stream.fileno())
            if (
                st_after_open.st_dev != st_open.st_dev
                or st_after_open.st_ino != st_open.st_ino
                or st_after_open.st_size != st_open.st_size
                or st_after_open.st_mtime_ns != st_open.st_mtime_ns
                or st_after_open.st_ctime_ns != st_open.st_ctime_ns
            ):
                return False
            try:
                live_fd, st_live = research_mod.open_regular_contained_nofollow(repo_resolved, tuple(parts))
            except Exception:
                return False
            try:
                if source_dev_ino is not None and (st_live.st_dev, st_live.st_ino) == source_dev_ino:
                    return False
                if (
                    st_live.st_dev != st_open.st_dev
                    or st_live.st_ino != st_open.st_ino
                    or st_live.st_size != st_open.st_size
                    or st_live.st_mtime_ns != st_open.st_mtime_ns
                    or st_live.st_ctime_ns != st_open.st_ctime_ns
                ):
                    return False
            finally:
                os.close(live_fd)
            return True
    except OSError:
        return False


def _record_promoted_targets(
    bucket: _ShaDestinations,
    targets: list[_PromotionTarget],
) -> None:
    for repo_root, dest_rel, sha in targets:
        dest_list = bucket.setdefault(sha, [])
        pair = (repo_root, dest_rel)
        if pair not in dest_list:
            dest_list.append(pair)


def _verified_promoted_targets(targets_by_sha: _ShaDestinations) -> _ShaDestinations:
    """Return only digests currently backed by a surviving, matching regular file on disk."""
    verified: _ShaDestinations = {}
    for sha, dests in targets_by_sha.items():
        live = [
            (repo_root, dest_rel)
            for repo_root, dest_rel in dests
            if _matches_promoted_destination(repo_root, dest_rel, sha)
        ]
        if live:
            verified[sha] = live
    return verified


def _research_kinds() -> frozenset[str]:
    try:
        from .research import RESEARCH_ARTIFACT_KINDS
    except ImportError:
        return frozenset()
    return frozenset(str(kind) for kind in RESEARCH_ARTIFACT_KINDS)


def _verify_and_unlink_research_media(
    path: Path,
    expected_sha: str,
    dests: Sequence[tuple[str, str]],
    *,
    require_dest: bool,
) -> None:
    """Verify source digest, distinct surviving destination, and live source identity before unlinking."""
    parent_fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0))
    try:
        src_fd = os.open(
            path.name,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0),
            dir_fd=parent_fd,
        )
        try:
            src_st = os.fstat(src_fd)
            if not stat.S_ISREG(src_st.st_mode):
                raise OSError("research media is not a regular file")
            src_sig = (src_st.st_dev, src_st.st_ino, src_st.st_size, src_st.st_mtime_ns, src_st.st_ctime_ns)
            digest = hashlib.sha256()
            while True:
                chunk = os.read(src_fd, 256 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
            if digest.hexdigest() != expected_sha:
                raise OSError("research media changed since planning")

            def _assert_source_unchanged() -> None:
                cur_fd_st = os.fstat(src_fd)
                cur_name_st = os.lstat(path.name, dir_fd=parent_fd)
                fd_sig = (
                    cur_fd_st.st_dev, cur_fd_st.st_ino, cur_fd_st.st_size,
                    cur_fd_st.st_mtime_ns, cur_fd_st.st_ctime_ns,
                )
                name_sig = (
                    cur_name_st.st_dev, cur_name_st.st_ino, cur_name_st.st_size,
                    cur_name_st.st_mtime_ns, cur_name_st.st_ctime_ns,
                )
                if fd_sig != src_sig or name_sig != src_sig:
                    raise OSError("research media changed during verification")

            _assert_source_unchanged()
            if require_dest:
                src_dev_ino = (src_st.st_dev, src_st.st_ino)
                if not any(
                    _matches_promoted_destination(r, d, expected_sha, source_dev_ino=src_dev_ino)
                    for r, d in dests
                ):
                    raise OSError("promoted research destination no longer matches digest")
                # Re-verify the source file was NOT replaced or edited while hashing the destination.
                _assert_source_unchanged()
            os.unlink(path.name, dir_fd=parent_fd)
        finally:
            os.close(src_fd)
    finally:
        os.close(parent_fd)


def _matches_research_digest(path: Path, expected: str) -> bool:
    """A promoted manifest digest must still identify the actual file."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return False
            digest = hashlib.sha256()
            while chunk := stream.read(256 * 1024):
                digest.update(chunk)
            return digest.hexdigest() == expected
    except OSError:
        return False


@dataclass
class PrunePolicy:
    max_age_days: float = 7.0
    max_total_mb: float = 500.0
    tmp_max_age_hours: float = 24.0
    include_tmp: bool = True
    include_media: bool = True
    include_scratch: bool = True
    include_terminals: bool = True
    keep_verdicts: bool = True
    dry_run: bool = True
    runs_dir: Path | None = None
    tmp_dirs: list[Path] | None = None
    include_finished_terminals: bool = True
    include_all_finished_terminals: bool = False
    include_rule_evidence: bool = True
    rule_evidence_max_age_days: float = 7.0
    rule_evidence_max_total_mb: float = 1024.0
    include_evolve: bool = True
    retro_max_age_days: float = 30.0
    retro_max_total_mb: float = 200.0
    retro_keep_last: int = 5
    awaiting_closeout_max_age_days: float = 14.0
    evolve_queue_keep_last: int = 200
    evolve_queue_max_age_days: float = 30.0
    include_research_artifacts: bool = False

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if isinstance(data.get("runs_dir"), Path):
            data["runs_dir"] = str(data["runs_dir"])
        tmp_dirs = data.get("tmp_dirs")
        if isinstance(tmp_dirs, list):
            data["tmp_dirs"] = [str(path) for path in tmp_dirs]
        return data


@dataclass
class PruneItem:
    kind: str
    path: str
    size_bytes: int
    age_secs: float
    reason: str
    run_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PruneReport:
    dry_run: bool
    ok: bool
    items: list[PruneItem]
    reclaimed_bytes: int
    deleted_count: int
    skipped_active_runs: list[str]
    errors: list[str]
    summary: str
    # Judging deliveries older than the stale threshold. Dry-run only reports
    # them. Apply records the ids moved to ``failed`` in ``reaped_delivery_ids``.
    stale_deliveries: list[dict[str, Any]] = field(default_factory=list)
    reaped_delivery_ids: list[str] = field(default_factory=list)
    # Dead-coordinator runs moved to ``cancelled`` on apply. Empty on dry-run.
    reconciled_runs: list[str] = field(default_factory=list)
    unpromoted_research: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class _Media(NamedTuple):
    path: Path
    size: int
    mtime: float
    run_id: str
    artifact_dir: Path
    research_kind: str = ""
    research_sha256: str = ""


def _nonnegative(value: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return 0.0
    if number != number or number in (float("inf"), float("-inf")) or number < 0:
        return 0.0
    return number


def _failure(errors: list[str]) -> bool:
    return any(not line.startswith("skip symlink:") for line in errors)


def _dedupe_dirs(paths: list[Path]) -> list[Path]:
    seen: list[Path] = []
    for raw in paths:
        try:
            resolved = Path(raw).expanduser().resolve(strict=False)
        except OSError:
            continue
        if resolved not in seen:
            seen.append(resolved)
    return seen


def _darwin_user_temp_dir() -> Path | None:
    """Return macOS ``DARWIN_USER_TEMP_DIR`` when ``getconf`` reports an absolute path."""
    if sys.platform != "darwin":
        return None
    try:
        completed = subprocess.run(
            ["getconf", "DARWIN_USER_TEMP_DIR"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    raw = (completed.stdout or "").strip()
    if not raw or not Path(raw).is_absolute():
        return None
    return Path(raw)


def _default_tmp_dirs() -> list[Path]:
    """Resolved, de-duplicated default scan roots.

    Includes ``tempfile.gettempdir()`` and ``/tmp``. On macOS, also appends
    ``getconf DARWIN_USER_TEMP_DIR`` so orphaned ``hflow-*`` entries remain
    visible when ``TMPDIR`` is overridden.
    """
    roots = [Path(tempfile.gettempdir()), Path("/tmp")]
    darwin = _darwin_user_temp_dir()
    if darwin is not None:
        roots.append(darwin)
    return _dedupe_dirs(roots)


def _broad_temp_roots() -> set[Path]:
    roots = {
        Path("/tmp").resolve(),
        Path("/var/tmp").resolve(),
        Path("/private/tmp").resolve(),
        Path(tempfile.gettempdir()).resolve(),
    }
    darwin = _darwin_user_temp_dir()
    if darwin is not None:
        try:
            roots.add(darwin.expanduser().resolve(strict=False))
        except OSError:
            pass
    return roots


def _broad_temp_root(path: Path, *, broad: set[Path] | None = None) -> bool:
    """Temp roots are scan boundaries, not active worktrees."""
    try:
        resolved = path.expanduser().resolve(strict=False)
    except OSError:
        return False
    return resolved in (_broad_temp_roots() if broad is None else broad)


def _protected_path(path: Path, *, broad: set[Path] | None = None) -> bool:
    """Reject filesystem roots and temp roots so one broad path cannot shield every child."""
    if _broad_temp_root(path, broad=broad):
        return False
    try:
        resolved = path.expanduser().resolve(strict=False)
    except OSError:
        resolved = path.expanduser()
    return resolved.is_absolute() and len(resolved.parts) > 2


def _build_protected_index(protected: list[Path]) -> tuple[set[Path], set[Path]]:
    """Precompute exact protected paths and their ancestor sets for O(depth) overlap checks."""
    if not protected:
        return set(), set()
    broad = _broad_temp_roots()
    exact: set[Path] = set()
    ancestors: set[Path] = set()
    for item in protected:
        if not _protected_path(item, broad=broad):
            continue
        for key in _overlap_keys(item):
            exact.add(key)
            ancestors.add(key)
            ancestors.update(key.parents)
    return exact, ancestors


def _collect_protected_inodes(
    protected: list[Path],
) -> tuple[set[tuple[int, int]], set[tuple[int, int]]]:
    """Collect ``(st_dev, st_ino)`` for protected paths and their non-broad existing ancestors."""
    if not protected:
        return set(), set()
    broad = _broad_temp_roots()
    exact_inodes: set[tuple[int, int]] = set()
    ancestor_inodes: set[tuple[int, int]] = set()
    for item in protected:
        if not _protected_path(item, broad=broad):
            continue
        for key in _overlap_keys(item):
            try:
                st = os.lstat(key)
                if not stat.S_ISLNK(st.st_mode):
                    exact_inodes.add((st.st_dev, st.st_ino))
                    ancestor_inodes.add((st.st_dev, st.st_ino))
            except OSError:
                pass
            cur = key.parent
            while _protected_path(cur, broad=broad):
                try:
                    cst = os.lstat(cur)
                    if not stat.S_ISLNK(cst.st_mode):
                        ancestor_inodes.add((cst.st_dev, cst.st_ino))
                except OSError:
                    pass
                if cur.parent == cur:
                    break
                cur = cur.parent
    return exact_inodes, ancestor_inodes


def _overlaps_indexed(
    path: Path,
    exact: set[Path],
    ancestors: set[Path],
    *,
    exact_inodes: set[tuple[int, int]] | None = None,
    ancestor_inodes: set[tuple[int, int]] | None = None,
) -> bool:
    if path.is_symlink() or (not exact and not exact_inodes and not ancestor_inodes):
        return False
    if ancestor_inodes or exact_inodes:
        try:
            st = os.lstat(path)
            if not stat.S_ISLNK(st.st_mode):
                if ancestor_inodes and (st.st_dev, st.st_ino) in ancestor_inodes:
                    return True
        except OSError:
            pass
        if exact_inodes:
            broad = _broad_temp_roots()
            cur = path.parent
            while _protected_path(cur, broad=broad):
                try:
                    cst = os.lstat(cur)
                    if not stat.S_ISLNK(cst.st_mode) and (cst.st_dev, cst.st_ino) in exact_inodes:
                        return True
                except OSError:
                    pass
                if cur.parent == cur:
                    break
                cur = cur.parent
    for current in _overlap_keys(path):
        if current in ancestors:
            return True
        for parent in current.parents:
            if parent in exact:
                return True
    return False


def _identity(path: Path) -> Path:
    try:
        if path.is_symlink():
            return path.expanduser().absolute()
        return path.expanduser().resolve(strict=False)
    except OSError:
        return path.expanduser().absolute()


def _overlap_keys(path: Path) -> list[Path]:
    """Absolute, resolved, and (on macOS/Windows) case-folded paths so aliases still protect targets."""
    keys: list[Path] = []
    try:
        absolute = path.expanduser().absolute()
    except OSError:
        absolute = path
    keys.append(absolute)
    try:
        resolved = path.expanduser().resolve(strict=False)
    except OSError:
        resolved = absolute
    if resolved not in keys:
        keys.append(resolved)
    if sys.platform in ("darwin", "win32"):
        for base_k in list(keys):
            folded = Path(*(part.casefold() for part in base_k.parts)) if base_k.parts else base_k
            if folded not in keys:
                keys.append(folded)
    return keys


def _overlaps(path: Path, protected: list[Path]) -> bool:
    if path.is_symlink():
        return False
    current_keys = _overlap_keys(path)
    for item in protected:
        if not _protected_path(item):
            continue
        for current in current_keys:
            for other in _overlap_keys(item):
                if current == other:
                    return True
                try:
                    current.relative_to(other)
                    return True
                except ValueError:
                    pass
                try:
                    other.relative_to(current)
                    return True
                except ValueError:
                    pass
    return False


def _matches_tmp_prefix(name: str) -> bool:
    return any(name.startswith(prefix) for prefix in SAFE_TMP_PREFIXES)


def _is_probe_or_pub(name: str) -> bool:
    return name.startswith(PROBE_PUB_PREFIXES)


def _find_symlink(path: Path) -> Path | None:
    if path.is_symlink():
        return path
    if not path.is_dir():
        return None
    for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        for name in dirnames:
            child = base / name
            if child.is_symlink():
                return child
        dirnames[:] = [name for name in dirnames if not (base / name).is_symlink()]
        for name in filenames:
            child = base / name
            if child.is_symlink():
                return child
    return None


def _is_ephemeral_audit(name: str) -> bool:
    return name.startswith(EPHEMERAL_AUDIT_PREFIXES)


def _contains_git_worktree(path: Path, *, max_depth: int = 3) -> bool:
    """True when ``path`` is or contains a checkout within ``max_depth`` without following links.

    Skips heavy build/dependency directories (``node_modules``, ``target``, etc.) so
    hydrated checkouts are detected in milliseconds instead of walking tens of thousands
    of files.
    """
    if path.is_symlink() or not path.is_dir():
        return False
    if _has_git_marker(path):
        return True
    if max_depth <= 0:
        return False
    base_depth = len(path.parts)
    for dirpath, dirnames, _filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        depth = len(base.parts) - base_depth
        if depth >= max_depth:
            dirnames[:] = []
            continue
        kept: list[str] = []
        for name in dirnames:
            if name in _HEAVY_NON_GIT_DIRS:
                continue
            child = base / name
            if child.is_symlink():
                continue
            if _has_git_marker(child):
                return True
            if depth + 1 < max_depth:
                kept.append(name)
        dirnames[:] = kept
    return False


def _ephemeral_newest_mtime(path: Path, *, max_depth: int = 2) -> float:
    """Fast mtime bound for ephemeral audit snapshots without walking ``node_modules``."""
    newest = path.lstat().st_mtime
    if path.is_symlink() or not path.is_dir():
        return newest
    base_depth = len(path.parts)
    for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        depth = len(base.parts) - base_depth
        kept: list[str] = []
        for name in dirnames:
            child = base / name
            try:
                child_info = child.lstat()
            except OSError:
                continue
            newest = max(newest, child_info.st_mtime)
            if stat.S_ISLNK(child_info.st_mode):
                continue
            if depth < max_depth and name not in _HEAVY_NON_GIT_DIRS:
                kept.append(name)
        dirnames[:] = kept
        for name in filenames:
            child = base / name
            try:
                newest = max(newest, child.lstat().st_mtime)
            except OSError:
                pass
    return newest


def _ephemeral_tree_size(path: Path) -> int:
    """Sum regular-file sizes inside ``path`` without following or failing on internal symlinks."""
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode):
        return 0
    if stat.S_ISREG(info.st_mode):
        return info.st_size
    if not stat.S_ISDIR(info.st_mode):
        return 0
    total = 0
    for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        kept: list[str] = []
        for name in dirnames:
            child = base / name
            try:
                if not child.is_symlink():
                    kept.append(name)
            except OSError:
                pass
        dirnames[:] = kept
        for name in filenames:
            child = base / name
            try:
                cinfo = child.lstat()
            except OSError:
                continue
            if stat.S_ISREG(cinfo.st_mode):
                total += cinfo.st_size
    return total


def _delete_ephemeral_tree(path: Path) -> None:
    """Remove an ephemeral tree without following symlinks (internal symlinks are unlinked)."""
    if path.is_symlink():
        raise OSError(f"skip symlink: {path}")
    if path.is_file():
        path.unlink()
        return
    if not path.is_dir():
        return
    for dirpath, dirnames, filenames in os.walk(path, topdown=False, followlinks=False):
        base = Path(dirpath)
        for name in filenames:
            child = base / name
            try:
                child.unlink()
            except PermissionError:
                os.chmod(base, 0o700)
                if not child.is_symlink():
                    os.chmod(child, 0o600)
                child.unlink()
        for name in dirnames:
            child = base / name
            try:
                if child.is_symlink():
                    child.unlink()
                else:
                    child.rmdir()
            except PermissionError:
                os.chmod(base, 0o700)
                if child.is_symlink():
                    child.unlink()
                else:
                    os.chmod(child, 0o700)
                    child.rmdir()
    try:
        path.rmdir()
    except PermissionError:
        os.chmod(path, 0o700)
        path.rmdir()


def _has_git_marker(path: Path) -> bool:
    git = path / ".git"
    try:
        git.lstat()
    except OSError:
        return False
    return True


def _newest_mtime(path: Path) -> float:
    newest = path.lstat().st_mtime
    if not path.is_dir():
        return newest
    for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        kept: list[str] = []
        for name in dirnames:
            child = base / name
            if child.is_symlink():
                continue
            kept.append(name)
            try:
                newest = max(newest, child.lstat().st_mtime)
            except OSError:
                pass
        dirnames[:] = kept
        for name in filenames:
            child = base / name
            if child.is_symlink():
                continue
            try:
                newest = max(newest, child.lstat().st_mtime)
            except OSError:
                pass
    return newest


def _scan_tree_once(path: Path) -> tuple[Path | None, float, int]:
    """Return ``(symlink, newest_mtime, size)`` from a single non-following walk."""
    info = path.lstat()
    newest = info.st_mtime
    if stat.S_ISLNK(info.st_mode):
        return path, newest, 0
    if stat.S_ISREG(info.st_mode):
        return None, newest, info.st_size
    if not stat.S_ISDIR(info.st_mode):
        return None, newest, 0
    total = 0
    for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        kept: list[str] = []
        for name in dirnames:
            child = base / name
            try:
                child_info = child.lstat()
            except OSError:
                continue
            if stat.S_ISLNK(child_info.st_mode):
                return child, newest, total
            newest = max(newest, child_info.st_mtime)
            kept.append(name)
        dirnames[:] = kept
        for name in filenames:
            child = base / name
            try:
                child_info = child.lstat()
            except OSError:
                continue
            if stat.S_ISLNK(child_info.st_mode):
                return child, newest, total
            newest = max(newest, child_info.st_mtime)
            total += child_info.st_size
    return None, newest, total


def _tree_size(path: Path) -> int:
    if path.is_symlink():
        return 0
    if path.is_file():
        return path.lstat().st_size
    if not path.is_dir():
        return 0
    total = 0
    for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
        base = Path(dirpath)
        dirnames[:] = [name for name in dirnames if not (base / name).is_symlink()]
        for name in filenames:
            child = base / name
            if child.is_symlink():
                continue
            try:
                total += child.lstat().st_size
            except OSError:
                pass
    return total


def _delete_tree(path: Path) -> None:
    """Remove a real file or directory tree. Caller must have rejected symlinks."""
    if path.is_symlink():
        raise OSError(f"skip symlink: {path}")
    if path.is_file():
        path.unlink()
        return
    if not path.is_dir():
        return
    for child in sorted(path.iterdir(), key=lambda item: item.name):
        if child.is_symlink():
            raise OSError(f"skip symlink: {child}")
        _delete_tree(child)
    path.rmdir()


def _is_blocked_payload(path: Path, *, keep_verdicts: bool) -> bool:
    name = path.name.lower()
    if name in PROTECTED_JSON_NAMES:
        return True
    if not name.endswith(".json"):
        return False
    if keep_verdicts:
        return True
    return "verdict" in name or path.parent.name == "verdicts"


def _atomic_write_text(path: Path, text: str) -> None:
    if path.is_symlink() or path.parent.is_symlink():
        raise OSError(f"skip symlink: {path}")
    fd, temporary = tempfile.mkstemp(prefix=".prune-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def _write_pruned_note(artifact_dir: Path, names: list[str]) -> None:
    if artifact_dir.is_symlink() or not artifact_dir.is_dir():
        raise OSError(f"skip symlink: {artifact_dir}")
    if artifact_dir.parent.name != "artifacts":
        raise OSError(f"refused pruned note outside an artifact directory: {artifact_dir}")
    note = artifact_dir / "pruned.json"
    if note.is_symlink():
        raise OSError(f"skip symlink: {note}")
    previous: list[str] = []
    if note.is_file():
        try:
            payload = json.loads(note.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            payload = {}
        raw = payload.get("pruned") if isinstance(payload, dict) else None
        if isinstance(raw, list):
            previous = [str(item) for item in raw if isinstance(item, str) and item not in {"", "."}]
    merged = list(previous)
    for name in names:
        if name and name not in merged and name.lower() not in PROTECTED_JSON_NAMES:
            merged.append(name)
    body = {
        "schema_version": 1,
        "pruned": merged,
        "timestamp": _now_iso(),
    }
    _atomic_write_text(note, json.dumps(body, ensure_ascii=False, indent=2) + "\n")


def _now_iso() -> str:
    return utc_now_iso()


def _note_dir(media: Path) -> Path:
    parent = media.parent
    if parent.name in ("files", "frames"):
        return parent.parent
    return parent


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except ProcessLookupError:
        return False
    except OSError:
        return False


def _dead_coordinator_run(
    runs_dirs: list[Path],
    run_id: str,
    *,
    updated_at: str = "",
    grace_secs: float | None = None,
) -> bool:
    """Return True when ``worktree_gc.coordinator_liveness`` reports ``dead``.

    Lock files and ``coordinator.pid`` win. A ``running`` or ``paused`` run with
    neither, whose ``updated_at`` is older than the grace window, is dead. A
    fresh run with no pid file stays protected (liveness ``unknown``).
    """
    if not run_id or not runs_dirs:
        return False
    from . import worktree_gc

    kwargs: dict[str, Any] = {"updated_at": updated_at}
    if grace_secs is not None:
        kwargs["grace_secs"] = grace_secs
    try:
        state = worktree_gc.coordinator_liveness(runs_dirs, run_id, **kwargs)
    except (OSError, ValueError, TypeError):
        return False
    return state == "dead"


_HFLOW_RUN_ID_RE = re.compile(r"\bHFLOW_RUN_ID=([^\s'\"]+)")
_HFLOW_LEDGER_DB_RE = re.compile(r"HFLOW_LEDGER_DB=(?:\"([^\"]*)\"|'([^']*)'|(\S+))")
_HC_SESSION_BAD_RE = re.compile(r"[\x00-\x1f/\\:*?\"<>|]")


def _herdr_session_name() -> str:
    """Return the Herdr session name. Invalid names raise ``ValueError``."""
    name = os.environ.get("HC_SESSION", "").strip() or "default"
    if name in (".", "..") or _HC_SESSION_BAD_RE.search(name):
        raise ValueError(f"HC_SESSION {name!r} can't be a folder name")
    return name


def herdr_state_dir() -> Path:
    """Session state directory. Does not create it and does not start Herdr core.

    ``hc rm`` inherits ``HC_SOCKET``. When that variable is set, the inventory
    is the ``terminals.json`` beside that socket so planning and removal use
    one session. Otherwise ``HC_SESSION`` selects the state directory.
    """
    socket = os.environ.get("HC_SOCKET", "").strip()
    if socket:
        path = Path(socket).expanduser()
        if not path.is_absolute():
            raise OSError("HC_SOCKET must be an absolute path")
        if path.is_symlink() or path.parent.is_symlink():
            raise OSError("refuse symlink HC_SOCKET")
        if not path.name or path.parent == path:
            raise OSError("HC_SOCKET has no session directory")
        return path.parent
    session = _herdr_session_name()
    if os.name == "nt":
        local = os.environ.get("LOCALAPPDATA", "").strip()
        if not local:
            raise OSError("LOCALAPPDATA is unset")
        base = Path(local).expanduser()
    else:
        state_home = os.environ.get("XDG_STATE_HOME", "").strip()
        base = Path(state_home).expanduser() if state_home else Path.home() / ".local" / "state"
    return base / "herdr-core" / session


def _terminal_rows(body: Any) -> list[dict[str, Any]]:
    """Return terminal objects. A non-object entry is an error, not an empty list."""
    rows: list[dict[str, Any]] = []
    if isinstance(body, dict):
        for key, value in body.items():
            if not isinstance(value, dict):
                raise ValueError("terminal inventory entry is not an object")
            row = dict(value)
            if not str(row.get("address") or "").strip():
                row["address"] = str(key)
            if not str(row.get("id") or "").strip():
                row["id"] = str(row.get("address") or key)
            rows.append(row)
        return rows
    if isinstance(body, list):
        for item in body:
            if not isinstance(item, dict):
                raise ValueError("terminal inventory entry is not an object")
            rows.append(dict(item))
        return rows
    raise ValueError("terminal inventory has no terminal list")


def _normalize_terminal_inventory(payload: Any) -> list[dict[str, Any]]:
    """Return terminal records from a ``terminals.json`` document.

    ``{"terminals": {}}``, ``{}``, and ``[]`` are empty inventories. A dict
    that is not a terminal map, or a collection containing a non-object, raises.
    """
    if isinstance(payload, dict) and "terminals" in payload:
        return _terminal_rows(payload.get("terminals"))
    if isinstance(payload, (dict, list)):
        return _terminal_rows(payload)
    raise ValueError("terminal inventory has no terminal list")


def read_terminal_inventory() -> list[dict[str, Any]]:
    """Read Herdr's on-disk terminal inventory without starting the core.

    A missing ``terminals.json`` is an empty inventory. A symlink, unreadable
    file, or invalid document raises. This never executes ``hc`` and never
    opens the core start lock.
    """
    path = herdr_state_dir() / "terminals.json"
    if path.is_symlink():
        raise OSError("refuse symlink terminal inventory")
    if not path.exists():
        return []
    if not path.is_file():
        raise OSError("terminal inventory is not a file")
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, os.O_RDONLY | nofollow)
    except OSError as exc:
        raise OSError(f"terminal inventory unreadable: {exc.strerror or exc}") from exc
    try:
        with os.fdopen(fd, "r", encoding="utf-8") as handle:
            fd = -1
            payload = json.load(handle)
    except ValueError as exc:
        raise ValueError(f"terminal inventory is invalid JSON: {exc}") from exc
    finally:
        if fd >= 0:
            os.close(fd)
    return _normalize_terminal_inventory(payload)


def _default_list_live_terminals() -> list[dict[str, Any]]:
    """Live terminals from the on-disk inventory. Never starts Herdr core."""
    return [
        item for item in read_terminal_inventory()
        if str(item.get("state") or "").strip().lower() == "live"
    ]


def _default_close_terminal(tid: str) -> bool:
    from . import v1_driver
    return bool(v1_driver.close_terminal_by_id(tid))


def _scan_orphan_terminals(
    ledger: Any,
    active_set: set[str],
    *,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
) -> tuple[list[PruneItem], list[str]]:
    """Find live local ``hf-*`` worker terminals owned by finished/cancelled/dead-coordinator runs."""
    if ledger is None or not hasattr(ledger, "list_runs"):
        return [], []
    try:
        try:
            runs = ledger.list_runs(limit=1_000_000)
        except TypeError:
            runs = ledger.list_runs()
    except Exception as exc:
        return [], [f"ledger list_runs failed during terminal scan: {exc}"]

    known_inactive: set[str] = set()
    tid_to_run: dict[str, str] = {}
    active_tids: set[str] = set()
    for run in runs or []:
        if not isinstance(run, dict):
            continue
        run_id = str(run.get("run_id") or "").strip()
        if not run_id:
            continue
        if not hasattr(ledger, "list_attempts"):
            if run_id not in active_set:
                known_inactive.add(run_id)
            continue
        try:
            attempts = ledger.list_attempts(run_id)
        except Exception:
            continue
        if run_id in active_set:
            for attempt in attempts or []:
                if not isinstance(attempt, dict):
                    continue
                tid = str(attempt.get("terminal_id") or "").strip()
                for key in _lookup_keys(tid):
                    active_tids.add(key)
                    tid_to_run.pop(key, None)
            continue
        known_inactive.add(run_id)
        for attempt in attempts or []:
            if not isinstance(attempt, dict):
                continue
            host = str(attempt.get("host") or "local").strip().lower() or "local"
            tid = str(attempt.get("terminal_id") or "").strip()
            # Orphan kill only targets local terminals; remote attempts must never prove local ownership.
            if not tid or host != "local" or _is_machine_qualified(tid):
                continue
            if tid not in active_tids:
                tid_to_run[tid] = run_id

    # An empty ``attempts.terminal_id`` still owns a live terminal when the
    # process command carries ``HFLOW_RUN_ID=<run_id>`` (typical after SIGKILL
    # before the attempt row was updated). Scan those inactive runs too.
    if not tid_to_run and not known_inactive and list_terminals_fn is None:
        return [], []

    caller_tid = os.environ.get("HC_TERMINAL_ID", "").strip()
    fetcher = list_terminals_fn or _default_list_live_terminals
    try:
        terminals = fetcher()
    except Exception as exc:
        return [], [f"list terminals failed: {exc}"]

    items: list[PruneItem] = []
    seen_tids: set[str] = set()
    for term in terminals or []:
        if not isinstance(term, dict):
            continue
        if str(term.get("state") or "").strip().lower() != "live":
            continue
        tid = str(term.get("address") or term.get("id") or term.get("tid") or "").strip()
        name = str(term.get("name") or "").strip()
        if not tid or tid == caller_tid or tid in seen_tids or not name.startswith("hf-"):
            continue
        idents = _terminal_idents(term)
        if any(_is_machine_qualified(ident) for ident in idents):
            continue
        command_text = _terminal_command_text(term)
        cmd_run_ids = [
            match.group(1).strip()
            for match in _HFLOW_RUN_ID_RE.finditer(command_text)
            if match.group(1).strip()
        ]
        if any(run_id in active_set for run_id in cmd_run_ids):
            continue
        ident_keys = [key for ident in idents for key in _lookup_keys(ident)]
        if any(key in active_tids for key in ident_keys):
            continue
        owner_run_id = next((run_id for run_id in cmd_run_ids if run_id in known_inactive), "")
        if not owner_run_id:
            owner_run_id = next((tid_to_run[ident] for ident in idents if ident in tid_to_run), "")
        if not owner_run_id:
            continue
        seen_tids.add(tid)
        items.append(PruneItem(
            kind="orphan_terminal",
            path=tid,
            size_bytes=0,
            age_secs=0.0,
            reason="orphan_terminal",
            run_id=owner_run_id,
        ))
    return items, []


def _default_list_all_terminals() -> list[dict[str, Any]]:
    """Return every Herdr terminal from the on-disk inventory.

    A missing inventory is ``[]``. Unreadable or invalid inventories raise so
    callers do not treat a failed listing as an empty successful plan. This
    never executes ``hc`` and never opens the core start lock.
    """
    return read_terminal_inventory()


_HC_RM_ABSENT_RE = re.compile(
    r"(?:unknown\s+terminal|no\s+such\s+terminal|"
    r"terminal\s+(?:not\s+found|does\s+not\s+exist|already\s+(?:removed|absent|gone))|"
    r"already\s+(?:removed|absent|gone))",
    re.IGNORECASE,
)
_HC_RM_INFRA_RE = re.compile(
    r"socket|start\s+lock|core\s+lock|\bipc\b|connection\s+refused|daemon",
    re.IGNORECASE,
)


def _default_rm_terminal(tid: str) -> bool:
    """Remove one terminal with ``hc rm``.

    True when the command exits 0 or the terminal is already absent.
    The caller's ``HC_TERMINAL_ID`` is never removed.
    """
    tid = str(tid or "").strip()
    if not tid:
        return False
    caller_tid = os.environ.get("HC_TERMINAL_ID", "").strip()
    if caller_tid and tid == caller_tid:
        return False
    try:
        from . import v1_driver
        hc = v1_driver.hc_bin()
    except Exception:
        hc = "hc"
    try:
        proc = subprocess.run(
            [hc, "rm", tid],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    if proc.returncode == 0:
        return True
    combined = f"{proc.stderr or ''}\n{proc.stdout or ''}"
    if _HC_RM_INFRA_RE.search(combined):
        return False
    return bool(_HC_RM_ABSENT_RE.search(combined))


def _terminal_idents(term: dict[str, Any]) -> list[str]:
    found: list[str] = []
    for key in ("address", "id", "tid"):
        value = str(term.get(key) or "").strip()
        if value and value not in found:
            found.append(value)
    return found


def _terminal_command_text(term: dict[str, Any]) -> str:
    chunks: list[str] = []
    for key in ("command", "argv", "env", "restart_env"):
        raw = term.get(key)
        if isinstance(raw, dict):
            chunks.extend(f"{name}={value}" for name, value in raw.items())
        elif isinstance(raw, (list, tuple)):
            chunks.extend(str(part) for part in raw)
        elif raw is not None:
            chunks.append(str(raw))
    return "\n".join(chunks)


def _is_machine_qualified(ident: str) -> bool:
    """True for addresses such as ``machine/t7`` or ``user@host:t7``."""
    text = str(ident or "").strip()
    if not text or any(char.isspace() for char in text):
        return False
    if "/" in text or "\\" in text:
        return True
    if "@" in text and ":" in text.split("@", 1)[1]:
        return True
    if text.count(":") == 1:
        left, right = text.split(":", 1)
        if left and right and left not in (".", ".."):
            return True
    return False


def _lookup_keys(ident: str) -> list[str]:
    """Identity keys for a terminal address, including its bare id."""
    text = str(ident or "").strip()
    if not text:
        return []
    keys = [text]
    bare = ""
    if "/" in text:
        bare = text.rsplit("/", 1)[-1].strip()
    elif "@" in text and ":" in text.split("@", 1)[1]:
        bare = text.rsplit(":", 1)[-1].strip()
    elif _is_machine_qualified(text) and text.count(":") == 1:
        bare = text.split(":", 1)[1].strip()
    if bare and bare not in keys:
        keys.append(bare)
    return keys


def _terminal_host_and_bare(ident: str, *, default_host: str = "local") -> tuple[str, str]:
    """Split ``ident`` into ``(normalized_host, bare_id)`` preserving host identity."""
    text = str(ident or "").strip()
    fallback_host = str(default_host or "local").strip().lower() or "local"
    if not text:
        return fallback_host, ""
    if "/" in text:
        host, bare = text.rsplit("/", 1)
        host = host.strip().lower() or fallback_host
        return host, bare.strip()
    if "\\" in text:
        host, bare = text.rsplit("\\", 1)
        host = host.strip().lower() or fallback_host
        return host, bare.strip()
    if "@" in text and ":" in text.split("@", 1)[1]:
        left, bare = text.rsplit(":", 1)
        host = left.split("@", 1)[1].strip().lower() or fallback_host
        return host, bare.strip()
    if _is_machine_qualified(text) and text.count(":") == 1:
        host, bare = text.split(":", 1)
        return host.strip().lower() or fallback_host, bare.strip()
    return fallback_host, text


def _attempt_host_keys(attempt: dict[str, Any]) -> list[tuple[str, str, bool]]:
    """Host-scoped ``(host, bare_tid, qualified)`` keys for an attempt."""
    tid = str(attempt.get("terminal_id") or "").strip()
    if not tid:
        return []
    raw_host = str(attempt.get("host") or "local").strip().lower() or "local"
    if _is_machine_qualified(tid):
        qual_host, bare = _terminal_host_and_bare(tid, default_host=raw_host)
        return [(qual_host, bare, True)] if bare else []
    if raw_host == "local":
        return [("local", tid, False)]
    if raw_host == "remote":
        return [("remote", tid, False)]
    return [(raw_host, tid, True)]


def _remember_terminal_owner(
    mapping: dict[Any, str],
    key: Any,
    run_id: str,
    active_set: set[str],
) -> None:
    """Keep an active run's claim when an inactive attempt names the same terminal."""
    current = mapping.get(key)
    if current is None or current == run_id or (run_id in active_set and current not in active_set):
        mapping[key] = run_id


def _run_proven_inactive(run_id: str, active_set: set[str], known_runs: set[str]) -> bool:
    return bool(run_id) and run_id in known_runs and run_id not in active_set


def _finished_age_secs(raw: Any, now: float) -> float:
    """Age from numeric ``finished_ms`` epoch milliseconds, else ``0.0``."""
    if isinstance(raw, bool) or raw is None:
        return 0.0
    try:
        if isinstance(raw, str):
            text = raw.strip()
            if not text:
                return 0.0
            millis = float(text)
        elif isinstance(raw, (int, float)):
            millis = float(raw)
        else:
            return 0.0
    except (TypeError, ValueError):
        return 0.0
    if millis != millis or millis in (float("inf"), float("-inf")):
        return 0.0
    return max(0.0, float(now) - (millis / 1000.0))


def _ledger_runs(ledger: Any) -> tuple[list[Any], list[str]]:
    if ledger is None or not hasattr(ledger, "list_runs"):
        return [], []
    try:
        try:
            runs = ledger.list_runs(limit=1_000_000)
        except TypeError:
            runs = ledger.list_runs()
    except Exception as exc:
        return [], [f"ledger list_runs failed during finished terminal scan: {exc}"]
    return list(runs or []), []


def _ledger_tid_to_run(
    ledger: Any,
    active_set: set[str],
    known_runs: set[str] | None = None,
    active_alias_owners: dict[str, str] | None = None,
) -> tuple[dict[tuple[str, str, bool], str], list[str]]:
    """Map host-scoped ``(host, bare_tid, qualified)`` keys to run ids; active runs also populate alias guards."""
    runs, errors = _ledger_runs(ledger)
    if errors:
        return {}, errors
    mapping: dict[tuple[str, str, bool], str] = {}
    if not hasattr(ledger, "list_attempts"):
        for run in runs:
            if isinstance(run, dict):
                run_id = str(run.get("run_id") or "").strip()
                if run_id and known_runs is not None:
                    known_runs.add(run_id)
        return mapping, []
    for run in runs:
        if not isinstance(run, dict):
            continue
        run_id = str(run.get("run_id") or "").strip()
        if not run_id:
            continue
        if known_runs is not None:
            known_runs.add(run_id)
        try:
            attempts = ledger.list_attempts(run_id)
        except Exception:
            continue
        for attempt in attempts or []:
            if not isinstance(attempt, dict):
                continue
            tid = str(attempt.get("terminal_id") or "").strip()
            if not tid:
                continue
            for host_key in _attempt_host_keys(attempt):
                _remember_terminal_owner(mapping, host_key, run_id, active_set)
            if run_id in active_set and active_alias_owners is not None:
                for alias in _lookup_keys(tid):
                    active_alias_owners.setdefault(alias, run_id)
    return mapping, []


def _merge_ledger_runs(
    view: Any,
    active_set: set[str],
    active_ids: list[str] | None,
    known_runs: set[str],
) -> None:
    """Merge run statuses from ``view`` into ``known_runs`` / ``active_set`` before indexing attempts."""
    runs, _errors = _ledger_runs(view)
    for run in runs:
        if not isinstance(run, dict):
            continue
        run_id = str(run.get("run_id") or "").strip()
        status = str(run.get("status") or "").strip().lower()
        if not run_id:
            continue
        known_runs.add(run_id)
        if status in ACTIVE_RUN_STATUSES and run_id not in active_set:
            active_set.add(run_id)
            if active_ids is not None:
                active_ids.append(run_id)


def _merge_ledger_ownership(
    view: Any,
    active_set: set[str],
    active_ids: list[str] | None,
    mapping: dict[tuple[str, str, bool], str],
    known_runs: set[str],
    active_alias_owners: dict[str, str] | None = None,
) -> None:
    _merge_ledger_runs(view, active_set, active_ids, known_runs)
    extra, _map_errors = _ledger_tid_to_run(view, active_set, None, active_alias_owners)
    for host_key, run_id in extra.items():
        _remember_terminal_owner(mapping, host_key, run_id, active_set)


def _unquote_assignment(value: str) -> str:
    text = str(value or "").strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'":
        return text[1:-1].strip()
    return text


def _ledger_paths_in_text(text: str) -> list[str]:
    """Ledger paths inside a free-form command string. Quoted values keep spaces."""
    found: list[str] = []
    for match in _HFLOW_LEDGER_DB_RE.finditer(text or ""):
        raw = _unquote_assignment(next((group for group in match.groups() if group is not None), ""))
        if raw and raw not in found:
            found.append(raw)
    return found


def _ledger_db_paths_from_term(term: dict[str, Any]) -> list[str]:
    """Ledger paths from argv elements and env values, without splitting on spaces.

    Worker launch stores ``HFLOW_LEDGER_DB=<path>`` as one argv element. A path
    that contains spaces is that whole element, not the first token.
    """
    found: list[str] = []

    def add(value: object) -> None:
        text = _unquote_assignment(str(value or ""))
        if text and text not in found:
            found.append(text)

    def from_argv_element(text: str) -> None:
        if text.startswith("HFLOW_LEDGER_DB="):
            add(text.split("=", 1)[1])
            return
        for item in _ledger_paths_in_text(text):
            add(item)

    for key in ("argv", "env", "restart_env", "command"):
        raw = term.get(key)
        if isinstance(raw, dict):
            if "HFLOW_LEDGER_DB" in raw:
                add(raw.get("HFLOW_LEDGER_DB"))
            for name, value in raw.items():
                from_argv_element(str(name))
                if isinstance(value, str) and not str(name).startswith("HFLOW_LEDGER_DB"):
                    from_argv_element(value)
        elif isinstance(raw, (list, tuple)):
            for part in raw:
                from_argv_element(str(part))
        elif isinstance(raw, str):
            stripped = raw.strip()
            if stripped.startswith("HFLOW_LEDGER_DB=") and not any(ch.isspace() for ch in stripped.split("=", 1)[1]):
                add(stripped.split("=", 1)[1])
            else:
                for item in _ledger_paths_in_text(stripped):
                    add(item)
    return found


def _load_foreign_ledger_views(
    paths: Iterable[str],
    known_db_paths: set[str],
    cache: dict[str, Any],
    errors: list[str],
) -> tuple[list[_LedgerView], set[str]]:
    """Read-only load foreign ledgers without indexing attempts yet; returns ``(views, unreadable_keys)``."""
    views: list[_LedgerView] = []
    unreadable: set[str] = set()
    for raw in paths:
        key = _path_key(Path(raw))
        if key in known_db_paths:
            continue
        if key in cache:
            cached = cache[key]
            if cached is False:
                unreadable.add(key)
            elif isinstance(cached, _LedgerView):
                views.append(cached)
            continue
        path = Path(key)
        if path.is_symlink():
            errors.append(f"skip symlink: {path}")
            cache[key] = False
            unreadable.add(key)
            continue
        view, view_errors, blocked = _read_only_ledger(path)
        if blocked:
            errors.extend(view_errors)
            cache[key] = False
            unreadable.add(key)
            continue
        if not isinstance(view, _LedgerView):
            view = _LedgerView([], {})
        cache[key] = view
        views.append(view)
    return views, unreadable


def _bind_foreign_ledgers(
    paths: list[str],
    known_db_paths: set[str],
    cache: dict[str, Any],
    active_set: set[str],
    active_ids: list[str] | None,
    mapping: dict[tuple[str, str, bool], str],
    known_runs: set[str],
    errors: list[str],
    active_alias_owners: dict[str, str] | None = None,
) -> bool:
    """Load ledgers named by the terminal. False when one cannot be read."""
    views, unreadable = _load_foreign_ledger_views(paths, known_db_paths, cache, errors)
    for view in views:
        _merge_ledger_runs(view, active_set, active_ids, known_runs)
    for view in views:
        extra, _map_errors = _ledger_tid_to_run(view, active_set, None, active_alias_owners)
        for host_key, run_id in extra.items():
            _remember_terminal_owner(mapping, host_key, run_id, active_set)
    return not unreadable


def _default_hflow_home() -> Path:
    """Legacy batch root. Spawn state ignores ``HFLOW_HOME`` and uses this path."""
    return (Path.home() / ".herdr" / "hflow").resolve()


def _batch_state_roots() -> list[Path]:
    """Default home plus ``HFLOW_HOME`` when they differ."""
    roots: list[Path] = []
    seen: set[str] = set()
    for candidate in (_default_hflow_home(), hflow_home()):
        key = _path_key(candidate)
        if key in seen:
            continue
        seen.add(key)
        roots.append(candidate)
    return roots


def _open_batch_root(root: Path, errors: list[str]) -> tuple[set[str], bool]:
    """Terminal ids in one batch root. The second value means the root is unreadable."""
    protected: set[str] = set()
    if root.is_symlink():
        errors.append("batch state root is a symlink")
        return set(), True
    if not root.exists():
        return set(), False
    if not root.is_dir():
        errors.append("batch state root is not a directory")
        return set(), True
    try:
        slugs = list(root.iterdir())
    except OSError as exc:
        errors.append(f"batch state scan failed: {exc}")
        return set(), True
    blocked = False
    for slug in slugs:
        if slug.is_symlink() or not slug.is_dir():
            continue
        try:
            batches = list(slug.iterdir())
        except OSError as exc:
            errors.append(f"batch state scan failed: {slug.name}: {exc}")
            blocked = True
            continue
        for batch in batches:
            if batch.is_symlink() or not batch.is_dir():
                continue
            state_path = batch / "state.json"
            if not state_path.exists() and not state_path.is_symlink():
                continue
            if state_path.is_symlink() or not state_path.is_file():
                errors.append(f"batch state unreadable: {batch.name}")
                blocked = True
                continue
            try:
                state = json.loads(state_path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                errors.append(f"batch state unreadable: {batch.name}: {exc}")
                blocked = True
                continue
            if not isinstance(state, dict) or state.get("closed"):
                continue
            for worker in state.get("workers") or []:
                if not isinstance(worker, dict):
                    continue
                tid = str(worker.get("tid") or worker.get("terminal_id") or "").strip()
                if tid:
                    protected.add(tid)
    return protected, blocked


def _open_batch_terminal_ids(errors: list[str]) -> tuple[set[str], bool]:
    """Terminal ids owned by open legacy spawn batches.

    Batches written under the default home stay protected when ``HFLOW_HOME``
    points somewhere else. The second value is True when ownership could not
    be read safely.
    """
    protected: set[str] = set()
    blocked = False
    for root in _batch_state_roots():
        tids, root_blocked = _open_batch_root(root, errors)
        protected.update(tids)
        blocked = blocked or root_blocked
    return protected, blocked


def _protect_live_ui_locks(
    runs_dirs: list[Path],
    active_set: set[str],
    active_ids: list[str],
    errors: list[str],
) -> None:
    """Treat a live ``ui-verify/.active.pid`` as an active run, even with ``--no-scratch``."""
    for runs_dir in runs_dirs:
        if runs_dir.is_symlink() or not runs_dir.exists() or not runs_dir.is_dir():
            continue
        for run_dir in _iter_child_dirs(runs_dir, errors):
            scratch = run_dir / "ui-verify"
            if scratch.is_symlink() or not scratch.is_dir():
                continue
            if not _has_live_pid_lock(scratch):
                continue
            run_id = run_dir.name
            if run_id not in active_set:
                active_set.add(run_id)
                active_ids.append(run_id)


def _reload_active_runs(
    ledger: Any,
    runs_dirs: list[Path],
    active_set: set[str],
    active_ids: list[str],
    errors: list[str],
    *,
    awaiting_closeout_max_age_days: float = 14.0,
) -> bool:
    """Re-read active runs and ui-verify locks. False when the ledger cannot be trusted.

    A file-backed snapshot is loaded again here. Reusing the rows captured
    before terminal discovery would miss a run that became active while the
    inventory was being read.
    """
    reloader = getattr(ledger, "reload_from_disk", None)
    if callable(reloader):
        reload_errors, reload_blocked = reloader()
        errors.extend(reload_errors)
        if reload_blocked:
            return False
    ids, _worktrees, refresh_errors, blocked = _active_runs(
        ledger,
        runs_dirs=runs_dirs,
        awaiting_closeout_max_age_days=awaiting_closeout_max_age_days,
    )
    errors.extend(refresh_errors)
    if blocked:
        return False
    active_set.clear()
    active_ids.clear()
    for run_id in ids:
        if run_id not in active_set:
            active_set.add(run_id)
            active_ids.append(run_id)
    _protect_live_ui_locks(runs_dirs, active_set, active_ids, errors)
    return True


def _owner_run_ids(
    idents: list[str],
    mapping: dict[tuple[str, str, bool], str],
    active_alias_owners: dict[str, str] | None = None,
) -> list[str]:
    """Host-scoped owners for ``idents``, plus conservative active-run alias guards."""
    owners: list[str] = []
    # If any identifier is machine-qualified (including ``local/t7``), it is qualified and
    # must NEVER match an unqualified local attempt ``("local", bare, False)``.
    qualified_hosts: list[str] = []
    for ident in idents:
        if _is_machine_qualified(ident):
            host, _bare = _terminal_host_and_bare(ident)
            if host and host not in qualified_hosts:
                qualified_hosts.append(host)
    is_qualified = bool(qualified_hosts)
    default_host = qualified_hosts[0] if qualified_hosts else "local"
    for ident in idents:
        host, bare = _terminal_host_and_bare(ident, default_host=default_host)
        if bare:
            owner = mapping.get((host, bare, is_qualified), "")
            if not owner:
                owner = mapping.get(("remote", bare, False), "")
            if owner and owner not in owners:
                owners.append(owner)
        if active_alias_owners:
            for alias in _lookup_keys(ident):
                active_owner = active_alias_owners.get(alias, "")
                if active_owner and active_owner not in owners:
                    owners.append(active_owner)
    return owners


def _scan_finished_terminals(
    ledger: Any,
    active_set: set[str],
    *,
    include_all: bool = False,
    list_all_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    now: float | None = None,
    protected_tids: set[str] | None = None,
    ownership_blocked: bool = False,
    known_db_paths: set[str] | None = None,
    active_ids: list[str] | None = None,
    refresh_active: Callable[[], bool] | None = None,
    remembered_foreign_dbs: set[str] | None = None,
) -> tuple[list[PruneItem], list[str]]:
    """Plan ``hc rm`` for finished Herdr terminals.

    Only ``state == finished`` is eligible. Live terminals and the
    ``HC_TERMINAL_ID`` caller are skipped. Identifiers in ``address``, ``id``,
    and ``tid`` are de-duplicated. Default scope is finished ``hf-*`` terminals
    that are not owned by ``active_set`` (command/argv/env ``HFLOW_RUN_ID`` or
    any ledger attempt). An active attempt wins when several runs share a
    terminal id. Finished ``hf-*`` terminals whose run is inactive or gone from
    the consulted ledger are eligible. Machine-qualified addresses are eligible
    only when a consulted ledger shows that owning run inactive or gone.
    ``include_all`` also selects other finished terminals, still protecting any
    terminal whose run is active. Open legacy batches and live ui-verify locks
    are protected by the caller via ``protected_tids`` and ``active_set``.
    """
    known_runs: set[str] = set()
    _early_map, errors = _ledger_tid_to_run(ledger, active_set, known_runs)
    if errors or ownership_blocked:
        return [], errors

    moment = time.time() if now is None else float(now)
    caller_tid = os.environ.get("HC_TERMINAL_ID", "").strip()
    caller_keys = set(_lookup_keys(caller_tid))
    fetcher = list_all_terminals_fn or _default_list_all_terminals
    try:
        terminals = fetcher()
    except Exception as exc:
        errors.append(f"list terminals failed: {exc}")
        return [], errors
    if refresh_active is not None and not refresh_active():
        errors.append("finished terminal ownership recheck failed")
        return [], errors

    known_runs.clear()
    active_alias_owners: dict[str, str] = {}
    batch_tids = protected_tids or set()
    consulted = set(known_db_paths or ())
    ledger_cache: dict[str, Any] = {}

    # Pass 1A: discover EVERY foreign ledger path (remembered from earlier scans plus current inventory)
    # and load all views + merge ALL run statuses BEFORE indexing any attempts (100% order-independent).
    raw_terms = [term for term in (terminals or []) if isinstance(term, dict)]
    foreign_paths: list[str] = []
    seen_foreign_keys: set[str] = set()
    for prev_key in sorted(remembered_foreign_dbs or ()):
        if prev_key not in seen_foreign_keys:
            seen_foreign_keys.add(prev_key)
            foreign_paths.append(prev_key)
    for term in raw_terms:
        for raw_path in _ledger_db_paths_from_term(term):
            key = _path_key(Path(raw_path))
            if remembered_foreign_dbs is not None and key not in consulted:
                remembered_foreign_dbs.add(key)
            if key not in seen_foreign_keys:
                seen_foreign_keys.add(key)
                foreign_paths.append(raw_path)

    primary_runs, primary_run_errors = _ledger_runs(ledger)
    if primary_run_errors:
        return [], errors + primary_run_errors
    for run in primary_runs:
        if isinstance(run, dict):
            run_id = str(run.get("run_id") or "").strip()
            if run_id:
                known_runs.add(run_id)

    foreign_views, unreadable_ledgers = _load_foreign_ledger_views(
        foreign_paths, consulted, ledger_cache, errors,
    )
    for view in foreign_views:
        _merge_ledger_runs(view, active_set, active_ids, known_runs)

    # Pass 1B: now that ``active_set`` and ``known_runs`` are complete across all ledgers,
    # index attempts from primary + every foreign ledger commutatively.
    tid_to_run, remap_errors = _ledger_tid_to_run(ledger, active_set, known_runs, active_alias_owners)
    if remap_errors:
        return [], errors + remap_errors
    for view in foreign_views:
        extra, _map_errors = _ledger_tid_to_run(view, active_set, None, active_alias_owners)
        for host_key, run_id in extra.items():
            _remember_terminal_owner(tid_to_run, host_key, run_id, active_set)

    # Pass 2: classify finished candidates against the complete merged ownership snapshot.
    unreadable_remembered = bool(remembered_foreign_dbs and (unreadable_ledgers & remembered_foreign_dbs))
    items: list[PruneItem] = []
    seen_tids: set[tuple[str, str]] = set()
    for term in raw_terms:
        if str(term.get("state") or "").strip().lower() != "finished":
            continue
        idents = _terminal_idents(term)
        ident_keys = [key for ident in idents for key in _lookup_keys(ident)]
        q_hosts = [
            _terminal_host_and_bare(ident)[0]
            for ident in idents
            if _is_machine_qualified(ident)
        ]
        term_host = q_hosts[0] if q_hosts else "local"
        scoped_idents = [(term_host, ident) for ident in idents]
        if not idents or (caller_keys and any(key in caller_keys for key in ident_keys)):
            if idents and caller_tid:
                seen_tids.update(scoped_idents)
            continue
        if any(scoped in seen_tids for scoped in scoped_idents):
            continue
        seen_tids.update(scoped_idents)
        name = str(term.get("name") or "").strip()
        is_hf = name.startswith("hf-")
        if not is_hf and not include_all:
            continue
        term_db_paths = _ledger_db_paths_from_term(term)
        if unreadable_remembered or any(_path_key(Path(raw_path)) in unreadable_ledgers for raw_path in term_db_paths):
            continue
        if any(key in batch_tids for key in ident_keys):
            continue
        command_text = _terminal_command_text(term)
        cmd_ids: list[str] = []
        for match in _HFLOW_RUN_ID_RE.finditer(command_text):
            cmd_run_id = match.group(1).strip()
            if cmd_run_id and cmd_run_id not in cmd_ids:
                cmd_ids.append(cmd_run_id)
        owners = list(cmd_ids)
        for run_id in _owner_run_ids(idents, tid_to_run, active_alias_owners):
            if run_id not in owners:
                owners.append(run_id)
        if any(run_id in active_set for run_id in owners):
            continue
        if any(_is_machine_qualified(ident) for ident in idents):
            if not owners or not all(
                _run_proven_inactive(run_id, active_set, known_runs) for run_id in owners
            ):
                continue
        items.append(PruneItem(
            kind="finished_terminal",
            path=idents[0],
            size_bytes=0,
            age_secs=_finished_age_secs(term.get("finished_ms"), moment),
            reason="finished_hf_terminal" if is_hf else "finished_terminal",
            run_id=cmd_ids[0] if cmd_ids else (owners[0] if owners else ""),
        ))
    return items, errors


def _has_live_pid_lock(scratch: Path) -> bool:
    """Return True if any sub-capture holds an active ``.active.pid`` lock."""
    try:
        candidates = [scratch / ".active.pid"]
        for child in scratch.iterdir():
            if not child.is_symlink() and child.is_dir():
                candidates.append(child / ".active.pid")
    except OSError:
        return False
    for lock in candidates:
        try:
            if lock.is_symlink() or not lock.is_file():
                continue
            raw = lock.read_text(encoding="utf-8", errors="replace").strip()
            pid = int(raw.splitlines()[0].strip()) if raw else 0
            if pid <= 0:
                continue
            try:
                os.kill(pid, 0)
                return True
            except PermissionError:
                return True
            except ProcessLookupError:
                continue
        except (OSError, ValueError):
            continue
    return False


def cleanup_run_ui_scratch(run_dir: Path | str, *, dry_run: bool = False) -> dict[str, Any]:
    """Remove ``<run_dir>/ui-verify`` only.

    Artifacts, the ledger database, active in-use captures, and any symlink are
    left untouched. ``dry_run`` reports the same bytes and paths without
    deleting them.
    """
    root = Path(run_dir)
    result: dict[str, Any] = {
        "ok": True,
        "dry_run": bool(dry_run),
        "run_dir": str(root),
        "removed": [],
        "reclaimed_bytes": 0,
        "errors": [],
    }
    if root.parent.is_symlink():
        result["errors"].append(f"skip symlink: {root.parent}")
        return result
    if root.is_symlink():
        result["errors"].append(f"skip symlink: {root}")
        return result
    if not root.exists():
        return result
    if not root.is_dir():
        result["ok"] = False
        result["errors"].append(f"delete failed: {root}: not a directory")
        return result
    scratch = root / "ui-verify"
    if scratch.is_symlink():
        result["errors"].append(f"skip symlink: {scratch}")
        return result
    if not scratch.exists():
        return result
    if not scratch.is_dir():
        result["ok"] = False
        result["errors"].append(f"delete failed: {scratch}: not a directory")
        return result
    link = _find_symlink(scratch)
    if link is not None:
        result["errors"].append(f"skip symlink: {link}")
        return result
    if _has_live_pid_lock(scratch):
        result["errors"].append(f"skip active ui-verify: {scratch}")
        return result
    try:
        result["reclaimed_bytes"] = _tree_size(scratch)
        result["removed"] = [str(scratch)]
        if not dry_run:
            _delete_tree(scratch)
            if scratch.exists():
                raise OSError("directory still exists")
    except OSError as exc:
        result["ok"] = False
        result["removed"] = []
        result["reclaimed_bytes"] = 0
        result["errors"].append(f"delete failed: {scratch}: {exc}")
    return result


def cleanup_orphaned_tmp(
    *,
    tmp_dirs: list[Path] | None = None,
    max_age_hours: float = 24.0,
    dry_run: bool = True,
    active_paths: set[str] | None = None,
    delete_guard: Callable[[Path], Any] | None = None,
) -> dict[str, Any]:
    """Delete aged direct children of the temp roots that use an hflow prefix.

    Default roots are the resolved, de-duplicated pair of
    ``tempfile.gettempdir()`` and ``/tmp``, plus the macOS
    ``DARWIN_USER_TEMP_DIR`` fallback when available. Only one path component under each
    root is eligible. Active paths, live worktrees they reference, symlinks,
    and entries newer than ``max_age_hours`` stay. ``hflow-ui-probe-*`` and
    ``hflow-ui-pub-*`` follow the same age rule, including ``max_age_hours == 0``,
    and are not given extra retention. Any non-probe directory that contains a
    git worktree is skipped (``reason=git_worktree``) before symlink, mtime, or
    size walks, so a hydrated checkout is never blind-deleted. Active paths are
    still reported as ``active`` or ``active_worktree``.
    """
    age_limit = _nonnegative(max_age_hours)
    scan_dirs = _default_tmp_dirs() if tmp_dirs is None else _dedupe_dirs(list(tmp_dirs))
    protected = [Path(path) for path in (active_paths or ()) if str(path).strip()]
    protected_exact, protected_ancestors = _build_protected_index(protected)
    protected_exact_inodes, protected_ancestor_inodes = _collect_protected_inodes(protected)
    removed: list[str] = []
    skipped: list[dict[str, str]] = []
    errors: list[str] = []
    items: list[dict[str, Any]] = []
    reclaimed = 0
    now = time.time()
    seen: set[Path] = set()

    for root in scan_dirs:
        if root.is_symlink():
            errors.append(f"skip symlink: {root}")
            continue
        if not root.is_dir():
            continue
        try:
            children = sorted(root.iterdir(), key=lambda item: item.name)
        except OSError as exc:
            errors.append(f"scan failed: {root}: {exc}")
            continue
        for child in children:
            if not _matches_tmp_prefix(child.name):
                continue
            identity = _identity(child) if not child.is_symlink() else child
            if identity in seen:
                continue
            seen.add(identity)
            if child.is_symlink():
                message = f"skip symlink: {child}"
                errors.append(message)
                skipped.append({"path": str(child), "reason": "symlink"})
                continue
            if not child.is_dir() and not child.is_file():
                skipped.append({"path": str(child), "reason": "unsupported"})
                continue
            if _overlaps_indexed(
                child,
                protected_exact,
                protected_ancestors,
                exact_inodes=protected_exact_inodes,
                ancestor_inodes=protected_ancestor_inodes,
            ):
                reason = "active"
                if not _is_probe_or_pub(child.name) and child.is_dir() and _contains_git_worktree(child):
                    reason = "active_worktree"
                skipped.append({"path": str(child), "reason": reason})
                continue
            if _is_ephemeral_audit(child.name) and child.is_dir():
                try:
                    newest = _ephemeral_newest_mtime(child)
                except OSError as exc:
                    errors.append(f"stat failed: {child}: {exc}")
                    skipped.append({"path": str(child), "reason": "stat"})
                    continue
                age_secs = max(0.0, now - newest)
                if age_limit > 0 and (age_secs / 3600.0) < age_limit:
                    skipped.append({"path": str(child), "reason": "fresh"})
                    continue
                try:
                    size = _ephemeral_tree_size(child)
                except OSError as exc:
                    errors.append(f"stat failed: {child}: {exc}")
                    skipped.append({"path": str(child), "reason": "stat"})
                    continue
                item = PruneItem(
                    kind="tmp",
                    path=str(child),
                    size_bytes=size,
                    age_secs=age_secs,
                    reason="orphaned_audit_tmp",
                )
                if not dry_run:
                    try:
                        guard_cm = delete_guard(child) if callable(delete_guard) else nullcontext(None)
                        with guard_cm as refusal:
                            if refusal is not None:
                                if refusal != "active_research":
                                    errors.append(f"delete blocked ({refusal}): {child}")
                                skipped.append({"path": str(child), "reason": "active"})
                                continue
                            _delete_ephemeral_tree(child)
                            if child.exists():
                                raise OSError("path still exists")
                    except OSError as exc:
                        errors.append(f"delete failed: {child}: {exc}")
                        skipped.append({"path": str(child), "reason": "delete"})
                        continue
                removed.append(str(child))
                reclaimed += size
                items.append(item.to_dict())
                continue
            # Refuse before any content walk. Hydrated worktrees contain
            # node_modules symlinks and tens of thousands of files.
            if (
                not _is_probe_or_pub(child.name)
                and child.is_dir()
                and _contains_git_worktree(child)
            ):
                skipped.append({"path": str(child), "reason": "git_worktree"})
                continue
            try:
                link, newest, size = _scan_tree_once(child)
            except OSError as exc:
                errors.append(f"stat failed: {child}: {exc}")
                skipped.append({"path": str(child), "reason": "stat"})
                continue
            if link is not None:
                errors.append(f"skip symlink: {link}")
                skipped.append({"path": str(child), "reason": "symlink"})
                continue
            age_secs = max(0.0, now - newest)
            # max_age_hours == 0 cleans every eligible entry, including probe/pub.
            if age_limit > 0 and (age_secs / 3600.0) < age_limit:
                skipped.append({"path": str(child), "reason": "fresh"})
                continue
            item = PruneItem(
                kind="tmp",
                path=str(child),
                size_bytes=size,
                age_secs=age_secs,
                reason="orphaned_tmp",
            )
            if not dry_run:
                try:
                    guard_cm = delete_guard(child) if callable(delete_guard) else nullcontext(None)
                    with guard_cm as refusal:
                        if refusal is not None:
                            if refusal != "active_research":
                                errors.append(f"delete blocked ({refusal}): {child}")
                            skipped.append({"path": str(child), "reason": "active"})
                            continue
                        if child.is_file():
                            child.unlink()
                        else:
                            _delete_tree(child)
                        if child.exists():
                            raise OSError("path still exists")
                except OSError as exc:
                    errors.append(f"delete failed: {child}: {exc}")
                    skipped.append({"path": str(child), "reason": "delete"})
                    continue
            removed.append(str(child))
            reclaimed += size
            items.append(item.to_dict())

    return {
        "ok": not _failure(errors),
        "dry_run": bool(dry_run),
        "max_age_hours": float(max_age_hours),
        "tmp_dirs": [str(path) for path in scan_dirs],
        "active_paths": sorted(str(path) for path in (active_paths or ())),
        "removed": removed,
        "skipped": skipped,
        "reclaimed_bytes": reclaimed,
        "errors": errors,
        "items": items,
    }


def _default_db_path() -> Path:
    """Ledger location, including ``HFLOW_LEDGER_DB`` when it overrides the home default."""
    raw = os.environ.get(ENV_HFLOW_LEDGER_DB)
    if raw:
        return Path(raw).expanduser().resolve()
    return hflow_home() / "ledger.db"


def _path_key(path: Path) -> str:
    try:
        return str(path.expanduser().resolve())
    except OSError:
        return str(path.expanduser())


def _resolve_layout(policy: PrunePolicy) -> tuple[list[Path], list[Path]]:
    """Return ``(runs_dirs, ledger_dbs)``.

    An explicit ``runs_dir`` keeps the sibling ``ledger.db`` used by tests.
    The default layout reads both the home ledger and ``HFLOW_LEDGER_DB`` when
    they differ, and scans ``<each db parent>/runs``. Active runs in either
    ledger stay protected, and each ledger file is itself protected from temp GC.
    """
    if policy.runs_dir is not None:
        runs_dir = Path(policy.runs_dir)
        return [runs_dir], [runs_dir.parent / "ledger.db"]
    db_paths: list[Path] = []
    seen_db: set[str] = set()
    for candidate in (hflow_home() / "ledger.db", _default_db_path()):
        key = _path_key(candidate)
        if key in seen_db:
            continue
        seen_db.add(key)
        db_paths.append(candidate)
    runs_dirs: list[Path] = []
    seen: set[str] = set()
    for db_path in db_paths:
        candidate = db_path.parent / "runs"
        key = _path_key(candidate)
        if key in seen:
            continue
        seen.add(key)
        runs_dirs.append(candidate)
    return runs_dirs, db_paths


class _SymlinkLedgerError(OSError):
    """Raised when a ledger database or WAL/SHM sidecar is a symlink."""

    def __init__(self, path: Path) -> None:
        super().__init__(f"skip symlink: {path}")
        self.symlink_path = path


def _read_head_tail(path: Path, head_len: int, tail_len: int = 0) -> tuple[bytes, bytes]:
    with open(path, "rb") as fh:
        head = fh.read(head_len)
        tail = b""
        if tail_len > 0:
            fh.seek(0, os.SEEK_END)
            end = fh.tell()
            if end > 0:
                fh.seek(max(0, end - tail_len))
                tail = fh.read(tail_len)
    return head, tail


def _db_sidecar_sig(
    db_path: Path,
) -> tuple[tuple[int, int, int, int, int, bytes, bytes] | None, ...]:
    """Capture a read-only quiescent fingerprint across ``db``, ``-wal``, and ``-shm``."""
    specs = (("", 100, 0), ("-wal", 32, 32), ("-shm", 136, 0))
    entries: list[tuple[int, int, int, int, int, bytes, bytes] | None] = []
    for suffix, head_len, tail_len in specs:
        p = Path(str(db_path) + suffix)
        try:
            st = os.lstat(p)
        except FileNotFoundError:
            entries.append(None)
            continue
        if stat.S_ISLNK(st.st_mode):
            raise _SymlinkLedgerError(p)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"ledger open failed: {p}: not a file")
        head, tail = _read_head_tail(p, head_len, tail_len)
        entries.append((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, head, tail))
    return tuple(entries)


class _LedgerView:
    """In-memory run index loaded from a read-only SQLite snapshot.

    ``sources`` are the database paths to read again before removal. An empty
    tuple means the view is already live (an injected ledger) or has no file.
    """

    def __init__(
        self,
        runs: list[dict[str, Any]],
        attempts: dict[str, list[dict[str, Any]]],
        sources: tuple[str, ...] = (),
        manifests: dict[str, _ManifestIndex] | None = None,
        promoted_targets: dict[str, _ShaDestinations] | None = None,
        source_sigs: dict[str, Any] | None = None,
        corrupt_promotions: int = 0,
    ) -> None:
        self._runs = runs
        self._attempts = attempts
        self._manifests = manifests or {}
        self._promoted_targets = promoted_targets or {}
        self.sources = sources
        self._source_sigs: dict[str, Any] = dict(source_sigs or {})
        self._corrupt_promotions: int = max(0, int(corrupt_promotions))

    def list_runs(self, limit: int | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        if limit is None:
            return list(self._runs)
        return list(self._runs[: max(0, int(limit))])

    def list_attempts(self, run_id: str, **_kwargs: Any) -> list[dict[str, Any]]:
        return list(self._attempts.get(run_id, []))

    def reload_from_disk(self, *, if_changed: bool = False) -> tuple[list[str], bool]:
        """Replace this snapshot with a new read of ``sources``. Does not write."""
        if not self.sources:
            return [], False
        if if_changed and self._source_sigs:
            unchanged = True
            for raw in self.sources:
                try:
                    cur_sig = _db_sidecar_sig(Path(raw))
                except _SymlinkLedgerError as exc:
                    return [str(exc)], True
                except OSError as exc:
                    return [f"ledger open failed: {raw}: {exc}"], True
                if cur_sig != self._source_sigs.get(raw):
                    unchanged = False
                    break
            if unchanged:
                return [], False
        loaded: list[_LedgerView] = []
        errors: list[str] = []
        new_sigs: dict[str, Any] = {}
        for raw in self.sources:
            view, open_errors, blocked = _read_only_ledger(Path(raw))
            errors.extend(open_errors)
            if blocked:
                return errors, True
            if isinstance(view, _LedgerView):
                loaded.append(view)
                new_sigs.update(view._source_sigs)
            else:
                new_sigs[raw] = (None, None, None)
        if not loaded:
            self._runs = []
            self._attempts = {}
            self._manifests = {}
            self._promoted_targets = {}
            self._source_sigs = new_sigs
            self._corrupt_promotions = 0
            return errors, False
        merged = loaded[0] if len(loaded) == 1 else _combine_ledger_views(loaded)
        self._runs = merged._runs
        self._attempts = merged._attempts
        self._manifests = merged._manifests
        self._promoted_targets = merged._promoted_targets
        self._source_sigs = new_sigs
        self._corrupt_promotions = merged._corrupt_promotions
        return errors, False


def _read_only_ledger(db_path: Path) -> tuple[Any, list[str], bool]:
    """Load runs, attempts and research evidence without touching the source database.

    Verifies that ``ledger.db``, ``-wal``, and ``-shm`` remain quiescent across the copy
    so a concurrent WAL checkpoint can never produce a torn or stale snapshot. A missing
    database is not an error; a present database that cannot be stably read blocks deletion.
    """
    try:
        initial_sig = _db_sidecar_sig(db_path)
    except _SymlinkLedgerError as exc:
        return None, [str(exc)], True
    except OSError as exc:
        return None, [f"ledger open failed: {db_path}: {exc}"], True
    if initial_sig[0] is None:
        return None, [], False
    # Copy db plus any WAL sidecars into a private temp dir with pre/post quiescent
    # verification so opening cannot touch the original AND checkpoints cannot tear the copy.
    scratch = Path(tempfile.mkdtemp(prefix="hflow-prune-ledger-"))
    connection: sqlite3.Connection | None = None
    stable_sig: Any = None
    try:
        target = scratch / "ledger.db"
        specs = (("", 100, 0), ("-wal", 32, 32), ("-shm", 136, 0))
        for attempt in range(8):
            try:
                sig_before = _db_sidecar_sig(db_path)
            except _SymlinkLedgerError as exc:
                return None, [str(exc)], True
            if sig_before[0] is None:
                return None, [], False
            for suffix, _hl, _tl in specs:
                dst = scratch / f"ledger.db{suffix}"
                if dst.exists():
                    dst.unlink()
            for idx, (suffix, _hl, _tl) in enumerate(specs):
                if sig_before[idx] is None:
                    continue
                src = Path(str(db_path) + suffix)
                if src.is_symlink():
                    return None, [f"skip symlink: {src}"], True
                try:
                    shutil.copyfile(src, scratch / f"ledger.db{suffix}")
                except FileNotFoundError:
                    # Disappeared mid-copy (e.g. checkpoint removed -wal/-shm) -> retry
                    break
            try:
                sig_after = _db_sidecar_sig(db_path)
            except _SymlinkLedgerError as exc:
                return None, [str(exc)], True
            if sig_after[0] is None:
                return None, [], False
            if sig_before == sig_after:
                copy_matches = True
                for idx, (suffix, head_len, tail_len) in enumerate(specs):
                    expected = sig_after[idx]
                    dst = scratch / f"ledger.db{suffix}"
                    if expected is None:
                        if dst.exists():
                            copy_matches = False
                            break
                    else:
                        try:
                            dst_st = os.lstat(dst)
                            d_head, d_tail = _read_head_tail(dst, head_len, tail_len)
                        except OSError:
                            copy_matches = False
                            break
                        if dst_st.st_size != expected[2] or d_head != expected[5] or d_tail != expected[6]:
                            copy_matches = False
                            break
                if copy_matches:
                    stable_sig = sig_after
                    break
            time.sleep(0.005 * (attempt + 1))
        if stable_sig is None:
            return None, [f"ledger snapshot unstable during concurrent checkpoint: {db_path}"], True
        uri = f"{target.resolve().as_uri()}?mode=ro"
        connection = sqlite3.connect(uri, uri=True, timeout=5)
        connection.row_factory = sqlite3.Row
        run_cols = {
            str(row["name"])
            for row in connection.execute("PRAGMA table_info(runs)").fetchall()
        }
        run_wanted = ["run_id", "status", "summary"]
        for extra_col in ("repo_path", "base_sha", "target_ref", "updated_at", "spec", "spec_json"):
            if extra_col in run_cols:
                run_wanted.append(extra_col)
        run_rows = connection.execute(
            f"SELECT {', '.join(run_wanted)} FROM runs"
        ).fetchall()
        att_cols = {
            str(r["name"])
            for r in connection.execute("PRAGMA table_info(attempts)").fetchall()
        }
        wanted_cols = ["run_id", "work_dir"]
        for extra_col in ("terminal_id", "host", "status", "branch"):
            if extra_col in att_cols:
                wanted_cols.append(extra_col)
        attempt_rows = connection.execute(f"SELECT {', '.join(wanted_cols)} FROM attempts").fetchall()
        runs = []
        for row in run_rows:
            record = {
                "run_id": str(row["run_id"] or ""),
                "status": str(row["status"] or ""),
                "summary": str(row["summary"] or ""),
            }
            for extra_col in ("repo_path", "base_sha", "target_ref", "updated_at"):
                if extra_col in run_cols:
                    record[extra_col] = str(row[extra_col] or "")
            for key in ("spec", "spec_json"):
                if key in run_cols and row[key]:
                    record["spec"] = _summary_dict(row[key])
                    break
            runs.append(record)
        attempts: dict[str, list[dict[str, Any]]] = {}
        for row in attempt_rows:
            run_id = str(row["run_id"] or "")
            rec: dict[str, Any] = {"work_dir": str(row["work_dir"] or "")}
            for extra_col in ("terminal_id", "host", "status", "branch"):
                if extra_col in att_cols:
                    rec[extra_col] = str(row[extra_col] or "")
            attempts.setdefault(run_id, []).append(rec)
        manifests: dict[str, _ManifestIndex] = {}
        promoted_targets: dict[str, _ShaDestinations] = {}
        run_repo_by_id = {
            str(r.get("run_id") or ""): str(r.get("repo_path") or "")
            for r in runs if r.get("run_id")
        }
        table_names = {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "manifests" in table_names:
            for run_id, manifest_id, raw in connection.execute("SELECT run_id, manifest_id, data FROM manifests"):
                run_id, manifest_id = str(run_id or ""), str(manifest_id or "")
                try:
                    data = json.loads(raw)
                except (TypeError, ValueError, RecursionError):
                    data = None
                manifests.setdefault(run_id, {})[manifest_id] = _manifest_entries(data, run_id, manifest_id)
        corrupt_promotions = 0
        if "events" in table_names:
            for run_id, raw in connection.execute(
                "SELECT run_id, envelope FROM events WHERE type='research.promoted'"
            ):
                run_id = str(run_id or "")
                targets, valid = _decode_promotion_event_row(
                    run_id, raw, fallback_repo=run_repo_by_id.get(run_id, ""),
                )
                if not valid:
                    corrupt_promotions += 1
                    continue
                if targets:
                    _record_promoted_targets(promoted_targets.setdefault(run_id, {}), targets)
    except (OSError, sqlite3.Error) as exc:
        return None, [f"ledger open failed: {db_path}: {exc}"], True
    finally:
        if connection is not None:
            connection.close()
        shutil.rmtree(scratch, ignore_errors=True)
    return _LedgerView(
        runs,
        attempts,
        manifests=manifests,
        promoted_targets=promoted_targets,
        source_sigs={_path_key(db_path): stable_sig},
        corrupt_promotions=corrupt_promotions,
    ), [], False


def _open_ledger(db_path: Path, ledger: Any) -> tuple[Any, list[str], bool]:
    """Return ``(ledger, errors, blocked)`` without constructing a writable Ledger."""
    if ledger is not None:
        return ledger, [], False
    return _read_only_ledger(db_path)


def _combine_ledger_views(views: list[_LedgerView]) -> _LedgerView:
    """Merge ledgers. Active status wins and all summary work_dirs are preserved."""
    runs: list[dict[str, Any]] = []
    index_by_id: dict[str, int] = {}
    attempts: dict[str, list[dict[str, Any]]] = {}
    manifests: dict[str, _ManifestIndex] = {}
    promoted_targets: dict[str, _ShaDestinations] = {}
    extra_work_dirs: dict[str, list[str]] = {}
    for view in views:
        for run_id, index in view._manifests.items():
            combined = manifests.setdefault(run_id, {})
            for manifest_id, entries in index.items():
                combined[manifest_id] = entries if combined.get(manifest_id, entries) == entries else None
        for run_id, sha_map in view._promoted_targets.items():
            dest_bucket = promoted_targets.setdefault(run_id, {})
            for sha, pairs in sha_map.items():
                dest_list = dest_bucket.setdefault(sha, [])
                for pair in pairs:
                    if pair not in dest_list:
                        dest_list.append(pair)
        for run in view.list_runs():
            run_id = str(run.get("run_id") or "").strip()
            if not run_id:
                continue
            status = str(run.get("status") or "").strip().lower()
            for wd in _summary_work_dirs(run.get("summary")):
                bucket_wd = extra_work_dirs.setdefault(run_id, [])
                wd_str = str(wd)
                if wd_str not in bucket_wd:
                    bucket_wd.append(wd_str)
            current = index_by_id.get(run_id)
            if current is None:
                index_by_id[run_id] = len(runs)
                runs.append(dict(run))
            else:
                old = str(runs[current].get("status") or "").strip().lower()
                if old not in ACTIVE_RUN_STATUSES and status in ACTIVE_RUN_STATUSES:
                    runs[current] = dict(run)
            for attempt in view.list_attempts(run_id):
                if not isinstance(attempt, dict):
                    continue
                bucket = attempts.setdefault(run_id, [])
                if attempt not in bucket:
                    bucket.append(dict(attempt))
    for run in runs:
        run_id = str(run.get("run_id") or "").strip()
        if run_id in extra_work_dirs:
            run["_merged_work_dirs"] = list(extra_work_dirs[run_id])
    return _LedgerView(
        runs,
        attempts,
        manifests=manifests,
        promoted_targets=promoted_targets,
        corrupt_promotions=sum(getattr(view, "_corrupt_promotions", 0) for view in views),
    )


def _open_ledgers(db_paths: list[Path], ledger: Any) -> tuple[Any, list[str], bool]:
    """Open every ledger. A missing file is fine; one unreadable file blocks prune.

    Always records every configured ``db_paths`` entry in ``sources`` so later
    ``reload_from_disk()`` calls discover configured ledgers created after startup.
    """
    if ledger is not None:
        return ledger, [], False
    loaded: list[tuple[Path, _LedgerView]] = []
    errors: list[str] = []
    for db_path in db_paths:
        view, open_errors, blocked = _read_only_ledger(db_path)
        errors.extend(open_errors)
        if blocked:
            return None, errors, True
        if isinstance(view, _LedgerView):
            loaded.append((db_path, view))
    sources = tuple(_path_key(path) for path in db_paths)
    source_sigs: dict[str, Any] = {src: (None, None, None) for src in sources}
    for _path, view in loaded:
        source_sigs.update(view._source_sigs)
    if not loaded:
        if not sources:
            return None, errors, False
        return _LedgerView([], {}, sources=sources, source_sigs=source_sigs), errors, False
    if len(loaded) == 1:
        chosen = loaded[0][1]
    else:
        chosen = _combine_ledger_views([view for _path, view in loaded])
    chosen.sources = sources
    chosen._source_sigs = source_sigs
    return chosen, errors, False


def _ledger_files(db_path: Path) -> list[Path]:
    return [db_path, Path(str(db_path) + "-wal"), Path(str(db_path) + "-shm")]


def _summary_dict(summary: Any) -> dict[str, Any]:
    if isinstance(summary, dict):
        return summary
    if isinstance(summary, str) and summary.strip():
        try:
            parsed = json.loads(summary)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _summary_work_dirs(summary: Any) -> list[Path]:
    """Workspaces recorded on the run, including a DAG integration checkout."""
    work = _summary_dict(summary).get("work_dir")
    if not isinstance(work, str) or not work.strip():
        return []
    return [Path(work.strip()).expanduser()]


def _stale_awaiting_closeout_run(
    updated_at: str,
    *,
    max_age_days: float,
    now: float | None = None,
) -> bool:
    """Return True when an ``awaiting_closeout`` run's ``updated_at`` exceeds ``max_age_days``.

    Missing or unparseable timestamps fail closed and remain protected.
    Negative, NaN, or infinite values disable expiration.
    """
    try:
        limit = float(max_age_days)
    except (TypeError, ValueError):
        return False
    if limit != limit or limit == float("inf") or limit < 0:
        return False
    parsed = _parse_iso_utc(updated_at)
    if parsed is None:
        return False
    current = time.time() if now is None else now
    age_secs = max(0.0, current - parsed.timestamp())
    return (age_secs / 86400.0) > limit


def _active_runs(
    ledger: Any,
    *,
    runs_dirs: list[Path] | None = None,
    awaiting_closeout_max_age_days: float = 14.0,
    now: float | None = None,
) -> tuple[list[str], list[Path], list[str], bool]:
    if ledger is None or not hasattr(ledger, "list_runs"):
        return [], [], [], False
    try:
        try:
            runs = ledger.list_runs(limit=1_000_000)
        except TypeError:
            runs = ledger.list_runs()
    except Exception as exc:
        return [], [], [f"ledger list_runs failed: {exc}"], True
    active_ids: list[str] = []
    worktrees: list[Path] = []
    errors: list[str] = []
    current = time.time() if now is None else now
    for run in runs or []:
        if not isinstance(run, dict):
            continue
        status = str(run.get("status") or "").strip().lower()
        run_id = str(run.get("run_id") or "").strip()
        if status not in ACTIVE_RUN_STATUSES or not run_id:
            continue
        if status in ("running", "paused") and runs_dirs and _dead_coordinator_run(
            runs_dirs,
            run_id,
            updated_at=str(run.get("updated_at") or ""),
        ):
            continue
        if status == "awaiting_closeout" and _stale_awaiting_closeout_run(
            str(run.get("updated_at") or ""),
            max_age_days=awaiting_closeout_max_age_days,
            now=current,
        ):
            continue
        active_ids.append(run_id)
        worktrees.extend(_summary_work_dirs(run.get("summary")))
        for extra_wd in run.get("_merged_work_dirs") or []:
            if isinstance(extra_wd, str) and extra_wd.strip():
                worktrees.append(Path(extra_wd.strip()).expanduser())
        if not hasattr(ledger, "list_attempts"):
            continue
        try:
            attempts = ledger.list_attempts(run_id)
        except Exception as exc:
            errors.append(f"ledger list_attempts failed: {run_id}: {exc}")
            continue
        for attempt in attempts or []:
            if not isinstance(attempt, dict):
                continue
            work = str(attempt.get("work_dir") or "").strip()
            if work:
                worktrees.append(Path(work).expanduser())
    return sorted(set(active_ids)), worktrees, errors, False


def _safe_child_dir(root: Path, name: str) -> Path | None:
    if not name or name in {".", ".."} or any(char in name for char in ("/", "\\", "\x00")):
        return None
    child = root / name
    if child.is_symlink():
        return None
    try:
        child.resolve().relative_to(root.resolve())
    except (OSError, ValueError):
        return None
    return child


def _iter_child_dirs(root: Path, errors: list[str]) -> list[Path]:
    if root.is_symlink():
        errors.append(f"skip symlink: {root}")
        return []
    if not root.exists():
        return []
    if not root.is_dir():
        errors.append(f"scan failed: {root}: not a directory")
        return []
    found: list[Path] = []
    try:
        children = sorted(root.iterdir(), key=lambda item: item.name)
    except OSError as exc:
        errors.append(f"scan failed: {root}: {exc}")
        return []
    for child in children:
        if child.is_symlink():
            errors.append(f"skip symlink: {child}")
            continue
        if not child.is_dir():
            continue
        safe = _safe_child_dir(root, child.name)
        if safe is None:
            errors.append(f"skip symlink: {child}")
            continue
        found.append(safe)
    return found


def _research_run_state(ledger: Any, run_id: str) -> tuple[_ShaDestinations, _ManifestIndex | None, int]:
    if isinstance(ledger, _LedgerView):
        verified = _verified_promoted_targets(ledger._promoted_targets.get(run_id, {}))
        manifests = ledger._manifests.get(run_id, {})
    else:
        targets_by_sha: _ShaDestinations = {}
        manifests = {}
        run_repo = ""
        try:
            run_rec = ledger.get_run(run_id) if hasattr(ledger, "get_run") else None
            if isinstance(run_rec, dict):
                run_repo = str(run_rec.get("repo_path") or "")
        except Exception:
            run_repo = ""
        try:
            for event in ledger.list_events(run_id, event_types=["research.promoted"], limit=-1):
                if event.type == "research.promoted" and event.run_id == run_id:
                    ev_targets = _parse_promotion_payload(event.payload, fallback_repo=run_repo)
                    if ev_targets:
                        _record_promoted_targets(targets_by_sha, ev_targets)
        except Exception:
            targets_by_sha.clear()
        verified = _verified_promoted_targets(targets_by_sha)
        try:
            for manifest in ledger.list_manifests(run_id):
                mid = manifest.manifest_id
                manifests[mid] = _manifest_entries(manifest.to_dict(), run_id, mid)
        except Exception:
            # Unavailable ownership is not an empty manifest table.
            return verified, None, 0
    unpromoted = sum(
        1 for entries in manifests.values() if entries is not None
        for kind, sha in entries.values() if kind in _research_kinds() and sha not in verified
    )
    return verified, manifests, unpromoted


def _scan_media(
    run_dir: Path,
    run_id: str,
    *,
    keep_verdicts: bool,
    errors: list[str],
    promoted_sha256s: set[str] | None = None,
    promoted_targets: _ShaDestinations | None = None,
    manifests: _ManifestIndex | None = None,
    include_research_artifacts: bool = False,
) -> list[_Media]:
    artifacts = run_dir / "artifacts"
    if artifacts.is_symlink():
        errors.append(f"skip symlink: {artifacts}")
        return []
    if not artifacts.is_dir():
        return []
    found: list[_Media] = []
    try:
        artifact_dirs = sorted(artifacts.iterdir(), key=lambda item: item.name)
    except OSError as exc:
        errors.append(f"scan failed: {artifacts}: {exc}")
        return []
    for artifact in artifact_dirs:
        if artifact.is_symlink():
            errors.append(f"skip symlink: {artifact}")
            continue
        if not artifact.is_dir():
            continue
        # Published bundles store media directly in the artifact directory.
        # The prune contract also names artifacts/<id>/files/ and UI keyframes may live in frames/.
        research_entries = {}
        if not include_research_artifacts:
            # Without a ledger snapshot, only a valid sidecar can classify
            # research; malformed sidecars are fail-closed for generated IDs.
            research_entries = _research_manifest_entries(artifact, run_id, manifests or {})
            if research_entries is None:
                continue
        found.extend(_media_in(
            artifact, run_id, artifact, keep_verdicts=keep_verdicts, errors=errors,
            research_entries=research_entries,
        ))
        for sub_name in ("files", "frames"):
            sub_dir = artifact / sub_name
            if sub_dir.is_symlink():
                errors.append(f"skip symlink: {sub_dir}")
                continue
            if sub_dir.is_dir():
                found.extend(_media_in(
                    sub_dir, run_id, artifact, keep_verdicts=keep_verdicts, errors=errors,
                    research_entries=research_entries,
                ))
    if not include_research_artifacts:
        promoted = promoted_sha256s or set()
        targets_map = promoted_targets or {}

        def _has_distinct_promoted_copy(item: _Media) -> bool:
            if item.research_kind not in _research_kinds():
                return True
            if item.research_sha256 not in promoted or not _matches_research_digest(item.path, item.research_sha256):
                return False
            if not targets_map:
                return True
            try:
                src_st = os.lstat(item.path)
            except OSError:
                return False
            src_dev_ino = (src_st.st_dev, src_st.st_ino)
            return any(
                _matches_promoted_destination(r, d, item.research_sha256, source_dev_ino=src_dev_ino)
                for r, d in targets_map.get(item.research_sha256, ())
            )

        found = [item for item in found if _has_distinct_promoted_copy(item)]
    return found


def _media_in(
    directory: Path,
    run_id: str,
    artifact_dir: Path,
    *,
    keep_verdicts: bool,
    errors: list[str],
    research_entries: dict[str, tuple[str, str]] | None = None,
) -> list[_Media]:
    found: list[_Media] = []
    try:
        children = sorted(directory.iterdir(), key=lambda item: item.name)
    except OSError as exc:
        errors.append(f"scan failed: {directory}: {exc}")
        return found
    for child in children:
        if child.is_symlink():
            if child.suffix.lower() in MEDIA_SUFFIXES:
                errors.append(f"skip symlink: {child}")
            continue
        if not child.is_file():
            continue
        if _is_blocked_payload(child, keep_verdicts=keep_verdicts):
            continue
        if child.suffix.lower() not in MEDIA_SUFFIXES:
            continue
        try:
            stat = child.lstat()
        except OSError as exc:
            errors.append(f"stat failed: {child}: {exc}")
            continue
        if research_entries and child.name not in research_entries:
            # A file omitted from a published bundle's manifest has unknown ownership.
            continue
        kind, sha256 = research_entries[child.name] if research_entries else ("", "")
        found.append(_Media(child, stat.st_size, stat.st_mtime, run_id, artifact_dir, kind, sha256))
    return found


def _select_media(found: list[_Media], policy: PrunePolicy, now: float) -> list[PruneItem]:
    max_age_days = _nonnegative(policy.max_age_days)
    budget = _nonnegative(policy.max_total_mb) * 1024 * 1024
    expired: list[_Media] = []
    fresh: list[_Media] = []
    for item in found:
        age_secs = max(0.0, now - item.mtime)
        if (age_secs / 86400.0) > max_age_days:
            expired.append(item)
        else:
            fresh.append(item)
    expired.sort(key=lambda item: (item.mtime, str(item.path)))
    fresh.sort(key=lambda item: (item.mtime, str(item.path)))
    chosen = [_media_item(item, now, "age_expired") for item in expired]
    total = sum(item.size for item in fresh)
    for item in fresh:
        if total <= budget:
            break
        chosen.append(_media_item(item, now, "size_budget"))
        total -= item.size
    return chosen


def _media_item(item: _Media, now: float, reason: str) -> PruneItem:
    return PruneItem(
        kind="media",
        path=str(item.path),
        size_bytes=item.size,
        age_secs=max(0.0, now - item.mtime),
        reason=reason,
        run_id=item.run_id,
    )


def _is_rule_evidence_scratch(name: str) -> bool:
    return name in RULE_EVIDENCE_SCRATCH_NAMES or name.startswith(RULE_EVIDENCE_SCRATCH_PREFIXES)


def _scan_rule_evidence(
    evidence_roots: list[Path],
    *,
    active_set: set[str],
    policy: PrunePolicy,
    now: float,
    errors: list[str],
) -> list[PruneItem]:
    """Plan cleanup for ``rule-evidence/<pack>/<entry>`` and ephemeral rule scratch subdirs.

    Protects entries whose directory name matches an active run id, never follows symlinks,
    reclaims stale ``settings-pinned`` / ``baseline-*`` scratch subdirs even on retained entries,
    and enforces ``rule_evidence_max_age_days`` + ``rule_evidence_max_total_mb`` (oldest-first).
    """
    max_age_secs = _nonnegative(policy.rule_evidence_max_age_days) * 86400.0
    budget_bytes = int(_nonnegative(policy.rule_evidence_max_total_mb) * 1024 * 1024)
    tmp_hours = _nonnegative(policy.tmp_max_age_hours)
    scratch_grace_secs = 0.0 if tmp_hours == 0.0 else min(tmp_hours, 1.0) * 3600.0

    # Collect inactive candidate entries: (path, entry_name, mtime, total_size, scratch_items)
    retained_candidates: list[tuple[Path, str, float, int, list[PruneItem]]] = []
    expired_items: list[PruneItem] = []

    for root in evidence_roots:
        if root.is_symlink():
            errors.append(f"skip symlink: {root}")
            continue
        if not root.is_dir():
            continue
        try:
            packs = sorted(root.iterdir(), key=lambda p: p.name)
        except OSError as exc:
            errors.append(f"scan failed: {root}: {exc}")
            continue
        for pack_dir in packs:
            if pack_dir.is_symlink():
                errors.append(f"skip symlink: {pack_dir}")
                continue
            if not pack_dir.is_dir():
                continue
            try:
                entries = sorted(pack_dir.iterdir(), key=lambda p: p.name)
            except OSError as exc:
                errors.append(f"scan failed: {pack_dir}: {exc}")
                continue
            for entry in entries:
                if entry.is_symlink():
                    errors.append(f"skip symlink: {entry}")
                    continue
                if entry.name in active_set:
                    continue
                if not entry.is_dir() and not entry.is_file():
                    continue
                try:
                    newest = _ephemeral_newest_mtime(entry, max_depth=2)
                    entry_size = _ephemeral_tree_size(entry)
                except OSError as exc:
                    errors.append(f"stat failed: {entry}: {exc}")
                    continue
                age_secs = max(0.0, now - newest)
                if age_secs > max_age_secs or max_age_secs == 0.0:
                    expired_items.append(PruneItem(
                        kind="rule_evidence",
                        path=str(entry),
                        size_bytes=entry_size,
                        age_secs=age_secs,
                        reason="rule_evidence_expired",
                        run_id=entry.name if entry.name.startswith("run-") else "",
                    ))
                    continue

                scratch_items: list[PruneItem] = []
                scratch_bytes = 0
                if entry.is_dir():
                    try:
                        children = sorted(entry.iterdir(), key=lambda p: p.name)
                    except OSError as exc:
                        errors.append(f"scan failed: {entry}: {exc}")
                        children = []
                    for child in children:
                        if not _is_rule_evidence_scratch(child.name):
                            continue
                        if child.is_symlink():
                            errors.append(f"skip symlink: {child}")
                            continue
                        try:
                            s_mtime = _ephemeral_newest_mtime(child, max_depth=2)
                            s_age = max(0.0, now - s_mtime)
                            if scratch_grace_secs > 0.0 and s_age < scratch_grace_secs:
                                continue
                            s_size = _ephemeral_tree_size(child)
                        except OSError as exc:
                            errors.append(f"stat failed: {child}: {exc}")
                            continue
                        scratch_bytes += s_size
                        scratch_items.append(PruneItem(
                            kind="rule_evidence_scratch",
                            path=str(child),
                            size_bytes=s_size,
                            age_secs=s_age,
                            reason="rule_evidence_scratch",
                            run_id=entry.name if entry.name.startswith("run-") else "",
                        ))

                retained_candidates.append((
                    entry,
                    entry.name,
                    newest,
                    max(0, entry_size - scratch_bytes),
                    scratch_items,
                ))

    # Enforce budget oldest-first (matching _select_media): newest retained entries stay within budget.
    retained_candidates.sort(key=lambda row: (row[2], str(row[0])))
    total_retained = sum(row[3] for row in retained_candidates)
    chosen: list[PruneItem] = list(expired_items)
    for entry, entry_name, newest, net_size, scratch_items in retained_candidates:
        if total_retained > budget_bytes:
            full_size = net_size + sum(item.size_bytes for item in scratch_items)
            chosen.append(PruneItem(
                kind="rule_evidence",
                path=str(entry),
                size_bytes=full_size,
                age_secs=max(0.0, now - newest),
                reason="rule_evidence_over_budget",
                run_id=entry_name if entry_name.startswith("run-") else "",
            ))
            total_retained -= net_size
        else:
            chosen.extend(scratch_items)
    return chosen


def _evolve_root(home: Path, kind: str, errors: list[str]) -> Path | None:
    """Check ancestors before looking through them, including the queue used for undo."""
    from . import evolve_loop

    if kind == "retro_bundle":
        root = home / "retros"
        paths = (home, root)
    else:
        evolve = evolve_loop.evolve_dir(home)
        root = evolve / evolve_loop.EVOLVE_BACKUPS_DIRNAME
        paths = (home, evolve, root, evolve / evolve_loop.EVOLVE_QUEUE_FILENAME)
    for path in paths:
        if path.is_symlink():
            errors.append(f"skip symlink: {path}")
            return None
    return root


def _evolve_tree_stats(path: Path, errors: list[str]) -> tuple[float, int] | None:
    """Measure only fully inspected trees. Never descend into a checkout or a link."""
    try:
        info = path.lstat()
        if stat.S_ISLNK(info.st_mode):
            errors.append(f"skip symlink: {path}")
            return None
        if not stat.S_ISDIR(info.st_mode):
            return None
        newest = info.st_mtime
        size = 0
        pending = [path]
        while pending:
            with os.scandir(pending.pop()) as entries:
                for entry in entries:
                    info = entry.stat(follow_symlinks=False)
                    if stat.S_ISLNK(info.st_mode):
                        errors.append(f"skip symlink: {entry.path}")
                        return None
                    if entry.name == ".git":
                        return None
                    newest = max(newest, info.st_mtime)
                    if stat.S_ISDIR(info.st_mode):
                        if entry.name.startswith(("worktree", "review-snapshot-")):
                            return None
                        pending.append(Path(entry.path))
                    else:
                        size += info.st_size
        return newest, size
    except OSError as exc:
        errors.append(f"scan failed: {path}: {exc}")
        return None


def _active_backup_ids(home: Path, errors: list[str]) -> set[str] | None:
    from . import evolve_loop

    try:
        return evolve_loop.active_backup_op_ids(home)
    except Exception as exc:
        # An unreadable history is not evidence that every backup is disposable.
        errors.append(f"active backup lookup failed: {home}: {exc}")
        return None


def _evolve_queue_path(home: Path) -> Path | None:
    """The evolve queue file, or ``None`` when absent or unsafe (symlinked queue/evolve dir)."""
    from . import evolve_loop

    # Allow a symlinked $HFLOW_HOME root (e.g. ~/.hflow -> /data/hflow), while still refusing
    # symlinks for the evolve subdirectory or queue.json itself to prevent symlink escapes.
    resolved_home = home.resolve()
    evolve = evolve_loop.evolve_dir(resolved_home)
    path = evolve / evolve_loop.EVOLVE_QUEUE_FILENAME
    for candidate in (evolve, path):
        if candidate.is_symlink():
            return None
    try:
        resolved_path = path.resolve()
        if not resolved_path.is_relative_to(resolved_home):
            return None
    except OSError:
        return None
    return path if path.is_file() else None


def _evolve_epoch(value: Any) -> float:
    if value is None or isinstance(value, bool) or value == "":
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return 0.0
    try:
        return float(text)
    except ValueError:
        pass
    stamped = _parse_iso_utc(text)
    return stamped.timestamp() if stamped is not None else 0.0


def _evolve_proposal_timestamp(entry: dict[str, Any]) -> float:
    for key in ("applied_at", "dismissed_at", "updated_at", "last_seen_at", "created_at"):
        stamp = _evolve_epoch(entry.get(key))
        if stamp > 0:
            return stamp
    return 0.0


def _evolve_live_backup_ids(home: Path) -> set[str]:
    """Backup trees still on disk. A proposal owning one keeps its deletion protection."""
    from . import evolve_loop

    root = evolve_loop.evolve_dir(home) / evolve_loop.EVOLVE_BACKUPS_DIRNAME
    try:
        return {child.name for child in root.iterdir() if child.is_dir() and not child.is_symlink()}
    except OSError:
        return set()


def _read_evolve_queue(path: Path, errors: list[str]) -> dict[str, Any] | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError) as exc:
        errors.append(f"evolve queue unreadable: {path}: {exc}")
        return None
    return raw if isinstance(raw, dict) else None


def _evolve_queue_text(data: dict[str, Any]) -> str:
    """Byte-identical to ``evolve_loop._atomic_json`` so a compacted queue stays canonical."""
    return json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def _compact_evolve_queue(
    data: dict[str, Any], *, keep_last: int, max_age_days: float, now: float,
    live_backups: set[str],
) -> tuple[dict[str, Any], list[str]]:
    """Drop expired or excess terminal proposals. Pending/snoozed/applying entries always stay."""
    proposals = data.get("proposals")
    if not isinstance(proposals, dict) or not proposals:
        return data, []
    keep = max(0, int(keep_last))
    max_age = _nonnegative(max_age_days) * 86400
    terminal: list[tuple[float, str]] = []
    for pid, entry in proposals.items():
        if not isinstance(entry, dict):
            continue
        if str(entry.get("status") or "").strip().lower() not in _EVOLVE_QUEUE_TERMINAL_STATUSES:
            continue
        owners = {str(entry.get(key) or "") for key in ("backup_op_id", "apply_op_id")}
        if owners & live_backups:
            continue
        terminal.append((_evolve_proposal_timestamp(entry), str(pid)))
    if not terminal:
        return data, []
    terminal.sort(key=lambda row: (row[0], row[1]), reverse=True)
    dropped = [
        pid for index, (stamp, pid) in enumerate(terminal)
        if index >= keep or (stamp > 0 and now - stamp > max_age)
    ]
    if not dropped:
        return data, []
    removed = set(dropped)
    compacted = dict(data)
    compacted["proposals"] = {pid: entry for pid, entry in proposals.items() if str(pid) not in removed}
    return compacted, dropped


def _plan_evolve_queue(
    home: Path, *, policy: PrunePolicy, now: float, errors: list[str],
) -> PruneItem | None:
    """Report the evolve queue as one compaction item. Dry-run never touches the file."""
    path = _evolve_queue_path(home)
    if path is None:
        return None
    data = _read_evolve_queue(path, errors)
    if data is None:
        return None
    compacted, dropped = _compact_evolve_queue(
        data,
        keep_last=policy.evolve_queue_keep_last,
        max_age_days=policy.evolve_queue_max_age_days,
        now=now,
        live_backups=_evolve_live_backup_ids(home),
    )
    if not dropped:
        return None
    try:
        before = path.stat().st_size
    except OSError as exc:
        errors.append(f"stat failed: {path}: {exc}")
        return None
    saved = max(0, before - len(_evolve_queue_text(compacted).encode("utf-8")))
    removed = set(dropped)
    stamps = [
        _evolve_proposal_timestamp(entry)
        for pid, entry in (data.get("proposals") or {}).items()
        if isinstance(entry, dict) and str(pid) in removed
    ]
    newest = max(stamps) if stamps else 0.0
    return PruneItem(
        kind="evolve_queue",
        path=str(path),
        size_bytes=saved,
        age_secs=max(0.0, now - newest) if newest > 0 else 0.0,
        reason="evolve_queue_compacted",
    )


def _apply_evolve_queue_item(
    home: Path, item: PruneItem, *, policy: PrunePolicy, errors: list[str],
) -> bool:
    """Re-read, re-plan and atomically rewrite queue.json under the evolve queue lock."""
    try:
        import fcntl
    except ImportError:
        errors.append("evolve_queue compaction skipped: POSIX fcntl unavailable on this platform")
        return False

    path = _evolve_queue_path(home)
    if path is None or Path(item.path) != path:
        raise OSError("refused path outside the evolve queue")
    lock_path = path.parent / "queue.lock"
    if lock_path.is_symlink():
        raise OSError(f"unsafe evolve lock path: {lock_path}")
    with lock_path.open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            data = _read_evolve_queue(path, errors)
            if data is None:
                return False
            compacted, dropped = _compact_evolve_queue(
                data,
                keep_last=policy.evolve_queue_keep_last,
                max_age_days=policy.evolve_queue_max_age_days,
                now=time.time(),
                live_backups=_evolve_live_backup_ids(home),
            )
            if not dropped:
                return False
            before = path.stat().st_size
            _atomic_write_text(path, _evolve_queue_text(compacted))
            item.size_bytes = max(0, before - path.stat().st_size)
            return True
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _scan_evolve(
    home: Path, *, policy: PrunePolicy, now: float, errors: list[str],
) -> list[PruneItem]:
    """Apply the retention floor and budget independently for each ledger home."""
    chosen: list[PruneItem] = []
    bundles: list[tuple[float, Path, int]] = []
    retros = _evolve_root(home, "retro_bundle", errors)
    if retros is not None:
        for path in _iter_child_dirs(retros, errors):
            if not _RETRO_BUNDLE_RE.fullmatch(path.name):
                continue
            stats = _evolve_tree_stats(path, errors)
            if stats is not None:
                newest, size = stats
                bundles.append((newest, path, size))

    bundles.sort()
    total = sum(size for _, _, size in bundles)
    budget = _nonnegative(policy.retro_max_total_mb) * 1024 * 1024
    max_age = _nonnegative(policy.retro_max_age_days) * 86400
    eligible = len(bundles) - max(0, policy.retro_keep_last)
    for index, (newest, path, size) in enumerate(bundles):
        if index >= eligible:
            break
        age = max(0.0, now - newest)
        if age > max_age or max_age == 0:
            reason = "retro_expired"
        elif total > budget:
            reason = "retro_over_budget"
        else:
            break
        chosen.append(PruneItem("retro_bundle", str(path), size, age, reason))
        total -= size

    queue_item = _plan_evolve_queue(home, policy=policy, now=now, errors=errors)
    if queue_item is not None:
        chosen.append(queue_item)
    backups = _evolve_root(home, "evolve_backup", errors)
    if backups is None:
        return chosen
    active = None
    for path in _iter_child_dirs(backups, errors):
        # A recently updated directory cannot contain an expired backup tree.
        try:
            if now - path.lstat().st_mtime <= _BACKUP_MAX_AGE_SECS:
                continue
        except OSError as exc:
            errors.append(f"stat failed: {path}: {exc}")
            continue
        if active is None:
            active = _active_backup_ids(home, errors)
            if active is None:
                break
        if path.name in active:
            continue
        stats = _evolve_tree_stats(path, errors)
        if stats is not None:
            newest, size = stats
            age = now - newest
            if age > _BACKUP_MAX_AGE_SECS:
                chosen.append(PruneItem("evolve_backup", str(path), size, age, "evolve_backup_expired"))
    return chosen


def _collect_protected_research_destinations(
    opened: Any,
    extra_targets_by_run: dict[str, _ShaDestinations],
    *,
    raise_on_error: bool = False,
) -> tuple[set[Path], set[tuple[int, int]]]:
    """Collect ALL recorded promoted research destination paths & live inodes across ALL runs.

    Intentionally includes destinations even if their SHA-256 later changed (user edited the
    promoted copy) and even for runs whose ``run_dir`` is absent on disk (including active runs),
    so prune, stop, and closeout can never delete a promoted research destination. When
    ``raise_on_error=True``, raises ``OSError`` on SQLite/ledger read errors or corrupt
    ``research.promoted`` envelopes so destructive callers fail closed instead of treating a
    failed read as an empty protection set.
    """
    protected_paths: set[Path] = set()
    protected_inodes: set[tuple[int, int]] = set()
    raw_pairs: set[tuple[str, str]] = set()
    malformed_envelopes = 0

    for targets_map in extra_targets_by_run.values():
        for dests in targets_map.values():
            for raw_repo, raw_dest in dests:
                pair = (str(raw_repo or ""), str(raw_dest or "").replace("\\", "/").strip("/"))
                if pair[0].strip() and pair[1]:
                    raw_pairs.add(pair)

    if isinstance(opened, _LedgerView):
        for targets_map in opened._promoted_targets.values():
            for dests in targets_map.values():
                for raw_repo, raw_dest in dests:
                    pair = (str(raw_repo or ""), str(raw_dest or "").replace("\\", "/").strip("/"))
                    if pair[0].strip() and pair[1]:
                        raw_pairs.add(pair)
    elif opened is not None:
        all_run_ids: list[str] = list(extra_targets_by_run.keys())
        seen_rids: set[str] = set(all_run_ids)
        run_repo_by_id: dict[str, str] = {}
        if hasattr(opened, "list_runs"):
            try:
                try:
                    runs = opened.list_runs(limit=1_000_000)
                except TypeError:
                    runs = opened.list_runs()
            except Exception as exc:
                if raise_on_error:
                    raise OSError(f"failed reading runs for research protection: {exc}") from exc
                runs = []
            for row in runs or ():
                if not isinstance(row, dict):
                    continue
                rid = str(row.get("run_id") or "").strip()
                if not rid:
                    continue
                repo_p = str(row.get("repo_path") or "")
                if repo_p.strip():
                    run_repo_by_id[rid] = repo_p
                if rid not in seen_rids:
                    seen_rids.add(rid)
                    all_run_ids.append(rid)
        if hasattr(opened, "_all"):
            # Query SQLite directly and decode each promotion envelope independently so one
            # malformed row can never hide valid research.promoted events for the same run.
            try:
                rows = opened._all(
                    "SELECT run_id, envelope FROM events WHERE type = 'research.promoted'",
                    (),
                )
            except Exception as exc:
                if raise_on_error:
                    raise OSError(f"failed reading promoted research events: {exc}") from exc
                rows = []
            for row in rows or ():
                try:
                    rid = str(row["run_id"] or "")
                    raw_env = row["envelope"]
                except (KeyError, IndexError, TypeError):
                    malformed_envelopes += 1
                    continue
                fallback_repo = run_repo_by_id.get(rid, "")
                if not fallback_repo.strip() and hasattr(opened, "get_run"):
                    try:
                        rec = opened.get_run(rid)
                        if isinstance(rec, dict):
                            fallback_repo = str(rec.get("repo_path") or "")
                    except Exception as exc:
                        if raise_on_error:
                            raise OSError(f"failed reading run metadata for {rid}: {exc}") from exc
                        fallback_repo = ""
                targets, valid = _decode_promotion_event_row(rid, raw_env, fallback_repo=fallback_repo)
                if not valid:
                    malformed_envelopes += 1
                    continue
                for raw_repo, raw_dest, _sha in targets:
                    pair = (str(raw_repo or ""), str(raw_dest or "").replace("\\", "/").strip("/"))
                    if pair[0].strip() and pair[1]:
                        raw_pairs.add(pair)
        elif hasattr(opened, "list_events"):
            for rid in all_run_ids:
                fallback_repo = run_repo_by_id.get(rid, "")
                if not fallback_repo.strip() and hasattr(opened, "get_run"):
                    try:
                        rec = opened.get_run(rid)
                        if isinstance(rec, dict):
                            fallback_repo = str(rec.get("repo_path") or "")
                    except Exception as exc:
                        if raise_on_error:
                            raise OSError(f"failed reading run metadata for {rid}: {exc}") from exc
                        fallback_repo = ""
                try:
                    try:
                        evts = opened.list_events(rid, event_types=["research.promoted"], limit=-1)
                    except TypeError:
                        evts = opened.list_events(rid, event_types=["research.promoted"])
                except Exception as exc:
                    if raise_on_error:
                        raise OSError(f"failed reading promoted research events for {rid}: {exc}") from exc
                    continue
                for event in evts or ():
                    ev_type = getattr(event, "type", None)
                    ev_rid = getattr(event, "run_id", None)
                    if ev_type != "research.promoted" or (rid and ev_rid is not None and str(ev_rid) != rid):
                        malformed_envelopes += 1
                        continue
                    targets, valid = _parse_promotion_payload_strict(
                        getattr(event, "payload", None), fallback_repo=fallback_repo,
                    )
                    if not valid:
                        malformed_envelopes += 1
                        continue
                    for raw_repo, raw_dest, _sha in targets:
                        pair = (str(raw_repo or ""), str(raw_dest or "").replace("\\", "/").strip("/"))
                        if pair[0].strip() and pair[1]:
                            raw_pairs.add(pair)
    malformed_envelopes += int(getattr(opened, "_corrupt_promotions", 0) or 0)
    if malformed_envelopes > 0 and raise_on_error:
        raise OSError(
            f"corrupt research.promoted event envelope ({malformed_envelopes} unreadable row(s))"
        )
    if not raw_pairs:
        return protected_paths, protected_inodes

    try:
        from . import research as research_mod
    except Exception:
        research_mod = None

    broad = _broad_temp_roots()
    for raw_repo, raw_dest in raw_pairs:
        parts = [p for p in raw_dest.split("/") if p]
        if not parts or any(p in (".", "..") or "\x00" in p for p in parts):
            continue
        repo_path = Path(raw_repo).expanduser()
        try:
            if repo_path.is_symlink() or not repo_path.is_dir():
                continue
            repo_resolved = repo_path.resolve()
        except OSError:
            continue
        dest_path = repo_resolved.joinpath(*parts)
        dest_resolved: Path | None = None
        try:
            cand_resolved = dest_path.resolve(strict=False)
            if cand_resolved.is_relative_to(repo_resolved):
                dest_resolved = cand_resolved
                protected_paths.add(cand_resolved)
        except OSError:
            pass
        if research_mod is not None:
            try:
                fd, st_info = research_mod.open_regular_contained_nofollow(repo_resolved, tuple(parts))
                try:
                    protected_inodes.add((st_info.st_dev, st_info.st_ino))
                finally:
                    os.close(fd)
            except Exception:
                pass
        # Record every non-broad existing ancestor directory inode so recursive prune on
        # case-insensitive APFS (or mount aliases) cannot delete an ancestor under another spelling.
        if dest_resolved is not None:
            cur = dest_resolved.parent
            while _protected_path(cur, broad=broad):
                try:
                    cst = os.lstat(cur)
                    if not stat.S_ISLNK(cst.st_mode):
                        protected_inodes.add((cst.st_dev, cst.st_ino))
                except OSError:
                    pass
                if cur.parent == cur:
                    break
                cur = cur.parent
    return protected_paths, protected_inodes


def _collect_protected_research_from_ledger_or_default(
    ledger: Any = None,
    *,
    db_paths: Sequence[Path] | None = None,
    raise_on_error: bool = True,
) -> tuple[set[Path], set[tuple[int, int]]]:
    """Collect protected promoted destinations from ``ledger``, or default on-disk DB when ``ledger is None``."""
    if ledger is not None:
        return _collect_protected_research_destinations(ledger, {}, raise_on_error=raise_on_error)
    targets = [Path(p) for p in db_paths] if db_paths is not None else [_default_db_path()]
    protected_paths: set[Path] = set()
    protected_inodes: set[tuple[int, int]] = set()
    for db_p in targets:
        view, open_errs, blocked = _read_only_ledger(db_p)
        if blocked:
            if raise_on_error:
                raise OSError("; ".join(open_errs) or f"ledger snapshot blocked: {db_p}")
            continue
        if view is not None:
            paths, inodes = _collect_protected_research_destinations(view, {}, raise_on_error=raise_on_error)
            protected_paths.update(paths)
            protected_inodes.update(inodes)
    return protected_paths, protected_inodes


@contextmanager
def guarded_worktree_remove_lock(
    worktree: Path | str,
    *,
    ledger: Any = None,
    db_paths: Sequence[Path] | None = None,
) -> Iterator[tuple[bool, str]]:
    """Hold ``ledger_io_lock(LOCK_EX)`` across live promoted-research check and worktree removal.

    Works for both ledger-backed callers (run-scoped closeout, formation cleanup, stop) and
    standalone callers where ``ledger is None`` (falling back to ``_default_db_path()`` via
    read-only quiescent snapshot). Raises ``OSError`` fail-closed on lock/SQLite/corrupt-row errors.
    """
    from . import ledger as ledger_mod, worktree_gc

    if db_paths is not None:
        lock_paths = [Path(p) for p in db_paths]
    elif ledger is not None:
        raw_db = getattr(ledger, "db_path", None)
        lock_paths = [Path(raw_db)] if raw_db is not None else []
    else:
        lock_paths = [_default_db_path()]

    lock_cm = ledger_mod.ledger_io_lock(lock_paths, exclusive=True) if lock_paths else nullcontext()
    with lock_cm:
        prot_paths, _ = _collect_protected_research_from_ledger_or_default(
            ledger, db_paths=lock_paths if ledger is None else None, raise_on_error=True,
        )
        wt_path = Path(worktree)
        if any(worktree_gc._overlaps(wt_path, p) for p in prot_paths):
            yield False, "contains ledger-recorded promoted research destination"
            return
        yield True, ""


def _overlaps_protected_research(
    target: Path,
    protected_paths: set[Path] | None,
    protected_inodes: set[tuple[int, int]] | None,
) -> bool:
    """Return True if ``target`` is a protected research file OR an ancestor directory containing one."""
    if not protected_paths and not protected_inodes:
        return False
    if protected_inodes:
        try:
            st = os.lstat(target)
            if not stat.S_ISLNK(st.st_mode) and (st.st_dev, st.st_ino) in protected_inodes:
                return True
        except OSError:
            pass
    if protected_paths:
        try:
            resolved = target.expanduser().resolve(strict=False)
        except OSError:
            resolved = target
        res_folded = (
            tuple(p.casefold() for p in resolved.parts)
            if sys.platform in ("darwin", "win32")
            else ()
        )
        for prot in protected_paths:
            if prot == resolved or prot.is_relative_to(resolved):
                return True
            if res_folded:
                prot_folded = tuple(p.casefold() for p in prot.parts)
                if len(res_folded) <= len(prot_folded) and prot_folded[: len(res_folded)] == res_folded:
                    return True
    return False


def _make_research_delete_guard(
    lock_db_paths: Sequence[Path],
    opened: Any,
    errors: list[str],
) -> Callable[[Path], Any]:
    """Build a per-target context manager holding ``LOCK_EX`` over live reload + overlap check + delete."""
    from . import ledger as ledger_mod

    @contextmanager
    def _guard(target_path: Path) -> Iterator[str | None]:
        try:
            lock_cm = ledger_mod.ledger_io_lock(lock_db_paths, exclusive=True)
            lock_cm.__enter__()
        except OSError as exc:
            errors.append(f"ledger lock failed before delete ({target_path}): {exc}")
            yield "lock_failed"
            return
        try:
            if isinstance(opened, _LedgerView):
                reload_errs, blocked = opened.reload_from_disk(if_changed=True)
                errors.extend(reload_errs)
                if blocked:
                    yield "reload_blocked"
                    return
            try:
                live_paths, live_inodes = _collect_protected_research_destinations(
                    opened, {}, raise_on_error=True,
                )
            except OSError as exc:
                errors.append(f"live research protection check failed ({target_path}): {exc}")
                yield "reload_blocked"
                return
            if (live_paths or live_inodes) and _overlaps_protected_research(
                target_path, live_paths, live_inodes,
            ):
                yield "active_research"
                return
            yield None
        finally:
            lock_cm.__exit__(None, None, None)

    return _guard


def _apply_run_items(
    items: list[PruneItem], *, evolve_homes: tuple[Path, ...] = (),
    policy: PrunePolicy | None = None,
    research_digests: dict[str, str] | None = None,
    research_destinations: dict[str, list[tuple[str, str]]] | None = None,
    protected_dest_paths: set[Path] | None = None,
    protected_dest_inodes: set[tuple[int, int]] | None = None,
    delete_guard: Callable[[Path], Any] | None = None,
) -> tuple[int, int, list[str]]:
    deleted = 0
    reclaimed = 0
    errors: list[str] = []
    notes: dict[Path, list[str]] = {}
    for item in items:
        if item.kind == "tmp":
            continue
        path = Path(item.path)
        try:
            if item.kind in ("retro_bundle", "evolve_backup"):
                backup = item.kind == "evolve_backup"
                home = path.parent.parent.parent if backup else path.parent.parent
                if home not in evolve_homes:
                    raise OSError("refused path outside configured homes")
                root = _evolve_root(home, item.kind, errors)
                if root is None:
                    continue
                if path.parent != root or path.name in ("", ".", ".."):
                    raise OSError(f"refused path outside {root}")
                if not backup and not _RETRO_BUNDLE_RE.fullmatch(path.name):
                    raise OSError("refused non-retro bundle")
                stats = _evolve_tree_stats(path, errors)
                if stats is None:
                    continue
                if backup:
                    active = _active_backup_ids(home, errors)
                    if active is None or path.name in active or time.time() - stats[0] <= _BACKUP_MAX_AGE_SECS:
                        continue
                if (
                    not (policy is not None and policy.include_research_artifacts)
                    and _overlaps_protected_research(path, protected_dest_paths, protected_dest_inodes)
                ):
                    raise OSError(f"refused deleting {item.kind} containing promoted research destination")
                guard_cm = delete_guard(path) if callable(delete_guard) else nullcontext(None)
                with guard_cm as refusal:
                    if refusal is not None:
                        raise OSError(f"refused deleting {item.kind} containing promoted research destination ({refusal})")
                    _delete_tree(path)
                    if path.exists():
                        raise OSError("directory still exists")
                if backup:
                    from . import evolve_loop

                    queue_path = evolve_loop.evolve_dir(home) / evolve_loop.EVOLVE_QUEUE_FILENAME
                    if not (
                        not (policy is not None and policy.include_research_artifacts)
                        and _overlaps_protected_research(
                            queue_path, protected_dest_paths, protected_dest_inodes,
                        )
                    ):
                        q_guard = delete_guard(queue_path) if callable(delete_guard) else nullcontext(None)
                        with q_guard as q_refusal:
                            if q_refusal is None:
                                try:
                                    evolve_loop.mark_backup_pruned(home, path.name)
                                except Exception as exc:
                                    errors.append(f"backup history update failed: {path}: {exc}")
            elif item.kind == "evolve_queue":
                home = path.parent.parent
                if home not in evolve_homes:
                    raise OSError("refused path outside configured homes")
                if (
                    not (policy is not None and policy.include_research_artifacts)
                    and _overlaps_protected_research(path, protected_dest_paths, protected_dest_inodes)
                ):
                    raise OSError("refused modifying evolve_queue overlapping promoted research destination")
                guard_cm = delete_guard(path) if callable(delete_guard) else nullcontext(None)
                with guard_cm as refusal:
                    if refusal is not None:
                        raise OSError(f"refused modifying evolve_queue overlapping promoted research destination ({refusal})")
                    if not _apply_evolve_queue_item(
                        home, item, policy=policy or PrunePolicy(), errors=errors,
                    ):
                        continue
            elif path.is_symlink():
                errors.append(f"skip symlink: {path}")
                continue
            elif item.kind == "ui_scratch":
                if path.name != "ui-verify":
                    raise OSError("refused path outside ui-verify")
                if path.parent.parent.is_symlink() or path.parent.is_symlink():
                    errors.append(f"skip symlink: {path}")
                    continue
                if not path.is_dir():
                    continue
                link = _find_symlink(path)
                if link is not None:
                    errors.append(f"skip symlink: {link}")
                    continue
                if _has_live_pid_lock(path):
                    errors.append(f"skip active ui-verify: {path}")
                    continue
                if (
                    not (policy is not None and policy.include_research_artifacts)
                    and _overlaps_protected_research(path, protected_dest_paths, protected_dest_inodes)
                ):
                    raise OSError("refused deleting directory containing promoted research destination")
                guard_cm = delete_guard(path) if callable(delete_guard) else nullcontext(None)
                with guard_cm as refusal:
                    if refusal is not None:
                        raise OSError(f"refused deleting directory containing promoted research destination ({refusal})")
                    _delete_tree(path)
                    if path.exists():
                        raise OSError("directory still exists")
            elif item.kind == "media":
                if path.suffix.lower() not in MEDIA_SUFFIXES or path.name.lower() in PROTECTED_JSON_NAMES:
                    raise OSError("refused non-media path")
                if not path.is_file():
                    raise OSError("media file missing")
                if (
                    not (policy is not None and policy.include_research_artifacts)
                    and _overlaps_protected_research(path, protected_dest_paths, protected_dest_inodes)
                ):
                    raise OSError("refused deleting live promoted research destination")
                guard_cm = delete_guard(path) if callable(delete_guard) else nullcontext(None)
                with guard_cm as refusal:
                    if refusal is not None:
                        raise OSError(f"refused deleting live promoted research destination ({refusal})")
                    if research_digests and item.path in research_digests:
                        expected_sha = research_digests[item.path]
                        dests = (research_destinations or {}).get(item.path) or []
                        _verify_and_unlink_research_media(
                            path,
                            expected_sha,
                            dests,
                            require_dest=not (policy is not None and policy.include_research_artifacts),
                        )
                    else:
                        path.unlink()
                note_dir = _note_dir(path)
                notes.setdefault(note_dir, []).append(path.name)
            elif item.kind in ("rule_evidence", "rule_evidence_scratch"):
                expected_ancestors = 3 if item.kind == "rule_evidence_scratch" else 2
                cur = path
                for _ in range(expected_ancestors):
                    if cur.is_symlink():
                        raise OSError(f"skip symlink: {cur}")
                    cur = cur.parent
                if cur.name != "rule-evidence" or cur.is_symlink():
                    raise OSError("refused path outside rule-evidence")
                if (
                    not (policy is not None and policy.include_research_artifacts)
                    and _overlaps_protected_research(path, protected_dest_paths, protected_dest_inodes)
                ):
                    raise OSError("refused deleting rule evidence containing promoted research destination")
                guard_cm = delete_guard(path) if callable(delete_guard) else nullcontext(None)
                with guard_cm as refusal:
                    if refusal is not None:
                        raise OSError(f"refused deleting rule evidence containing promoted research destination ({refusal})")
                    if not path.exists():
                        continue
                    if path.is_file():
                        path.unlink()
                    else:
                        _delete_ephemeral_tree(path)
                    if path.exists():
                        raise OSError("directory still exists")
            else:
                continue
        except OSError as exc:
            errors.append(f"delete failed: {path}: {exc}")
            continue
        deleted += 1
        reclaimed += max(0, int(item.size_bytes))
    for directory, names in notes.items():
        pruned_note_path = directory / "pruned.json"
        if (
            not (policy is not None and policy.include_research_artifacts)
            and _overlaps_protected_research(
                pruned_note_path, protected_dest_paths, protected_dest_inodes,
            )
        ):
            continue
        p_guard = delete_guard(pruned_note_path) if callable(delete_guard) else nullcontext(None)
        with p_guard as p_refusal:
            if p_refusal is not None:
                continue
            try:
                _write_pruned_note(directory, names)
            except OSError as exc:
                errors.append(f"pruned.json update failed: {directory}: {exc}")
    return deleted, reclaimed, errors


def stale_judging_max_age_secs() -> int:
    """Stale ``judging`` cutoff: ``max(DEFAULT_DELIVERY_STALE_JUDGING_SECS, 3 * judge_timeout)``."""
    floor = int(DEFAULT_DELIVERY_STALE_JUDGING_SECS)
    try:
        timeout = int(delivery_config().get("judge_timeout_secs") or 0)
    except (TypeError, ValueError, OSError, AttributeError):
        timeout = 0
    if timeout < 0:
        timeout = 0
    return max(floor, 3 * timeout)


def _parse_iso_utc(raw: str) -> datetime | None:
    """UTC parse matching ``Ledger.reap_stale_deliveries``."""
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        stamped = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if stamped.tzinfo is None:
        stamped = stamped.replace(tzinfo=timezone.utc)
    return stamped.astimezone(timezone.utc)


def _bind_ledger_clock() -> None:
    """Let ``Ledger.reap_stale_deliveries`` run.

    That method references ``datetime`` and ``timezone`` as module globals.
    Bind them here so prune can call it without editing the ledger module.
    """
    from . import ledger as ledger_mod
    ledger_mod.datetime = datetime
    ledger_mod.timezone = timezone


def _stale_delivery_summaries(
    records: list[dict[str, Any]],
    *,
    max_age_secs: int,
    now: datetime,
) -> list[dict[str, Any]]:
    """Summaries for ``judging`` rows at least ``max_age_secs`` old. Does not write."""
    threshold = max(1, int(max_age_secs))
    summaries: list[dict[str, Any]] = []
    for record in records:
        if not isinstance(record, dict):
            continue
        if str(record.get("status") or "").strip().lower() != "judging":
            continue
        updated_at = str(record.get("updated_at") or "")
        stamped = _parse_iso_utc(updated_at)
        age = (now - stamped).total_seconds() if stamped is not None else float(threshold + 1)
        if age < threshold:
            continue
        summaries.append({
            "delivery_id": str(record.get("delivery_id") or ""),
            "run_id": str(record.get("run_id") or ""),
            "repo_path": str(record.get("repo_path") or ""),
            "updated_at": updated_at,
            "age_secs": int(age),
        })
    summaries.sort(key=lambda item: (item["updated_at"], item["delivery_id"], item["run_id"]))
    return summaries


def _unique_ids(ids: list[str]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for delivery_id in ids:
        if delivery_id and delivery_id not in seen:
            seen.add(delivery_id)
            ordered.append(delivery_id)
    return ordered


def _delivery_record_from_row(row: sqlite3.Row) -> dict[str, Any]:
    data: dict[str, Any] = {}
    try:
        parsed = json.loads(row["data"])
        if isinstance(parsed, dict):
            data = parsed
    except (TypeError, ValueError):
        data = {}
    data["delivery_id"] = str(data.get("delivery_id") or row["delivery_id"] or "")
    data["run_id"] = str(data.get("run_id") or row["run_id"] or "")
    data["repo_path"] = str(data.get("repo_path") or row["repo_path"] or "")
    # Column status is what ``reap_stale_deliveries`` selects on.
    data["status"] = str(row["status"] or data.get("status") or "")
    data["updated_at"] = str(data.get("updated_at") or row["updated_at"] or "")
    return data


def _scan_db_deliveries(
    db_path: Path,
    *,
    max_age_secs: int,
    now: datetime,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Read stale judging deliveries from a copied ledger. The original is not opened for write."""
    if db_path.is_symlink() or not db_path.exists():
        return [], []
    if not db_path.is_file():
        return [], [f"delivery scan failed: {db_path}: not a file"]
    scratch = Path(tempfile.mkdtemp(prefix="hflow-prune-delivery-"))
    connection: sqlite3.Connection | None = None
    try:
        target = scratch / "ledger.db"
        shutil.copyfile(db_path, target)
        for suffix in ("-wal", "-shm"):
            extra = Path(str(db_path) + suffix)
            if extra.is_symlink():
                return [], [f"skip symlink: {extra}"]
            if extra.is_file():
                shutil.copyfile(extra, scratch / f"ledger.db{suffix}")
        uri = f"{target.resolve().as_uri()}?mode=ro"
        connection = sqlite3.connect(uri, uri=True, timeout=5)
        connection.row_factory = sqlite3.Row
        names = {
            str(row[0])
            for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if "deliveries" not in names:
            return [], []
        rows = connection.execute(
            "SELECT delivery_id, run_id, repo_path, status, data, updated_at "
            "FROM deliveries WHERE status = 'judging'"
        ).fetchall()
        records = [_delivery_record_from_row(row) for row in rows]
        return _stale_delivery_summaries(records, max_age_secs=max_age_secs, now=now), []
    except (OSError, sqlite3.Error) as exc:
        return [], [f"delivery scan failed: {db_path}: {exc}"]
    finally:
        if connection is not None:
            connection.close()
        shutil.rmtree(scratch, ignore_errors=True)


def _reap_ids(reaped: Any) -> list[str]:
    ids: list[str] = []
    for item in reaped or []:
        if isinstance(item, dict):
            delivery_id = str(item.get("delivery_id") or "").strip()
            if delivery_id:
                ids.append(delivery_id)
    return ids


def _reap_db_deliveries(db_path: Path, *, max_age_secs: int) -> tuple[list[str], list[str]]:
    """Open one existing ledger and reap. Caller must already know it has stale rows."""
    if db_path.is_symlink() or not db_path.is_file():
        return [], []
    try:
        _bind_ledger_clock()
        from .ledger import Ledger
        writable = Ledger(db_path, db_path.parent / "runs")
        reaped = writable.reap_stale_deliveries(max_judging_age_secs=max_age_secs)
    except Exception as exc:
        return [], [f"reap stale deliveries failed: {db_path}: {exc}"]
    return _reap_ids(reaped), []


def _collect_stale_deliveries(
    db_paths: list[Path],
    *,
    injected: Any,
    apply: bool,
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Plan stale judging deliveries. Writes only when ``apply`` is true and a stale row exists."""
    threshold = stale_judging_max_age_secs()
    now = datetime.now(timezone.utc)
    errors: list[str] = []
    if injected is not None:
        if not hasattr(injected, "list_deliveries"):
            return [], [], []
        try:
            records = injected.list_deliveries(status="judging", limit=1_000_000)
        except Exception as exc:
            return [], [], [f"delivery scan failed: {exc}"]
        stale = _stale_delivery_summaries(
            [item for item in records or [] if isinstance(item, dict)],
            max_age_secs=threshold,
            now=now,
        )
        if not apply or not stale:
            return stale, [], []
        if not hasattr(injected, "reap_stale_deliveries"):
            return stale, [], ["reap stale deliveries failed: ledger cannot reap"]
        try:
            _bind_ledger_clock()
            reaped = injected.reap_stale_deliveries(max_judging_age_secs=threshold)
        except Exception as exc:
            return stale, [], [f"reap stale deliveries failed: {exc}"]
        return stale, _unique_ids(_reap_ids(reaped)), []

    stale_all: list[dict[str, Any]] = []
    reaped_ids: list[str] = []
    for db_path in db_paths:
        found, scan_errors = _scan_db_deliveries(db_path, max_age_secs=threshold, now=now)
        errors.extend(scan_errors)
        stale_all.extend(found)
        if apply and found:
            ids, reap_errors = _reap_db_deliveries(db_path, max_age_secs=threshold)
            errors.extend(reap_errors)
            reaped_ids.extend(ids)
    stale_all.sort(key=lambda item: (item["updated_at"], item["delivery_id"], item["run_id"]))
    return stale_all, _unique_ids(reaped_ids), errors


def _empty_report(summary: str, *, dry_run: bool, errors: list[str] | None = None) -> PruneReport:
    report_errors = list(errors or [])
    return PruneReport(
        dry_run=dry_run,
        ok=not _failure(report_errors),
        items=[],
        reclaimed_bytes=0,
        deleted_count=0,
        skipped_active_runs=[],
        errors=report_errors,
        summary=summary,
    )


def _list_ledger_runs(ledger: Any) -> tuple[list[dict[str, Any]], str]:
    if ledger is None or not hasattr(ledger, "list_runs"):
        return [], ""
    try:
        try:
            runs = ledger.list_runs(limit=1_000_000)
        except TypeError:
            runs = ledger.list_runs()
    except Exception as exc:
        return [], str(exc)
    return [run for run in runs or [] if isinstance(run, dict)], ""


def _attempt_rows(ledger: Any, run_id: str) -> list[dict[str, Any]]:
    if ledger is None or not hasattr(ledger, "list_attempts"):
        return []
    try:
        rows = ledger.list_attempts(run_id)
    except Exception:
        return []
    return [row for row in rows or [] if isinstance(row, dict)]


def _gc_path(value: str) -> str:
    """Canonicalize a checkout path without following a symlink at the leaf.

    Git reports macOS temp worktrees under ``/private/var`` even when the
    ledger stored ``/var``. Resolving a non-symlink path lets ``plan_run_git_gc``
    match that registration. A symlink leaf stays unresolved so it remains unsafe.
    """
    text = str(value or "")
    if not text.strip():
        return ""
    path = Path(text).expanduser()
    if path.is_symlink():
        try:
            return str(path.absolute())
        except OSError:
            return text
    try:
        return str(path.resolve(strict=False))
    except OSError:
        return str(path)


def _run_target_branch(run: dict[str, Any]) -> str:
    spec = run.get("spec")
    if isinstance(spec, dict):
        branch = str(spec.get("target_branch") or "").strip()
        if branch:
            return branch
    target = str(run.get("target_ref") or "").strip()
    return target or "main"


def _repo_git_snapshot(repo_path: str) -> tuple[set[str], set[str]] | None:
    """Capture a repo's live worktree paths and managed branch refs once per prune pass."""
    repo = Path(repo_path)
    if not repo.is_dir() or repo.is_symlink():
        return None
    try:
        wt_res = subprocess.run(
            ["git", "-C", repo_path, "worktree", "list", "--porcelain"],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if wt_res.returncode != 0:
        return None
    registered: set[str] = set()
    branches: set[str] = set()
    main_roots = {repo_path, _gc_path(repo_path)}
    for line in (wt_res.stdout or "").splitlines():
        if line.startswith("worktree "):
            raw = line[len("worktree "):]
            norm = _gc_path(raw) if raw.strip() else ""
            if raw.strip() and raw not in main_roots and norm not in main_roots:
                registered.add(raw)
                registered.add(norm)
        elif line.startswith("branch refs/heads/"):
            name = line[len("branch refs/heads/"):].strip()
            if name.startswith(("hf-", "opc/")):
                branches.add(name)
    try:
        ref_res = subprocess.run(
            ["git", "-C", repo_path, "for-each-ref", "--format=%(refname:short)", "refs/heads/hf-*", "refs/heads/opc/*"],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=10,
        )
        if ref_res.returncode == 0:
            for line in (ref_res.stdout or "").splitlines():
                name = line.strip()
                if name:
                    branches.add(name)
    except (OSError, subprocess.TimeoutExpired):
        pass
    return registered, branches


def _parse_linked_worktree_repo(wt_path: Path) -> Path | None:
    """Resolve the owning main repository of a linked git worktree from its ``.git`` file.

    Rejects symlinks, relative ``gitdir`` paths, parent traversal, and non-worktree markers.
    """
    from . import worktree_gc

    if wt_path.is_symlink() or not wt_path.is_dir():
        return None
    git_marker = wt_path / ".git"
    if git_marker.is_symlink() or not git_marker.is_file():
        return None
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(git_marker, os.O_RDONLY | nofollow)
    except OSError:
        return None
    try:
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            raw = handle.read(4096).decode("utf-8", errors="replace")
    except OSError:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        return None
    first_line = raw.splitlines()[0].strip() if raw.splitlines() else ""
    if not first_line.startswith("gitdir:"):
        return None
    raw_gitdir = first_line[len("gitdir:"):].strip()
    if not raw_gitdir:
        return None
    raw_path = Path(raw_gitdir)
    if not raw_path.is_absolute() or ".." in raw_path.parts:
        return None
    gd_path = Path(_gc_path(raw_gitdir))
    if gd_path.parent.name != "worktrees" or gd_path.parent.parent.name != ".git":
        return None
    repo = gd_path.parent.parent.parent
    if not worktree_gc._safe_path(repo) or not repo.is_dir():
        return None
    repo_git = repo / ".git"
    if repo_git.is_symlink() or not repo_git.is_dir():
        return None
    return repo


def _repo_head_branch(repo_path: str) -> str:
    """Return the checked-out branch name of ``repo_path``, falling back to ``HEAD``."""
    try:
        res = subprocess.run(
            ["git", "-C", repo_path, "symbolic-ref", "--quiet", "--short", "HEAD"],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=10,
        )
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    return "HEAD"


def _discover_untracked_tmp_worktrees(
    tmp_dirs: list[Path] | None,
    *,
    max_age_hours: float,
    protected: set[str],
    known_worktree_paths: set[str],
    now: float,
) -> dict[str, list[tuple[str, str]]]:
    """Discover aged, untracked linked git worktrees under ``hflow-*`` temp directories.

    Targets ephemeral worktrees such as ``hf-verified-*``, ``hf-integration-*``, or
    ``hf-audit-*`` that are not referenced by any active or recorded ledger run.
    Respects ``max_age_hours`` so newly created in-flight worktrees are never touched.
    """
    age_limit = _nonnegative(max_age_hours)
    scan_dirs = _default_tmp_dirs() if tmp_dirs is None else _dedupe_dirs(list(tmp_dirs))
    protected_paths = [Path(p) for p in protected if str(p).strip()]
    protected_exact, protected_ancestors = _build_protected_index(protected_paths)
    protected_exact_inodes, protected_ancestor_inodes = _collect_protected_inodes(protected_paths)
    by_repo: dict[str, list[tuple[str, str]]] = {}
    seen_children: set[Path] = set()
    seen_wt: set[str] = set(known_worktree_paths)
    for root in scan_dirs:
        if root.is_symlink() or not root.is_dir():
            continue
        try:
            children = sorted(root.iterdir(), key=lambda item: item.name)
        except OSError:
            continue
        for child in children:
            if not _matches_tmp_prefix(child.name):
                continue
            if child.is_symlink() or not child.is_dir():
                continue
            if _is_probe_or_pub(child.name) or _is_ephemeral_audit(child.name):
                continue
            ident = _identity(child)
            if ident in seen_children:
                continue
            seen_children.add(ident)
            if _overlaps_indexed(
                child,
                protected_exact,
                protected_ancestors,
                exact_inodes=protected_exact_inodes,
                ancestor_inodes=protected_ancestor_inodes,
            ):
                continue
            candidates = [child]
            nested = child / "worktree"
            if not nested.is_symlink() and nested.is_dir():
                candidates.append(nested)
            for wt_path in candidates:
                gc_wt = _gc_path(str(wt_path))
                if gc_wt in seen_wt:
                    continue
                if _overlaps_indexed(
                    wt_path,
                    protected_exact,
                    protected_ancestors,
                    exact_inodes=protected_exact_inodes,
                    ancestor_inodes=protected_ancestor_inodes,
                ):
                    continue
                repo = _parse_linked_worktree_repo(wt_path)
                if repo is None:
                    continue
                try:
                    newest = _ephemeral_newest_mtime(child)
                except OSError:
                    continue
                age_secs = max(0.0, now - newest)
                if age_limit > 0 and (age_secs / 3600.0) < age_limit:
                    continue
                seen_wt.add(gc_wt)
                by_repo.setdefault(str(repo), []).append((gc_wt, ""))
    return by_repo


def _plan_inactive_git_gc(
    ledger: Any,
    *,
    active_ids: set[str],
    protected: set[str],
    errors: list[str],
    tmp_dirs: list[Path] | None = None,
    tmp_max_age_hours: float = 24.0,
    now: float | None = None,
    protected_dest_paths: set[Path] | None = None,
    protected_dest_inodes: set[tuple[int, int]] | None = None,
) -> tuple[list[PruneItem], list[Any], list[str]]:
    """Plan safe git worktree removal for inactive, dead-coordinator, and untracked tmp worktrees.

    Active runs (live ``running``/``paused`` and non-stale ``awaiting_closeout``)
    stay in ``active_ids`` and are not candidates. ``discard_unmerged`` is false,
    so a checkout with unique commits or dirty tracked changes is kept. A missing
    repository is skipped and does not fail the rest of prune.
    """
    from . import worktree_gc

    runs, list_error = _list_ledger_runs(ledger)
    if list_error:
        errors.append(f"git gc plan failed: {list_error}")
        return [], [], []
    items: list[PruneItem] = []
    plans: list[Any] = []
    repos: list[str] = []
    seen_repo: set[str] = set()
    active_paths = {_gc_path(path) for path in protected if str(path).strip()}
    known_worktree_paths: set[str] = set(active_paths)
    repo_snapshots: dict[str, tuple[set[str], set[str]] | None] = {}
    candidates: list[tuple[dict[str, Any] | None, str, list[dict[str, Any]], str, str, list[tuple[str, str]] | None]] = []
    for run in runs:
        run_id = str(run.get("run_id") or "").strip()
        if not run_id or run_id in active_ids:
            continue
        repo = str(run.get("repo_path") or "")
        if not repo.strip():
            continue
        gc_repo = _gc_path(repo)
        if gc_repo not in repo_snapshots:
            repo_snapshots[gc_repo] = _repo_git_snapshot(gc_repo)
        snapshot = repo_snapshots[gc_repo]
        if snapshot is None:
            continue
        if gc_repo not in seen_repo:
            seen_repo.add(gc_repo)
            repos.append(gc_repo)
        summary = _summary_dict(run.get("summary"))
        extra: list[tuple[str, str]] = []
        work_dir = summary.get("work_dir")
        if isinstance(work_dir, str) and work_dir.strip():
            gc_wd = _gc_path(work_dir)
            known_worktree_paths.add(gc_wd)
            branch = str(summary.get("work_branch") or summary.get("branch") or "")
            extra.append((gc_wd, branch))
        attempts: list[dict[str, Any]] = []
        for row in _attempt_rows(ledger, run_id):
            copied = dict(row)
            if str(copied.get("work_dir") or "").strip():
                gc_wd = _gc_path(str(copied["work_dir"]))
                copied["work_dir"] = gc_wd
                known_worktree_paths.add(gc_wd)
            attempts.append(copied)
        registered_paths, managed_branches = snapshot
        has_candidate = any(
            (
                br.startswith(("hf-", "opc/"))
                and (
                    br in managed_branches
                    or (wd and wd != gc_repo and (wd in registered_paths or os.path.lexists(wd)))
                )
            )
            for wd, br in (
                *extra,
                *((str(a.get("work_dir") or ""), str(a.get("branch") or "")) for a in attempts),
            )
        )
        if not has_candidate:
            continue
        candidates.append((
            run, gc_repo, attempts, _run_target_branch(run), str(run.get("base_sha") or ""), extra or None,
        ))

    untracked_by_repo = _discover_untracked_tmp_worktrees(
        tmp_dirs,
        max_age_hours=tmp_max_age_hours,
        protected=protected,
        known_worktree_paths=known_worktree_paths,
        now=time.time() if now is None else now,
    )
    for gc_repo, untracked_entries in untracked_by_repo.items():
        if gc_repo not in repo_snapshots:
            repo_snapshots[gc_repo] = _repo_git_snapshot(gc_repo)
        if repo_snapshots[gc_repo] is None:
            continue
        if gc_repo not in seen_repo:
            seen_repo.add(gc_repo)
            repos.append(gc_repo)
        candidates.append((
            None, gc_repo, [], _repo_head_branch(gc_repo), "", untracked_entries,
        ))

    def _plan_one(
        entry: tuple[dict[str, Any] | None, str, list[dict[str, Any]], str, str, list[tuple[str, str]] | None],
    ) -> tuple[str, list[Any]]:
        run, gc_repo, attempts, target_branch, base_sha, extra = entry
        run_id = str(run["run_id"]).strip() if run else ""
        try:
            return run_id, worktree_gc.plan_run_git_gc(
                gc_repo,
                attempts,
                run_id=run_id,
                target_branch=target_branch,
                base_sha=base_sha,
                discard_unmerged=False,
                active_paths=active_paths,
                extra_worktrees=extra,
                run=run,
            )
        except OSError:
            return run_id, []

    if len(candidates) <= 1:
        planned_batches = [_plan_one(entry) for entry in candidates]
    else:
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=min(8, len(candidates))) as pool:
            planned_batches = list(pool.map(_plan_one, candidates))
    for run_id, run_plans in planned_batches:
        for plan in run_plans:
            if plan.action not in ("remove", "prune_stale"):
                continue
            if (protected_dest_paths or protected_dest_inodes) and _overlaps_protected_research(
                Path(plan.worktree_path), protected_dest_paths, protected_dest_inodes,
            ):
                continue
            items.append(PruneItem(
                kind="git_worktree",
                path=str(plan.worktree_path),
                size_bytes=0,
                age_secs=0.0,
                reason=str(plan.reason or plan.action),
                run_id=run_id,
            ))
            plans.append(plan)
    return items, plans, repos


def _apply_git_gc(
    plans: list[Any],
    repos: list[str],
    errors: list[str],
    *,
    opened: Any = None,
    include_research_artifacts: bool = False,
    db_paths: Sequence[Path] = (),
) -> int:
    """Remove planned worktrees, delete merged branches, and prune stale registrations.

    Re-reads live promoted research destinations from the ledger under ``ledger_io_lock(LOCK_EX)``
    immediately before and across each ``git worktree remove`` so no concurrent promotion can
    commit between the final check and worktree removal.
    """
    from . import ledger as ledger_mod, worktree_gc

    removed: set[str] = set()
    if plans:
        extra_active_fn = None
        remove_guard = None
        if not include_research_artifacts and opened is not None:
            def _live_protected_research_paths() -> tuple[str, ...] | None:
                if isinstance(opened, _LedgerView):
                    reload_errs, blocked = opened.reload_from_disk(if_changed=True)
                    errors.extend(reload_errs)
                    if blocked:
                        return None
                try:
                    live_paths, _live_inodes = _collect_protected_research_destinations(
                        opened, {}, raise_on_error=True,
                    )
                except OSError as exc:
                    errors.append(f"live research protection check failed: {exc}")
                    return None
                return tuple(str(p) for p in live_paths)

            @contextmanager
            def _guarded_worktree_remove(_wt_path: Path) -> Iterator[tuple[str, ...] | None]:
                try:
                    lock_cm = ledger_mod.ledger_io_lock(db_paths, exclusive=True)
                    lock_cm.__enter__()
                except OSError as exc:
                    errors.append(f"ledger lock failed before worktree removal: {exc}")
                    yield None
                    return
                try:
                    yield _live_protected_research_paths()
                finally:
                    lock_cm.__exit__(None, None, None)

            extra_active_fn = _live_protected_research_paths
            remove_guard = _guarded_worktree_remove
        report = worktree_gc.apply_run_git_gc(
            plans,
            extra_active_paths_fn=extra_active_fn,
            remove_guard=remove_guard,
        )
        errors.extend(str(item) for item in report.errors)
        removed.update(str(path) for path in report.removed_worktrees)
        removed.update(str(path) for path in report.pruned_registrations)
    for repo in repos:
        try:
            stale = worktree_gc.prune_stale_registrations(repo)
        except OSError as exc:
            errors.append(f"git worktree prune failed: {repo}: {exc}")
            continue
        removed.update(str(path) for path in stale)
    return len(removed)


def _dead_run_ids(ledger: Any, runs_dirs: list[Path]) -> list[str]:
    runs, _error = _list_ledger_runs(ledger)
    found: list[str] = []
    for run in runs:
        status = str(run.get("status") or "").strip().lower()
        run_id = str(run.get("run_id") or "").strip()
        if status not in ("running", "paused") or not run_id:
            continue
        if _dead_coordinator_run(
            runs_dirs,
            run_id,
            updated_at=str(run.get("updated_at") or ""),
        ):
            found.append(run_id)
    return found


def _reconcile_dead_coordinator_runs(
    *,
    opened: Any,
    writable: Any,
    db_paths: list[Path],
    runs_dirs: list[Path],
    close_terminals: bool,
    close_terminal_fn: Callable[[str], bool] | None,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None,
    errors: list[str],
    failed_terminal_runs: set[str] | None = None,
) -> list[str]:
    """Cancel dead-coordinator runs on a writable ledger. No-op when none are dead."""
    if not _dead_run_ids(opened if opened is not None else writable, runs_dirs):
        return []
    from . import worktree_gc

    targets: list[Any] = []
    if writable is not None and hasattr(writable, "cancel_run"):
        targets.append(writable)
    else:
        from .ledger import Ledger

        for db_path in db_paths:
            if db_path.is_symlink() or not db_path.is_file():
                continue
            try:
                targets.append(Ledger(db_path, db_path.parent / "runs"))
            except Exception as exc:
                errors.append(f"reconcile dead runs failed: {db_path}: {exc}")
    reconciled: list[str] = []
    for target in targets:
        try:
            report = worktree_gc.reconcile_dead_runs(
                target,
                runs_dirs,
                apply=True,
                close_terminals=close_terminals,
                close_terminal_fn=close_terminal_fn if close_terminals else None,
                list_terminals_fn=list_terminals_fn,
            )
        except Exception as exc:
            errors.append(f"reconcile dead runs failed: {exc}")
            continue
        errors.extend(str(item) for item in report.get("errors") or [])
        if failed_terminal_runs is not None:
            for failed_rid in report.get("failed_terminal_runs") or []:
                if failed_rid:
                    failed_terminal_runs.add(str(failed_rid))
        for run_id in report.get("reconciled_runs") or []:
            text = str(run_id)
            if text and text not in reconciled:
                reconciled.append(text)
    return reconciled


def _collect(
    policy: PrunePolicy,
    *,
    ledger: Any,
    apply: bool,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    close_terminal_fn: Callable[[str], bool] | None = None,
    list_all_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    rm_terminal_fn: Callable[[str], bool] | None = None,
) -> PruneReport:
    runs_dirs, db_paths = _resolve_layout(policy)
    errors: list[str] = []
    opened, open_errors, blocked = _open_ledgers(db_paths, ledger)
    errors.extend(open_errors)
    if blocked:
        report = _empty_report("prune blocked", dry_run=True, errors=errors)
        report.ok = False
        return report

    now = time.time()
    active_ids, worktrees, active_errors, active_blocked = _active_runs(
        opened,
        runs_dirs=runs_dirs,
        awaiting_closeout_max_age_days=policy.awaiting_closeout_max_age_days,
        now=now,
    )
    errors.extend(active_errors)
    if active_blocked:
        report = _empty_report("prune blocked", dry_run=True, errors=errors)
        report.ok = False
        report.skipped_active_runs = active_ids
        return report

    active_set = set(active_ids)
    items: list[PruneItem] = []
    media: list[_Media] = []
    unpromoted_research: list[dict[str, Any]] = []
    research_targets_by_run: dict[str, _ShaDestinations] = {}
    for runs_dir in runs_dirs:
        if runs_dir.is_symlink():
            errors.append(f"skip symlink: {runs_dir}")
            continue
        for run_dir in _iter_child_dirs(runs_dir, errors):
            run_id = run_dir.name
            scratch = run_dir / "ui-verify"
            # Live capture locks protect scratch, media, and finished terminals
            # even when ``--no-scratch`` skips scratch deletion.
            if not scratch.is_symlink() and scratch.is_dir() and _has_live_pid_lock(scratch):
                if run_id not in active_set:
                    active_set.add(run_id)
                    active_ids.append(run_id)
            if run_id in active_set:
                active_targets, _, _ = _research_run_state(opened, run_id)
                if active_targets:
                    research_targets_by_run[run_id] = active_targets
                continue
            if policy.include_scratch:
                if scratch.is_symlink():
                    errors.append(f"skip symlink: {scratch}")
                elif scratch.is_dir():
                    link = _find_symlink(scratch)
                    if link is not None:
                        errors.append(f"skip symlink: {link}")
                    else:
                        try:
                            newest = _newest_mtime(scratch)
                            items.append(PruneItem(
                                kind="ui_scratch",
                                path=str(scratch),
                                size_bytes=_tree_size(scratch),
                                age_secs=max(0.0, now - newest),
                                reason="ui_scratch",
                                run_id=run_id,
                            ))
                        except OSError as exc:
                            errors.append(f"stat failed: {scratch}: {exc}")
            promoted_targets_map, manifests, unpromoted_count = _research_run_state(opened, run_id)
            research_targets_by_run[run_id] = promoted_targets_map
            if unpromoted_count:
                unpromoted_research.append({
                    "run_id": run_id,
                    "count": unpromoted_count,
                    "hint": f"hflow research promote --from-run {run_id} --topic <slug>",
                })
            if policy.include_media:
                media.extend(_scan_media(
                    run_dir, run_id, keep_verdicts=policy.keep_verdicts, errors=errors,
                    promoted_sha256s=set(promoted_targets_map.keys()),
                    promoted_targets=promoted_targets_map,
                    manifests=manifests,
                    include_research_artifacts=policy.include_research_artifacts,
                ))
    if policy.include_research_artifacts:
        protected_dest_paths: set[Path] = set()
        protected_dest_inodes: set[tuple[int, int]] = set()
    else:
        protected_dest_paths, protected_dest_inodes = _collect_protected_research_destinations(
            opened, research_targets_by_run,
        )
    if protected_dest_paths or protected_dest_inodes:
        items = [
            it for it in items
            if it.kind != "ui_scratch"
            or not _overlaps_protected_research(Path(it.path), protected_dest_paths, protected_dest_inodes)
        ]
    if policy.include_media:
        if protected_dest_paths or protected_dest_inodes:
            media = [
                m_item for m_item in media
                if not _overlaps_protected_research(m_item.path, protected_dest_paths, protected_dest_inodes)
            ]
        items.extend(_select_media(media, policy, now))

    if policy.include_rule_evidence:
        evidence_roots = _dedupe_dirs([db_path.parent / "rule-evidence" for db_path in db_paths])
        ev_items = _scan_rule_evidence(
            evidence_roots,
            active_set=active_set,
            policy=policy,
            now=now,
            errors=errors,
        )
        if protected_dest_paths or protected_dest_inodes:
            ev_items = [
                it for it in ev_items
                if not _overlaps_protected_research(Path(it.path), protected_dest_paths, protected_dest_inodes)
            ]
        items.extend(ev_items)

    evolve_homes = tuple(dict.fromkeys(db.parent for db in db_paths)) if policy.include_evolve else ()
    for home in evolve_homes:
        evolve_items = _scan_evolve(home, policy=policy, now=now, errors=errors)
        if protected_dest_paths or protected_dest_inodes:
            evolve_items = [
                it for it in evolve_items
                if not _overlaps_protected_research(Path(it.path), protected_dest_paths, protected_dest_inodes)
            ]
        items.extend(evolve_items)

    protected: set[str] = set()
    for db_path in db_paths:
        for extra in _ledger_files(db_path):
            if _protected_path(extra):
                protected.add(str(extra))
    for runs_dir in runs_dirs:
        if _protected_path(runs_dir):
            protected.add(str(runs_dir))
        for run_id in active_ids:
            run_path = runs_dir / run_id
            if _protected_path(run_path):
                protected.add(str(run_path))
    for work in worktrees:
        if _protected_path(work):
            protected.add(str(work))
    for prot_research in protected_dest_paths:
        if _protected_path(prot_research):
            protected.add(str(prot_research))

    lock_db_paths: list[Path] = list(db_paths)
    injected_db = getattr(ledger, "db_path", None)
    if injected_db is not None:
        injected_p = Path(injected_db)
        if injected_p not in lock_db_paths:
            lock_db_paths.append(injected_p)
    live_delete_guard = (
        _make_research_delete_guard(lock_db_paths, opened, errors)
        if (apply and not policy.include_research_artifacts and opened is not None)
        else None
    )

    git_plans: list[Any] = []
    git_repos: list[str] = []
    if policy.include_tmp:
        tmp_result = cleanup_orphaned_tmp(
            tmp_dirs=policy.tmp_dirs,
            max_age_hours=policy.tmp_max_age_hours,
            dry_run=not apply,
            active_paths=protected,
            delete_guard=live_delete_guard,
        )
        errors.extend(str(item) for item in tmp_result.get("errors") or [])
        for raw in tmp_result.get("items") or []:
            if isinstance(raw, dict):
                items.append(PruneItem(
                    kind=str(raw.get("kind") or "tmp"),
                    path=str(raw.get("path") or ""),
                    size_bytes=int(raw.get("size_bytes") or 0),
                    age_secs=float(raw.get("age_secs") or 0.0),
                    reason=str(raw.get("reason") or "orphaned_tmp"),
                    run_id=str(raw.get("run_id") or ""),
                ))
        git_items, git_plans, git_repos = _plan_inactive_git_gc(
            opened,
            active_ids=active_set,
            protected=protected,
            errors=errors,
            tmp_dirs=policy.tmp_dirs,
            tmp_max_age_hours=policy.tmp_max_age_hours,
            now=now,
            protected_dest_paths=protected_dest_paths,
            protected_dest_inodes=protected_dest_inodes,
        )
        items.extend(git_items)

    if policy.include_terminals:
        # awaiting_closeout runs no longer have active coding-agent workers; only live running/paused
        # runs (with live or unknown coordinator) shield their worker terminals.
        terminal_shield: set[str] = set()
        if opened is not None and hasattr(opened, "list_runs"):
            try:
                try:
                    all_runs = opened.list_runs(limit=1_000_000)
                except TypeError:
                    all_runs = opened.list_runs()
            except Exception:
                all_runs = []
            for run in all_runs or []:
                if not isinstance(run, dict):
                    continue
                rid = str(run.get("run_id") or "").strip()
                st = str(run.get("status") or "").strip().lower()
                if rid and st in ("running", "paused") and rid in active_set:
                    terminal_shield.add(rid)
        term_items, term_errors = _scan_orphan_terminals(
            opened, terminal_shield, list_terminals_fn=list_terminals_fn,
        )
        errors.extend(term_errors)
        items.extend(term_items)

    batch_tids: set[str] = set()
    batch_blocked = False
    known_db_paths = {_path_key(path) for path in db_paths}
    remembered_foreign_dbs: set[str] = set()
    all_lister = list_all_terminals_fn
    if policy.include_finished_terminals or policy.include_all_finished_terminals:
        batch_tids, batch_blocked = _open_batch_terminal_ids(errors)
        # Tests that inject only the live lister must not fall through to host inventory.
        if all_lister is None and list_terminals_fn is not None:
            all_lister = list_terminals_fn

        def refresh_active() -> bool:
            return _reload_active_runs(
                opened,
                runs_dirs,
                active_set,
                active_ids,
                errors,
                awaiting_closeout_max_age_days=policy.awaiting_closeout_max_age_days,
            )

        fin_items, fin_errors = _scan_finished_terminals(
            opened,
            active_set,
            include_all=bool(policy.include_all_finished_terminals),
            list_all_terminals_fn=all_lister,
            now=now,
            protected_tids=batch_tids,
            ownership_blocked=batch_blocked,
            known_db_paths=known_db_paths,
            active_ids=active_ids,
            refresh_active=refresh_active,
            remembered_foreign_dbs=remembered_foreign_dbs,
        )
        errors.extend(fin_errors)
        items.extend(fin_items)

    deleted = 0
    reconciled_runs: list[str] = []
    if apply:
        deleted, reclaimed, apply_errors = _apply_run_items(
            items, evolve_homes=evolve_homes, policy=policy,
            research_digests={
                str(item.path): item.research_sha256 for item in media
                if item.research_kind in _research_kinds()
            },
            research_destinations={
                str(item.path): list(research_targets_by_run.get(item.run_id, {}).get(item.research_sha256, ()))
                for item in media
                if item.research_kind in _research_kinds()
            },
            protected_dest_paths=protected_dest_paths,
            protected_dest_inodes=protected_dest_inodes,
            delete_guard=live_delete_guard,
        )
        errors.extend(apply_errors)
        tmp_items = [item for item in items if item.kind == "tmp"]
        deleted += len(tmp_items)
        reclaimed += sum(max(0, item.size_bytes) for item in tmp_items)
        raw_closer = close_terminal_fn or _default_close_terminal
        closed_ids: set[str] = set()

        def close_once(tid: str) -> bool:
            if tid in closed_ids:
                return True
            closed_now = raw_closer(tid)
            if closed_now is False:
                return False
            closed_ids.add(tid)
            return True

        failed_terminal_runs: set[str] = set()
        for item in items:
            if item.kind != "orphan_terminal":
                continue
            try:
                closed = close_once(item.path)
            except Exception as exc:
                errors.append(f"close orphan terminal failed: {item.path}: {exc}")
                if item.run_id:
                    failed_terminal_runs.add(item.run_id)
                continue
            if closed is False:
                errors.append(f"close orphan terminal failed: {item.path}")
                if item.run_id:
                    failed_terminal_runs.add(item.run_id)
            else:
                deleted += 1
        reconciled_runs = _reconcile_dead_coordinator_runs(
            opened=opened,
            writable=ledger,
            db_paths=db_paths,
            runs_dirs=runs_dirs,
            close_terminals=bool(policy.include_terminals),
            close_terminal_fn=close_once,
            list_terminals_fn=list_terminals_fn,
            errors=errors,
            failed_terminal_runs=failed_terminal_runs,
        )
        safe_git_plans = [
            plan for plan in git_plans
            if not (getattr(plan, "run_id", "") and getattr(plan, "run_id", "") in failed_terminal_runs)
        ]
        deleted += _apply_git_gc(
            safe_git_plans,
            git_repos,
            errors,
            opened=opened,
            include_research_artifacts=bool(policy.include_research_artifacts),
            db_paths=lock_db_paths,
        )
        finished_items = [item for item in items if item.kind == "finished_terminal"]
        if finished_items:
            remover = rm_terminal_fn or _default_rm_terminal
            # Re-verify ownership immediately before EACH individual removal so a run becoming
            # active between removals (or in a newly-created ledger) is never stripped of its terminal.
            for item in finished_items:
                if not _reload_active_runs(
                    opened,
                    runs_dirs,
                    active_set,
                    active_ids,
                    errors,
                    awaiting_closeout_max_age_days=policy.awaiting_closeout_max_age_days,
                ):
                    errors.append("finished terminal ownership recheck failed")
                    break
                fresh_batches, batch_blocked_now = _open_batch_terminal_ids(errors)
                if batch_blocked_now:
                    break
                still_items, still_errors = _scan_finished_terminals(
                    opened,
                    active_set,
                    include_all=bool(policy.include_all_finished_terminals),
                    list_all_terminals_fn=all_lister,
                    now=time.time(),
                    protected_tids=fresh_batches,
                    ownership_blocked=False,
                    known_db_paths=known_db_paths,
                    active_ids=active_ids,
                    refresh_active=refresh_active,
                    remembered_foreign_dbs=remembered_foreign_dbs,
                )
                errors.extend(still_errors)
                fatal = [
                    err for err in still_errors
                    if err.startswith((
                        "list terminals failed",
                        "ledger list_runs failed",
                        "finished terminal ownership recheck failed",
                    ))
                ]
                if fatal:
                    break
                if item.path not in {cand.path for cand in still_items}:
                    errors.append(f"skip active finished terminal: {item.path}")
                    continue
                try:
                    removed = remover(item.path)
                except Exception as exc:
                    errors.append(f"remove finished terminal failed: {item.path}: {exc}")
                    continue
                if removed is False:
                    errors.append(f"remove finished terminal failed: {item.path}")
                else:
                    deleted += 1
    else:
        reclaimed = sum(max(0, item.size_bytes) for item in items)

    stale_deliveries, reaped_delivery_ids, delivery_errors = _collect_stale_deliveries(
        db_paths,
        injected=ledger,
        apply=apply,
    )
    errors.extend(delivery_errors)

    return PruneReport(
        dry_run=not apply,
        ok=not _failure(errors),
        items=items,
        reclaimed_bytes=reclaimed,
        deleted_count=deleted if apply else 0,
        skipped_active_runs=active_ids,
        errors=errors,
        summary="prune apply" if apply else "prune dry-run",
        stale_deliveries=stale_deliveries,
        reaped_delivery_ids=reaped_delivery_ids,
        reconciled_runs=reconciled_runs,
        unpromoted_research=unpromoted_research,
    )


def plan_prune(
    policy: PrunePolicy | None = None,
    *,
    ledger: Any = None,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    list_all_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    rm_terminal_fn: Callable[[str], bool] | None = None,
) -> PruneReport:
    """Plan artifact, retro, evolve backup, temp and terminal cleanup.

    Nothing is deleted. Stale ``judging`` deliveries are listed and left unchanged.
    ``rm_terminal_fn`` is accepted for parity with ``run_prune`` and is not called.
    """
    chosen = policy if isinstance(policy, PrunePolicy) else PrunePolicy()
    report = _collect(
        chosen,
        ledger=ledger,
        apply=False,
        list_terminals_fn=list_terminals_fn,
        list_all_terminals_fn=list_all_terminals_fn,
        rm_terminal_fn=rm_terminal_fn,
    )
    report.dry_run = True
    report.deleted_count = 0
    report.reclaimed_bytes = sum(max(0, item.size_bytes) for item in report.items)
    if report.summary != "prune blocked":
        report.summary = "prune plan"
    return report


def run_prune(
    policy: PrunePolicy | None = None,
    *,
    ledger: Any = None,
    apply: bool = False,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    close_terminal_fn: Callable[[str], bool] | None = None,
    list_all_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    rm_terminal_fn: Callable[[str], bool] | None = None,
) -> PruneReport:
    """Execute ``plan_prune``. Only ``apply=True`` deletes files, closes orphan terminals, removes finished terminals, or reaps.

    Finished terminals are removed with ``hc rm`` (or ``rm_terminal_fn``), never
    ``hc kill`` or pane close. Reaping marks stale ``judging`` deliveries
    ``failed``. It does not delete delivery rows or verdicts.
    ``PrunePolicy.dry_run`` is retained for callers, but a false value does not
    delete or reap on its own. The default ``apply=False`` is always a dry run.
    """
    chosen = policy if isinstance(policy, PrunePolicy) else PrunePolicy()
    deleting = bool(apply)
    report = _collect(
        chosen,
        ledger=ledger,
        apply=deleting,
        list_terminals_fn=list_terminals_fn,
        close_terminal_fn=close_terminal_fn,
        list_all_terminals_fn=list_all_terminals_fn,
        rm_terminal_fn=rm_terminal_fn,
    )
    if report.summary == "prune blocked":
        report.dry_run = True
        report.deleted_count = 0
        report.reclaimed_bytes = 0
        return report
    report.dry_run = not deleting
    report.summary = "prune apply" if deleting else "prune dry-run"
    if not deleting:
        report.deleted_count = 0
        report.reclaimed_bytes = sum(max(0, item.size_bytes) for item in report.items)
        report.reaped_delivery_ids = []
    return report


def format_prune_report(report: PruneReport) -> str:
    """Human-readable prune plan. Stale judging lines appear only when the list is non-empty."""
    total_mb = report.reclaimed_bytes / (1024 * 1024)
    mode = "dry-run" if report.dry_run else "apply"
    lines = [f"PRUNE [{mode}] {len(report.items)} item(s) to reclaim, {total_mb:.2f} MB"]
    for item in report.items:
        if item.kind == "orphan_terminal":
            lines.append(f"  {item.kind:<16} {item.path}  (run={item.run_id})")
        elif item.kind == "finished_terminal":
            detail = f"  {item.reason}" if item.reason else ""
            run = f"  (run={item.run_id})" if item.run_id else ""
            lines.append(f"  {item.kind:<18} {item.path}{detail}{run}")
        elif item.kind == "git_worktree":
            owner = f"run={item.run_id}" if item.run_id else "untracked"
            lines.append(
                f"  {item.kind:<16} {item.path}  ({owner}, {item.reason})"
            )
        else:
            lines.append(f"  {item.kind:<16} {item.size_bytes / (1024 * 1024):8.2f} MB  {item.path}")
    if report.stale_deliveries:
        lines.append(f"stale judging deliveries: {len(report.stale_deliveries)}")
        for row in report.stale_deliveries:
            if not isinstance(row, dict):
                continue
            lines.append(
                "  stale_delivery   "
                f"{row.get('delivery_id') or ''}  "
                f"run={row.get('run_id') or ''}  "
                f"repo={row.get('repo_path') or ''}  "
                f"age={row.get('age_secs')}s  "
                f"updated={row.get('updated_at') or ''}"
            )
        if report.reaped_delivery_ids:
            lines.append("reaped deliveries: " + ", ".join(report.reaped_delivery_ids))
    if report.skipped_active_runs:
        lines.append("skipped active runs: " + ", ".join(report.skipped_active_runs))
    for advisory in report.unpromoted_research:
        lines.append(
            f"unpromoted_research: {advisory.get('run_id', '')} ({advisory.get('count', 0)}); "
            f"hint: {advisory.get('hint', '')}"
        )
    if report.reconciled_runs:
        lines.append("reconciled dead runs: " + ", ".join(report.reconciled_runs))
    if report.errors:
        lines.extend(f"  error: {err}" for err in report.errors)
    return "\n".join(lines)
