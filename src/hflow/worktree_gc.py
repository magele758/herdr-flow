"""Shared git worktree/branch GC, coordinator liveness, dead-run reconciliation, v3 stop, and SIGKILL watchdog.

Wave 0 contract module — all signatures below are frozen for Wave 2 shards.
Pure Python 3.10+ stdlib only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import errno
import inspect
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import time
from typing import Any, Callable, Iterator

try:
    import fcntl
except ImportError:  # Non-POSIX platforms fall back to PID records.
    fcntl = None

MANAGED_BRANCH_PREFIXES: tuple[str, ...] = ("hf-", "opc/")
DEFAULT_LIVENESS_GRACE_SECS: float = 900.0
WATCHDOG_INTERNAL_FLAG: str = "__hflow_watchdog"


@dataclass
class WorktreeRemoveResult:
    removed: bool
    blocked: bool = False
    reason: str = ""
    error: str = ""
    stderr: str = ""
    returncode: int | None = None
    pruned: bool = False
    already_absent: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class WorktreeGcPlan:
    repo_path: str
    worktree_path: str
    branch: str = ""
    run_id: str = ""
    action: str = "keep"  # "remove" | "keep" | "prune_stale"
    reason: str = ""
    unique_commits: list[str] = field(default_factory=list)
    dirty: bool = False
    discard_unmerged: bool = False
    _git_refs: tuple[str, str] = field(default=("main", ""), init=False, repr=False, compare=False)
    _research_paths: list[str] = field(default_factory=list, init=False, repr=False, compare=False)
    _research_dir: str = field(default="", init=False, repr=False, compare=False)
    _explicit_research_dir: str = field(default="", init=False, repr=False, compare=False)
    _spec_policy: Any = field(default=None, init=False, repr=False, compare=False)
    _active_paths: tuple[str, ...] = field(default=(), init=False, repr=False, compare=False)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        del data["_git_refs"]
        del data["_research_paths"]
        del data["_research_dir"]
        del data["_explicit_research_dir"]
        del data["_spec_policy"]
        del data["_active_paths"]
        return data


@dataclass
class WorktreeGcReport:
    dry_run: bool = True
    ok: bool = True
    plans: list[WorktreeGcPlan] = field(default_factory=list)
    removed_worktrees: list[str] = field(default_factory=list)
    removed_branches: list[str] = field(default_factory=list)
    pruned_registrations: list[str] = field(default_factory=list)
    kept_paths: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "dry_run": self.dry_run,
            "ok": self.ok,
            "plans": [plan.to_dict() for plan in self.plans],
            "removed_worktrees": list(self.removed_worktrees),
            "removed_branches": list(self.removed_branches),
            "pruned_registrations": list(self.pruned_registrations),
            "kept_paths": list(self.kept_paths),
            "errors": list(self.errors),
        }


@dataclass
class StopRunReport:
    run_id: str
    dry_run: bool = True
    ok: bool = True
    previous_status: str = ""
    new_status: str = ""
    coordinator_liveness: str = "unknown"
    coordinator_pid: int = 0
    signalled_coordinator: bool = False
    closed_terminals: list[str] = field(default_factory=list)
    planned_terminals: list[str] = field(default_factory=list)
    git_gc: WorktreeGcReport = field(default_factory=WorktreeGcReport)
    errors: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dry_run": self.dry_run,
            "ok": self.ok,
            "previous_status": self.previous_status,
            "new_status": self.new_status,
            "coordinator_liveness": self.coordinator_liveness,
            "coordinator_pid": self.coordinator_pid,
            "signalled_coordinator": self.signalled_coordinator,
            "closed_terminals": list(self.closed_terminals),
            "planned_terminals": list(self.planned_terminals),
            "git_gc": self.git_gc.to_dict(),
            "errors": list(self.errors),
            "notes": list(self.notes),
            "reason": self.reason,
        }


def _safe_path(path: Path) -> bool:
    return path.is_absolute() and ".." not in path.parts and not any(
        part.is_symlink() for part in (path, *path.parents)
    )


def _coordinator_dir(path: Path | str) -> Path:
    path = Path(path).absolute()
    # Normalize configured ancestry such as macOS /var, while rejecting
    # symlinks in the run entry or its containing runs root.
    if not path.is_symlink() and not path.parent.is_symlink() and ".." not in path.parts:
        return path.resolve()
    return path


def _open_regular(path: Path, flags: int) -> int:
    fd = os.open(path, flags | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0), 0o600)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise OSError(f"Not a regular file: {path}")
    return fd


def _take_lock(path: Path, *, create: bool = False) -> int:
    fd = _open_regular(path, os.O_RDWR | os.O_CREAT if create else os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not os.path.samestat(os.fstat(fd), path.lstat()):
            raise BlockingIOError(errno.EAGAIN, "Coordinator lock was replaced", path)
    except BaseException:
        os.close(fd)
        raise
    return fd


def acquire_coordinator_lock(run_dir: Path | str) -> Any:
    """Acquire a non-blocking advisory lock on ``<run_dir>/coordinator.lock``."""
    directory = _coordinator_dir(run_dir)
    if fcntl is None or not _safe_path(directory):
        return None
    try:
        directory.mkdir(parents=True, exist_ok=True)
        return _take_lock(directory / "coordinator.lock", create=True)
    except OSError:
        return None


def release_coordinator_lock(lock_handle: Any, run_dir: Path | str | None = None) -> None:
    """Release an acquired coordinator lock handle."""
    if lock_handle is None:
        return
    try:
        if run_dir is not None:
            path = _coordinator_dir(run_dir) / "coordinator.lock"
            if _safe_path(path) and os.path.samestat(path.lstat(), os.fstat(lock_handle)):
                path.unlink()
    except OSError:
        pass
    finally:
        os.close(lock_handle)


def _run_directories(runs_dirs: list[Path], run_id: str) -> list[Path]:
    if not run_id or run_id in (".", "..") or any(c in run_id for c in "/\\\0"):
        return []
    return list(dict.fromkeys(_coordinator_dir(Path(root) / run_id) for root in runs_dirs))


def _pid_file(path: Path, run_id: str) -> int:
    try:
        with os.fdopen(_open_regular(path, os.O_RDONLY), encoding="utf-8") as handle:
            raw = json.load(handle)
        if isinstance(raw, dict):
            if raw.get("run_id") not in (None, "", run_id):
                return 0
            raw = raw.get("pid")
        return int(raw) if type(raw) in (int, str) and 0 < int(raw) <= 2**31 - 1 else 0
    except (OSError, ValueError, TypeError):
        return 0


def _pid_liveness(pid: int) -> str:
    if not pid or os.name != "posix":
        return "unknown"
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return "dead"
    except PermissionError:
        return "live"
    except OSError:
        return "unknown"
    return "live"


def _lock_liveness(lock: Path) -> str:
    if fcntl is None or lock.is_symlink() or not lock.is_file():
        return ""
    try:
        handle = _take_lock(lock)
    except FileNotFoundError:
        return ""
    except OSError as exc:
        return "live" if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN) else "unknown"
    release_coordinator_lock(handle)
    return "dead"


def _directory_liveness(directory: Path, run_id: str) -> str:
    if not _safe_path(directory):
        return "unknown"
    lock = directory / "coordinator.lock"
    lock_state = _lock_liveness(lock)
    if lock_state:
        return lock_state
    pid_path = directory / "coordinator.pid"
    if os.path.lexists(pid_path):
        return _pid_liveness(_pid_file(pid_path, run_id))
    return "unknown" if os.path.lexists(lock) else ""


def coordinator_liveness(
    runs_dirs: list[Path],
    run_id: str,
    *,
    updated_at: str = "",
    now: float | None = None,
    grace_secs: float = DEFAULT_LIVENESS_GRACE_SECS,
) -> str:
    """Return ``'live'``, ``'dead'``, or ``'unknown'`` for a run's coordinator."""
    states = {_directory_liveness(path, run_id) for path in _run_directories(runs_dirs, run_id)}
    for state in ("live", "unknown", "dead"):
        if state in states:
            return state
    try:
        updated = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
        if updated.tzinfo is None:
            updated = updated.replace(tzinfo=timezone.utc)
        age = (time.time() if now is None else now) - updated.timestamp()
    except (AttributeError, ValueError, OverflowError, OSError):
        return "unknown"
    return "dead" if age > grace_secs else "unknown"


@dataclass(frozen=True)
class _Registration:
    path: Path
    branch: str
    locked: bool
    prunable: bool


def _git(repo: Path, *args: str, timeout: float | None = 30.0) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_NAMESPACE", "GIT_PREFIX"):
        env.pop(name, None)
    env.update(GIT_OPTIONAL_LOCKS="0", LC_ALL="C")
    try:
        return subprocess.run(
            ["git", "-C", str(repo), *args], capture_output=True, text=True,
            errors="surrogateescape", stdin=subprocess.DEVNULL, timeout=timeout, env=env,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return subprocess.CompletedProcess(args, 1, "", str(exc))


_DEFAULT_GIT = _git


def _call_git(repo: Path, *args: str, timeout: float | None = 60.0) -> subprocess.CompletedProcess[str]:
    if _git is _DEFAULT_GIT:
        return _DEFAULT_GIT(repo, *args, timeout=timeout)
    target = getattr(_git, "side_effect", None)
    if not callable(target):
        wraps = getattr(_git, "_mock_wraps", None)
        target = wraps if callable(wraps) else None
    check_fn = target if target is not None else _git
    try:
        sig = inspect.signature(check_fn)
        accepts_timeout = (
            "timeout" in sig.parameters
            or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        )
    except (TypeError, ValueError):
        accepts_timeout = False
    if accepts_timeout and timeout is not None:
        return _git(repo, *args, timeout=timeout)
    return _git(repo, *args)


def _coerce_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="surrogateescape")
    if isinstance(value, str):
        return value
    return str(value)


def _normalize_cmd_result(raw: Any) -> tuple[int, str, str]:
    if raw is None:
        return 0, "", ""
    if isinstance(raw, str):
        return 0, raw, ""
    if isinstance(raw, bytes):
        return 0, raw.decode("utf-8", errors="surrogateescape"), ""
    if hasattr(raw, "returncode"):
        rc_val = getattr(raw, "returncode", None)
        if isinstance(rc_val, int) and not isinstance(rc_val, bool):
            rc = rc_val
        elif rc_val is None:
            rc = 0
        else:
            try:
                rc = int(rc_val)
            except (TypeError, ValueError):
                rc = 1
        return rc, _coerce_text(getattr(raw, "stdout", "")), _coerce_text(getattr(raw, "stderr", ""))
    return 0, str(raw), ""


def _exec_git_cmd(
    repo_path: Path,
    git_args: list[str],
    *,
    run_cmd: Callable[[list[str]], Any] | None,
    timeout: float | None,
) -> tuple[int, str, str]:
    if run_cmd is not None:
        argv = ["git", *git_args]
        try:
            raw = run_cmd(argv)
        except subprocess.CalledProcessError as exc:
            return (
                int(exc.returncode) if exc.returncode else 1,
                _coerce_text(exc.stdout),
                _coerce_text(exc.stderr) or str(exc),
            )
        except subprocess.TimeoutExpired as exc:
            return (
                124,
                _coerce_text(exc.stdout),
                _coerce_text(exc.stderr) or str(exc),
            )
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            return 1, "", str(exc)
        return _normalize_cmd_result(raw)
    try:
        res = _call_git(repo_path, *git_args, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        return (
            124,
            _coerce_text(exc.stdout),
            _coerce_text(exc.stderr) or str(exc),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return 1, "", str(exc)
    return _normalize_cmd_result(res)


def _is_repo_or_ancestor(repo_abs: Path, target_abs: Path) -> bool:
    """Return True if ``target_abs`` (following symlinks) equals or contains ``repo_abs``."""
    try:
        repo_res = repo_abs.resolve(strict=False)
        target_res = target_abs.resolve(strict=False)
    except (OSError, RuntimeError):
        return False
    if repo_res.is_relative_to(target_res):
        return True
    if sys.platform in ("darwin", "win32"):
        r_parts = tuple(part.casefold() for part in repo_res.parts)
        t_parts = tuple(part.casefold() for part in target_res.parts)
        if t_parts and len(t_parts) <= len(r_parts) and r_parts[:len(t_parts)] == t_parts:
            return True
    try:
        tst = os.lstat(target_res)
        if not stat.S_ISLNK(tst.st_mode) and (tst.st_dev, tst.st_ino) in _ancestor_inodes(repo_res):
            return True
    except OSError:
        pass
    return False


def _parse_porcelain_worktree_paths(stdout: str) -> list[str]:
    tokens = stdout.split("\0") if "\0" in stdout else stdout.splitlines()
    return [token[len("worktree "):] for token in tokens if token.startswith("worktree ")]


def _matches_worktree_entry(reg_str: str, wt_abs: Path, wt_resolved: Path | None) -> bool:
    if reg_str == str(wt_abs):
        return True
    reg_path = Path(reg_str)
    if reg_path == wt_abs:
        return True
    if wt_resolved is not None and not reg_path.is_symlink():
        try:
            reg_res = reg_path.expanduser().resolve(strict=False)
        except (OSError, RuntimeError):
            return False
        if reg_res == wt_resolved:
            return True
        if sys.platform in ("darwin", "win32"):
            if tuple(p.casefold() for p in reg_res.parts) == tuple(p.casefold() for p in wt_resolved.parts):
                return True
    return False


def _is_worktree_registered(stdout: str, wt_abs: Path) -> tuple[bool, bool]:
    """Return ``(is_registered, is_main_worktree)`` from ``git worktree list --porcelain -z``."""
    entries = _parse_porcelain_worktree_paths(stdout)
    if not entries:
        return False, False
    wt_resolved: Path | None = None
    if not wt_abs.is_symlink():
        try:
            wt_resolved = wt_abs.expanduser().resolve(strict=False)
        except (OSError, RuntimeError):
            wt_resolved = None
    main_abs = Path(entries[0]).expanduser().absolute()
    first_is_main = len(entries) >= 2
    if not first_is_main:
        try:
            first_is_main = (not main_abs.is_symlink()) and (main_abs / ".git").is_dir()
        except OSError:
            first_is_main = False
    if first_is_main and _is_repo_or_ancestor(main_abs, wt_abs):
        return True, True
    start_idx = 1 if first_is_main else 0
    for reg_str in entries[start_idx:]:
        if _matches_worktree_entry(reg_str, wt_abs, wt_resolved):
            return True, False
    return False, False


def _check_extra_active_paths(
    repo_abs: Path,
    wt_abs: Path,
    extra_paths: Sequence[str] | None,
) -> WorktreeRemoveResult | None:
    if extra_paths is None:
        return WorktreeRemoveResult(
            removed=False,
            blocked=True,
            reason="unable_to_reload_protected_paths",
            error=f"{wt_abs}: unable to reload live protected paths before worktree removal",
        )
    if extra_paths:
        resolved_list: list[Path] = []
        for raw_p in extra_paths:
            if not str(raw_p):
                continue
            try:
                resolved_list.append(_tree_path(repo_abs, str(raw_p)).resolve())
            except (OSError, RuntimeError) as exc:
                return WorktreeRemoveResult(
                    removed=False,
                    blocked=True,
                    reason="unable_to_reload_protected_paths",
                    error=f"{wt_abs}: unable to reload live protected paths before worktree removal ({exc})",
                )
        if any(_overlaps(wt_abs, protected) for protected in resolved_list):
            return WorktreeRemoveResult(
                removed=False,
                blocked=True,
                reason="active_path",
                error=f"{wt_abs}: worktree gained protected path before removal (active_path)",
            )
    return None


def _can_rmtree_worktree(wt_abs: Path) -> bool:
    if wt_abs.is_symlink() or not wt_abs.is_dir():
        return False
    # Never rmtree a main git checkout (linked worktrees have a .git file, not a .git dir).
    git_entry = wt_abs / ".git"
    try:
        if not git_entry.is_symlink() and git_entry.is_dir():
            return False
    except OSError:
        return False
    return True


def safe_remove_worktree(
    repo: Path | str,
    worktree: Path | str,
    *,
    force: bool = True,
    ledger: Any = None,
    db_paths: Sequence[Path] | None = None,
    skip_promoted_guard: bool = False,
    remove_guard: Callable[[Path], Any] | None = None,
    extra_active_paths_fn: Callable[[], Sequence[str] | None] | None = None,
    check_registered: bool = False,
    prune_after: bool = False,
    cleanup_empty_parent: bool = False,
    rmtree_fallback: bool = False,
    delete_branch: str = "",
    run_cmd: Callable[[list[str]], Any] | None = None,
    timeout: float | None = 60.0,
) -> WorktreeRemoveResult:
    """Unified fail-closed worktree removal primitive holding promoted-research or custom lock.

    When ``remove_guard`` is supplied, enters ``remove_guard(wt_path)`` and validates the
    yielded protected paths inside the lock before executing ``git worktree remove``.
    Otherwise, unless ``skip_promoted_guard=True``, acquires
    ``prune.guarded_worktree_remove_lock(wt_path, ledger=ledger, db_paths=db_paths)``
    and fails closed on overlap or ``OSError``.
    """
    repo_path = Path(repo).expanduser()
    repo_abs = repo_path.absolute()
    wt_exp = Path(worktree).expanduser()
    wt_abs = wt_exp if wt_exp.is_absolute() else repo_abs / wt_exp
    if _is_repo_or_ancestor(repo_abs, wt_abs):
        return WorktreeRemoveResult(
            removed=False,
            blocked=True,
            reason="main_worktree",
            error=f"{wt_abs}: refusing to remove repository root or ancestor",
        )

    use_custom_guard = callable(remove_guard)
    use_promoted_guard = (not skip_promoted_guard) and (not use_custom_guard)
    try:
        if use_custom_guard:
            guard_cm = remove_guard(wt_abs)
        elif use_promoted_guard:
            from . import prune as _prune_mod

            guard_cm = _prune_mod.guarded_worktree_remove_lock(
                wt_abs, ledger=ledger, db_paths=db_paths,
            )
        else:
            guard_cm = nullcontext(None)
        guarded_val = guard_cm.__enter__()
    except OSError as exc:
        return WorktreeRemoveResult(
            removed=False,
            blocked=True,
            reason="promoted_research_check_failed",
            error=str(exc),
        )

    exc_info: tuple[Any, Any, Any] = (None, None, None)
    try:
        if use_custom_guard:
            blocked_res = _check_extra_active_paths(repo_abs, wt_abs, guarded_val)
            if blocked_res is not None:
                return blocked_res
        elif use_promoted_guard:
            allowed_rm, block_reason = guarded_val
            if not allowed_rm:
                return WorktreeRemoveResult(
                    removed=False,
                    blocked=True,
                    reason=str(block_reason or ""),
                )
            if callable(extra_active_paths_fn):
                try:
                    extra_vals = extra_active_paths_fn()
                except OSError:
                    extra_vals = None
                blocked_res = _check_extra_active_paths(repo_abs, wt_abs, extra_vals)
                if blocked_res is not None:
                    return blocked_res
        elif callable(extra_active_paths_fn):
            try:
                extra_vals = extra_active_paths_fn()
            except OSError:
                extra_vals = None
            blocked_res = _check_extra_active_paths(repo_abs, wt_abs, extra_vals)
            if blocked_res is not None:
                return blocked_res

        already_absent = False
        removed = False
        rm_rc: int | None = None
        rm_stderr = ""
        rm_error = ""
        if check_registered:
            list_rc, list_out, list_err = _exec_git_cmd(
                repo_abs,
                ["worktree", "list", "--porcelain", "-z"],
                run_cmd=run_cmd,
                timeout=timeout,
            )
            if list_rc != 0:
                err_detail = (list_err or list_out).strip() or "git worktree list failed"
                return WorktreeRemoveResult(
                    removed=False,
                    blocked=False,
                    reason="worktree_list_failed",
                    error=f"{wt_abs}: {err_detail}",
                    stderr=list_err,
                    returncode=list_rc,
                )
            is_reg, is_main = _is_worktree_registered(list_out, wt_abs)
            if is_main:
                return WorktreeRemoveResult(
                    removed=False,
                    blocked=True,
                    reason="main_worktree",
                    error=f"{wt_abs}: refusing to remove main worktree",
                )
            if not is_reg:
                if rmtree_fallback and force and (wt_abs.is_symlink() or wt_abs.exists()):
                    if not _can_rmtree_worktree(wt_abs):
                        is_git_dir = False
                        try:
                            is_git_dir = (not wt_abs.is_symlink()) and (wt_abs / ".git").is_dir()
                        except OSError:
                            is_git_dir = False
                        return WorktreeRemoveResult(
                            removed=False,
                            blocked=True,
                            reason="main_worktree" if is_git_dir else "unsafe_rmtree_target",
                            error=f"{wt_abs}: refusing rmtree fallback on unsafe target",
                        )
                    shutil.rmtree(wt_abs, ignore_errors=True)
                    removed = not wt_abs.exists()
                    if not removed:
                        return WorktreeRemoveResult(
                            removed=False,
                            blocked=False,
                            reason="rmtree_fallback_failed",
                            error=f"{wt_abs}: failed to remove unregistered directory",
                        )
                else:
                    already_absent = True
                    removed = True

        if not removed:
            rm_args = ["worktree", "remove", *(["--force"] if force else []), "--", str(wt_abs)]
            rm_rc, rm_out, rm_stderr = _exec_git_cmd(
                repo_abs,
                rm_args,
                run_cmd=run_cmd,
                timeout=timeout,
            )
            if rm_rc == 0:
                removed = True
            elif "main working tree" in (rm_stderr or rm_out).lower():
                return WorktreeRemoveResult(
                    removed=False,
                    blocked=True,
                    reason="main_worktree",
                    error=f"{wt_abs}: {(rm_stderr or rm_out).strip()}",
                    stderr=rm_stderr,
                    returncode=rm_rc,
                )
            elif rmtree_fallback and force and _can_rmtree_worktree(wt_abs):
                shutil.rmtree(wt_abs, ignore_errors=True)
                removed = not wt_abs.exists()
                if not removed:
                    err_detail = (rm_stderr or rm_out).strip() or "git worktree remove failed"
                    rm_error = f"{wt_abs}: {err_detail}"
            else:
                err_detail = (rm_stderr or rm_out).strip() or "git worktree remove failed"
                rm_error = f"{wt_abs}: {err_detail}"

        if not removed:
            return WorktreeRemoveResult(
                removed=False,
                blocked=False,
                reason="git_worktree_remove_failed",
                error=rm_error,
                stderr=rm_stderr,
                returncode=rm_rc,
                pruned=False,
                already_absent=False,
            )

        if cleanup_empty_parent:
            _worktree_parent_cleanup(wt_abs)

        post_errors: list[str] = []
        post_stderr = ""
        pruned = False
        if prune_after:
            prune_rc, prune_out, prune_err = _exec_git_cmd(
                repo_abs,
                ["worktree", "prune"],
                run_cmd=run_cmd,
                timeout=timeout,
            )
            if prune_rc == 0:
                pruned = True
            else:
                prune_detail = (prune_err or prune_out).strip() or "git worktree prune failed"
                post_errors.append(f"git worktree prune: {prune_detail}")
                if prune_err:
                    post_stderr = prune_err

        if delete_branch:
            del_rc, del_out, del_err = _exec_git_cmd(
                repo_abs,
                ["branch", "-D", "--", delete_branch],
                run_cmd=run_cmd,
                timeout=timeout,
            )
            if del_rc != 0:
                del_detail = (del_err or del_out).strip() or f"git branch -D {delete_branch} failed"
                post_errors.append(f"{delete_branch}: {del_detail}")
                if del_err:
                    post_stderr = f"{post_stderr}\n{del_err}".strip() if post_stderr else del_err

        final_error = "; ".join(post_errors)
        final_stderr = post_stderr if post_stderr else rm_stderr
        return WorktreeRemoveResult(
            removed=True,
            blocked=False,
            reason="",
            error=final_error,
            stderr=final_stderr,
            returncode=rm_rc,
            pruned=pruned,
            already_absent=already_absent,
        )
    except BaseException:
        exc_info = sys.exc_info()
        raise
    finally:
        guard_cm.__exit__(*exc_info)


def _registrations(repo: Path) -> list[_Registration]:
    result = _git(repo, "worktree", "list", "--porcelain", "-z")
    if result.returncode:
        raise OSError(result.stderr.strip() or f"Cannot list worktrees: {repo}")
    registrations = []
    for record in result.stdout.split("\0\0"):
        fields = dict(line.partition(" ")[::2] for line in record.split("\0") if line)
        if "worktree" in fields:
            registrations.append(_Registration(
                Path(fields["worktree"]), fields.get("branch", "").removeprefix("refs/heads/"),
                "locked" in fields, "prunable" in fields,
            ))
    return registrations


def _managed(branch: str) -> bool:
    return branch.startswith(MANAGED_BRANCH_PREFIXES)


def _tree_path(repo: Path, value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else repo / path


def _ancestor_inodes(path: Path) -> set[tuple[int, int]]:
    inodes: set[tuple[int, int]] = set()
    cur = path
    while cur != Path(cur.anchor):
        try:
            st = os.lstat(cur)
            if not stat.S_ISLNK(st.st_mode):
                inodes.add((st.st_dev, st.st_ino))
        except OSError:
            pass
        if cur.parent == cur:
            break
        cur = cur.parent
    return inodes


def _overlaps(path: Path, other: Path) -> bool:
    if path.is_relative_to(other) or other.is_relative_to(path):
        return True
    try:
        p_res = path.expanduser().resolve(strict=False)
    except OSError:
        p_res = path
    try:
        o_res = other.expanduser().resolve(strict=False)
    except OSError:
        o_res = other
    if p_res.is_relative_to(o_res) or o_res.is_relative_to(p_res):
        return True
    if sys.platform in ("darwin", "win32"):
        p_parts = tuple(part.casefold() for part in p_res.parts)
        o_parts = tuple(part.casefold() for part in o_res.parts)
        n = min(len(p_parts), len(o_parts))
        if n > 0 and p_parts[:n] == o_parts[:n]:
            return True
    try:
        pst = os.lstat(p_res)
        if not stat.S_ISLNK(pst.st_mode) and (pst.st_dev, pst.st_ino) in _ancestor_inodes(o_res):
            return True
    except OSError:
        pass
    try:
        ost = os.lstat(o_res)
        if not stat.S_ISLNK(ost.st_mode) and (ost.st_dev, ost.st_ino) in _ancestor_inodes(p_res):
            return True
    except OSError:
        pass
    return False


def _git_oid(repo: Path, ref: str) -> str:
    if not ref:
        return ""
    result = _git(repo, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
    return result.stdout.strip() if result.returncode == 0 else ""


def _git_target(repo: Path, target: str) -> tuple[str, str]:
    local_ref = f"refs/heads/{target}" if not target.startswith("refs/") else target
    if local_ref.startswith("refs/heads/"):
        oid = _git_oid(repo, local_ref)
        if oid:
            return local_ref, oid
    return target, _git_oid(repo, target)


def _unique_commits(repo: Path, branch: str, target_oid: str, base_oid: str) -> list[str] | None:
    if target_oid:
        merged = _git(repo, "merge-base", "--is-ancestor", branch, target_oid).returncode
        if merged == 0:
            return []
        if merged != 1:
            return None
    excluded = list(dict.fromkeys(oid for oid in (target_oid, base_oid) if oid))
    if not excluded:
        return None
    commits = _git(repo, "rev-list", branch, "--not", *excluded)
    return commits.stdout.splitlines() if commits.returncode == 0 else None


def _worktree_parent_cleanup(path: Path) -> None:
    parent = path.parent
    if parent.is_symlink() or path.is_symlink() or ".." in parent.parts:
        return
    candidate = parent
    if not _safe_path(candidate):
        try:
            resolved = parent.resolve(strict=False)
        except OSError:
            return
        raw_str = str(parent)
        if (
            _safe_path(resolved)
            and resolved.name == parent.name
            and raw_str.startswith(("/var/", "/tmp/"))
            and str(resolved) == f"/private{raw_str}"
        ):
            candidate = resolved
    if candidate.name.startswith("hflow-") and _safe_path(candidate):
        try:
            candidate.rmdir()
        except OSError:
            pass


def plan_run_git_gc(
    repo: Path | str,
    attempts: list[dict[str, Any]],
    *,
    run_id: str = "",
    target_branch: str = "main",
    base_sha: str = "",
    discard_unmerged: bool = False,
    active_paths: set[str] | tuple[str, ...] = (),
    extra_worktrees: list[tuple[str, str]] | None = None,
    run: Mapping[str, Any] | None = None,
    research_dir: str = "",
) -> list[WorktreeGcPlan]:
    """Plan safe git worktree & managed branch cleanup without mutating git state."""
    repo = Path(repo).absolute()
    candidates = dict.fromkeys(
        (str(attempt.get("work_dir") or ""), str(attempt.get("branch") or ""))
        for attempt in attempts if _local_host(attempt) and attempt.get("work_dir")
    )
    candidates.update(dict.fromkeys(extra_worktrees or ()))
    if not candidates:
        return []

    plans = []
    policy = _run_spec(run).get("research") if run else None
    registrations = _registrations(repo) if _safe_path(repo) else []
    main = registrations[0].path if registrations else repo
    by_path = {entry.path: entry for entry in registrations[1:]}
    active = tuple(_tree_path(repo, str(path)).resolve() for path in active_paths if path)
    target_ref, target_oid = _git_target(repo, target_branch) if registrations else ("", "")
    base_oid = _git_oid(repo, base_sha) if registrations else ""
    seen = set()
    for raw_path, raw_branch in candidates:
        if not raw_path:
            continue
        path = _tree_path(repo, raw_path)
        registration = by_path.get(path)
        branch = raw_branch.removeprefix("refs/heads/") or (registration.branch if registration else "")
        if (path, branch) in seen:
            continue
        seen.add((path, branch))
        plan = WorktreeGcPlan(str(repo), str(path), branch, run_id, discard_unmerged=discard_unmerged)
        plans.append(plan)
        if not _safe_path(repo) or not _safe_path(path):
            plan.reason = "unsafe_path"
        elif path in (main, repo) or main.is_relative_to(path) or repo.is_relative_to(path):
            plan.reason = "main_worktree"
        elif any(_overlaps(path, protected) for protected in active):
            plan.reason = "active_path"
        elif not _managed(branch):
            plan.reason = "unmanaged_branch"
        elif registration and registration.branch != branch:
            plan.reason = "branch_mismatch"
        elif registration and registration.locked:
            plan.reason = "locked_worktree"
        elif path.exists() and (not registration or not path.is_dir()):
            plan.reason = "unregistered_worktree"
        elif not registration and any(entry.branch == branch for entry in registrations):
            plan.reason = "branch_checked_out"
        else:
            plan._explicit_research_dir = research_dir
            plan._research_dir = research_dir
            plan._spec_policy = policy
            plan._active_paths = tuple(str(p) for p in active)
            _plan_managed_worktree(
                plan, path, repo, registration, target_ref, target_oid, base_oid, spec_policy=policy,
            )
    return plans


def _run_spec(run: Mapping[str, Any]) -> Mapping[str, Any]:
    """Ledger records decode spec; read-only snapshots can retain its JSON text."""
    spec = run.get("spec") or run.get("spec_json")
    if isinstance(spec, str):
        try:
            spec = json.loads(spec)
        except ValueError:
            return {}
    return spec if isinstance(spec, Mapping) else {}


def _plan_managed_worktree(
    plan: WorktreeGcPlan,
    path: Path,
    repo: Path,
    registration: _Registration | None,
    target_ref: str,
    target_oid: str,
    base_oid: str,
    *,
    spec_policy: Any = None,
) -> None:
    branch_oid = _git_oid(repo, f"refs/heads/{plan.branch}")
    if not branch_oid:
        plan.reason = "branch_not_found"
        return
    if path.exists():
        top = _git(path, "rev-parse", "--show-toplevel")
        if top.returncode or Path(top.stdout.removesuffix("\n")) != path:
            plan.reason = "unregistered_worktree"
            return
        status = _git(path, "status", "--porcelain", "--untracked-files=all")
        if status.returncode:
            plan.reason = "status_unavailable"
            return
        plan.dirty = bool(status.stdout)
        # Research outputs may be untracked or gitignored and therefore are not
        # represented by a normal dirty-worktree check. Keep them unless the
        # caller explicitly requested discard_unmerged.
        try:
            from . import research
            from .contracts import ResearchPolicy
            policy_obj = ResearchPolicy.from_dict(spec_policy) if spec_policy else None
            resolved_dir = research.resolve_research_root(
                path,
                cli_research_dir=(plan._explicit_research_dir or None),
                spec_policy=policy_obj,
                strict_config=True,
            ).relative_dir
            plan._research_dir = resolved_dir
            discovered = research.discover_worktree_research(path, research_dir=resolved_dir)
            research_paths = sorted(set(
                str(item) for key in ("dirty_tracked", "untracked", "ignored")
                for item in (discovered.get(key) or [])
                if str(item)
            ))
        except Exception:
            if not plan.discard_unmerged:
                plan.dirty = True
                plan.action = "keep"
                plan.reason = "unpromoted_research"
                return
            research_paths = []
        plan._research_paths = research_paths
        if research_paths and not plan.discard_unmerged:
            plan.dirty = True
            plan.action = "keep"
            plan.reason = "unpromoted_research"
            return

    unique = _unique_commits(repo, branch_oid, target_oid, base_oid)
    plan.unique_commits = unique or []
    if plan.discard_unmerged or (not plan.dirty and unique == []):
        plan.action = "prune_stale" if registration and not path.exists() else "remove"
        plan.reason = "discard_unmerged" if plan.discard_unmerged else "no_unmerged_commits"
        plan._git_refs = (target_ref, base_oid)
    else:
        plan.reason = "dirty_worktree" if plan.dirty else "unmerged_commits" if unique else "unknown_git_history"


def apply_run_git_gc(
    plans: list[WorktreeGcPlan],
    *,
    prune_registrations: bool = True,
    extra_active_paths_fn: Callable[[], Sequence[str] | None] | None = None,
    remove_guard: Callable[[Path], Any] | None = None,
) -> WorktreeGcReport:
    """Execute planned worktree removals, safe branch deletions, and stale registration prune."""
    report = WorktreeGcReport(dry_run=False, plans=list(plans))
    for plan in plans:
        if plan.action not in ("remove", "prune_stale") or (
            plan.action == "prune_stale" and not prune_registrations
        ):
            report.kept_paths.append(plan.worktree_path)
            continue
        try:
            _apply_git_plan(
                plan,
                report,
                extra_active_paths_fn=extra_active_paths_fn,
                remove_guard=remove_guard,
            )
        except (OSError, ValueError) as exc:
            report.errors.append(str(exc))
    report.ok = not report.errors
    return report


def _apply_git_plan(
    plan: WorktreeGcPlan,
    report: WorktreeGcReport,
    *,
    extra_active_paths_fn: Callable[[], Sequence[str] | None] | None = None,
    remove_guard: Callable[[Path], Any] | None = None,
) -> None:
    repo, path = Path(plan.repo_path), Path(plan.worktree_path)
    target, base = plan._git_refs
    live_extra: tuple[str, ...] = ()
    if callable(extra_active_paths_fn):
        fetched = extra_active_paths_fn()
        if fetched is None:
            report.kept_paths.append(str(path))
            raise OSError(f"{path}: unable to reload live protected paths before worktree removal")
        live_extra = tuple(str(p) for p in fetched if str(p))
    recheck_active = tuple(dict.fromkeys((
        *(p.worktree_path for p in report.plans if p.reason == "active_path"),
        *plan._active_paths,
        *live_extra,
    )))
    current, = plan_run_git_gc(
        repo, [], target_branch=target, base_sha=base, discard_unmerged=plan.discard_unmerged,
        extra_worktrees=[(str(path), plan.branch)],
        active_paths=recheck_active,
        research_dir=plan._explicit_research_dir,
        run=({"spec": {"research": plan._spec_policy}} if plan._spec_policy else None),
    )
    if current.action != plan.action:
        report.kept_paths.append(str(path))
        if current.reason != "branch_not_found":
            raise OSError(f"{path}: worktree changed since planning ({current.reason})")
        return

    registrations = _registrations(repo)
    present = path.exists()
    if any(entry.path == path for entry in registrations[1:]):
        # Final live reload + removal serialized under remove_guard (when supplied) so no
        # concurrent promotion can commit between reloading SQLite and executing git worktree remove.
        rm_result = safe_remove_worktree(
            repo,
            path,
            force=plan.discard_unmerged,
            skip_promoted_guard=(remove_guard is None),
            remove_guard=remove_guard,
            extra_active_paths_fn=extra_active_paths_fn,
            check_registered=False,
            timeout=30.0,
        )
        if not rm_result.removed:
            report.kept_paths.append(str(path))
            raise OSError(
                rm_result.error
                or f"{path}: {rm_result.stderr.strip() or 'git worktree remove failed'}"
            )
        paths = report.removed_worktrees if present else report.pruned_registrations
        paths.append(str(path))
    _worktree_parent_cleanup(path)
    ref = f"refs/heads/{plan.branch}"
    oid = _git_oid(repo, ref)
    if not oid:
        return
    args = []
    if not plan.discard_unmerged:
        target_ref, target_oid = _git_target(repo, target)
        if _unique_commits(repo, oid, target_oid, base) != []:
            raise OSError(f"{plan.branch}: branch gained unmerged commits during cleanup")
        if target_ref.startswith("refs/heads/") and target_oid:
            args = ["-c", f"branch.{plan.branch}.remote=.", "-c", f"branch.{plan.branch}.merge={target_ref}"]
    result = _git(repo, *args, "branch", "-D" if plan.discard_unmerged else "-d", "--", plan.branch)
    if result.returncode and not plan.discard_unmerged and "not fully merged" in result.stderr:
        # Git -d cannot use a detached base commit as the merge reference.
        # Use our verified OID and check again for linked worktree ownership.
        if not any(entry.branch == plan.branch for entry in _registrations(repo)):
            result = _git(repo, "update-ref", "-d", ref, oid)
    if result.returncode:
        raise OSError(f"{plan.branch}: {result.stderr.strip() or 'git branch deletion failed'}")
    report.removed_branches.append(plan.branch)


def prune_stale_registrations(
    repo: Path | str,
    *,
    allowed_prefixes: tuple[str, ...] = MANAGED_BRANCH_PREFIXES,
) -> list[str]:
    """Safely prune stale git worktree registrations whose directories are already missing."""
    repo = Path(repo).absolute()
    if not _safe_path(repo):
        return []
    try:
        registrations = _registrations(repo)[1:]
    except OSError:
        return []
    missing = [entry for entry in registrations if not os.path.lexists(entry.path)]
    eligible = [
        entry for entry in missing if not entry.locked and _safe_path(entry.path)
        and (entry.path.parent.name.startswith("hflow-")
             or (_managed(entry.branch) and entry.branch.startswith(allowed_prefixes)))
    ]
    if not eligible:
        return []
    # Bulk prune is global. Limit it to repositories where every prunable row
    # belongs to this sweep, otherwise remove just the approved registrations.
    if set(eligible) == {entry for entry in registrations if entry.prunable}:
        preview = _git(repo, "worktree", "prune", "--dry-run", "--verbose", "--expire", "now")
        if preview.returncode == 0 and len(preview.stderr.splitlines()) == len(eligible):
            _git(repo, "worktree", "prune", "--expire", "now")
    try:
        remaining = {entry.path for entry in _registrations(repo)[1:]}
    except OSError:
        return []
    removed = []
    for entry in eligible:
        if entry.path in remaining:
            if not _safe_path(entry.path) or os.path.lexists(entry.path):
                continue
            if _git(repo, "worktree", "remove", "--", str(entry.path)).returncode:
                continue
        removed.append(str(entry.path))
        _worktree_parent_cleanup(entry.path)
    return removed


_TERMINAL_RUN_ID = re.compile(r"""(?:^|[\s'"])HFLOW_RUN_ID=(?:'([^']*)'|"([^"]*)"|([^\s'"]+))""")


def _local_host(record: dict[str, Any]) -> bool:
    return str(record.get("host") or "").strip().lower() in ("", "local")


def _terminal_ids(
    run_id: str,
    attempts: list[dict[str, Any]],
    inventory: list[dict[str, Any]],
    caller_tid: str = "",
    *,
    live_only: bool = True,
) -> list[str]:
    from .prune import _is_machine_qualified, _lookup_keys, _terminal_command_text, _terminal_idents

    caller = set(_lookup_keys(caller_tid) + _lookup_keys(os.environ.get("HC_TERMINAL_ID", "")))
    ledger_ids = {
        str(attempt.get("terminal_id") or "").strip()
        for attempt in attempts if _local_host(attempt)
    }
    planned = {}
    excluded = set(caller)
    for terminal in inventory:
        ids = _terminal_idents(terminal)
        if not ids:
            continue
        owners = {next(value for value in match.groups() if value is not None)
                  for match in _TERMINAL_RUN_ID.finditer(_terminal_command_text(terminal))}
        if not _local_host(terminal) or any(_is_machine_qualified(tid) for tid in ids):
            excluded.update(ids)
        elif caller.intersection(ids) or owners - {run_id}:
            excluded.update(ids)
        elif live_only and str(terminal.get("state") or "live").lower().strip() != "live":
            excluded.update(ids)
        elif owners or ledger_ids.intersection(ids):
            planned[ids[0]] = ids
    for tid in ledger_ids:
        if tid and not _is_machine_qualified(tid) and not any(tid in ids for ids in planned.values()):
            planned[tid] = [tid]
    return sorted(tid for tid, ids in planned.items() if not excluded.intersection(ids)
                  and not tid.startswith("-") and not any(char.isspace() for char in tid))


def _inventory(
    errors: list[str],
    fetch: Callable[[], list[dict[str, Any]]] | None = None,
) -> list[dict[str, Any]]:
    from .prune import _default_list_live_terminals

    try:
        return [row for row in (fetch or _default_list_live_terminals)() if isinstance(row, dict)]
    except Exception as exc:
        errors.append(f"Cannot list terminals: {exc}")
        return []


def _close_terminals(
    terminals: list[str],
    close: Callable[[str], bool] | None,
    errors: list[str],
) -> list[str]:
    if not terminals:
        return []
    if close is None:
        from .v1_driver import close_terminal_by_id
        close = close_terminal_by_id

    def cleanup(tid: str) -> tuple[bool, str]:
        try:
            return bool(close(tid)), ""
        except Exception as exc:
            return False, f" ({exc})"

    closed = []
    with ThreadPoolExecutor(max_workers=min(16, len(terminals))) as pool:
        for tid, (ok, detail) in zip(terminals, pool.map(cleanup, terminals)):
            if ok:
                closed.append(tid)
            else:
                errors.append(f"Cannot close terminal {tid}{detail}")
    return closed


def _unlink_pid(directory: Path, errors: list[str]) -> None:
    path = directory / "coordinator.pid"
    if _safe_path(path):
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            errors.append(f"Cannot remove {path}: {exc}")


@contextmanager
def _cleanup_locks(directories: list[Path], run_id: str) -> Iterator[list[Path] | None]:
    """Hold known run directories against coordinator/watchdog races during cleanup."""
    held = []
    directories = [path for path in directories if _safe_path(path) and path.is_dir()]
    try:
        if fcntl is not None:
            for directory in sorted(directories):
                legacy = not os.path.lexists(directory / "coordinator.lock")
                handle = acquire_coordinator_lock(directory)
                if handle is None:
                    yield None
                    return
                held.append((handle, directory))
                if legacy and _pid_liveness(_pid_file(directory / "coordinator.pid", run_id)) == "live":
                    yield None
                    return
        yield directories
    finally:
        for handle, directory in reversed(held):
            release_coordinator_lock(handle, directory)


def process_start_time(pid: int) -> str:
    """Best-effort OS start timestamp for PID reuse protection."""
    if pid <= 0:
        return ""
    try:
        env = {**os.environ, "LC_ALL": "C", "TZ": "UTC"}
        proc = subprocess.run(
            ["ps", "-p", str(pid), "-o", "lstart="],
            env=env,
            stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=2.0,
        )
        if proc.returncode == 0:
            return " ".join(proc.stdout.strip().split())
    except (OSError, subprocess.TimeoutExpired):
        pass
    return ""


def _read_pid_record(path: Path, run_id: str) -> dict[str, Any] | None:
    if not _safe_path(path) or not path.is_file():
        return None
    try:
        raw = path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    if run_id and data.get("run_id") and str(data.get("run_id")) != run_id:
        return None
    return data


def _resolve_gc_path(raw: str | Path) -> Path:
    """Resolve macOS /var or /tmp parent symlinks while rejecting direct leaf symlinks."""
    path = Path(raw).expanduser()
    if path.is_symlink():
        return path
    try:
        return path.resolve()
    except OSError:
        return path.absolute()


def reconcile_dead_runs(
    ledger: Any,
    runs_dirs: list[Path],
    *,
    repo_path: str | Path | None = None,
    apply: bool = True,
    grace_secs: float = DEFAULT_LIVENESS_GRACE_SECS,
    close_terminals: bool = True,
    close_terminal_fn: Callable[[str], bool] | None = None,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Detect dead-coordinator runs, close leaked live hf-* terminals, and mark ledger cancelled."""
    reconciled, closed, errors = [], [], []
    failed_runs: list[str] = []
    report = {
        "ok": True,
        "reconciled_runs": reconciled,
        "closed_terminals": closed,
        "failed_terminal_runs": failed_runs,
        "errors": errors,
    }
    repo = Path(repo_path).resolve() if repo_path is not None else None
    try:
        runs = ledger.list_runs(limit=2**63 - 1)
    except Exception as exc:
        errors.append(f"Cannot list runs: {exc}")
        report["ok"] = False
        return report

    inventory = None
    for run in runs:
        if run["status"] not in ("running", "paused"):
            continue
        if repo is not None and Path(run["repo_path"]).resolve() != repo:
            continue
        run_id = run["run_id"]
        if coordinator_liveness(
            runs_dirs, run_id, updated_at=run.get("updated_at", ""), grace_secs=grace_secs,
        ) != "dead":
            continue
        if not apply:
            reconciled.append(run_id)
            continue
        with _cleanup_locks(_run_directories(runs_dirs, run_id), run_id) as locked:
            if locked is None:
                continue
            try:
                latest = ledger.get_run(run_id)
                if not latest or latest["status"] not in ("running", "paused"):
                    continue
                if close_terminals:
                    if inventory is None:
                        inventory = _inventory(errors, list_terminals_fn)
                    terminals = _terminal_ids(run_id, ledger.list_attempts(run_id), inventory)
                    before_errs = len(errors)
                    closed.extend(_close_terminals(terminals, close_terminal_fn, errors))
                    if len(errors) > before_errs:
                        failed_runs.append(run_id)
                result = ledger.cancel_run(run_id, reason="dead_coordinator")
                if not result["ok"]:
                    errors.append(f"{run_id}: {result['reason']}")
                    continue
                reconciled.append(run_id)
                for directory in locked:
                    _unlink_pid(directory, errors)
            except Exception as exc:
                errors.append(f"Cannot reconcile {run_id}: {exc}")
    report["ok"] = not errors
    return report


def _stop_refusal(report: StopRunReport, reason: str, error: str = "") -> None:
    report.ok = False
    report.reason = reason
    report.errors.append(error or reason)


def _stop_context(
    ledger: Any, run_id: str, runs_dirs: list[Path] | None, report: StopRunReport,
) -> tuple[dict[str, Any] | None, list[Path]]:
    run = ledger.get_run(run_id)
    if run is None:
        _stop_refusal(report, "not_found")
        return None, []
    report.previous_status = report.new_status = run["status"]
    if run["status"] == "completed":
        _stop_refusal(report, "already_completed")
        return None, []
    roots = runs_dirs if runs_dirs is not None else [Path(ledger.run_dir(run_id)).parent]
    directories = _run_directories(roots, run_id)
    report.coordinator_liveness = coordinator_liveness(roots, run_id, updated_at=run.get("updated_at", ""))
    # Prefer the PID in the directory with a live lock or PID over a stale copy.
    pids = [
        _pid_file(directory / "coordinator.pid", run_id)
        for directory in directories if _safe_path(directory)
        and (report.coordinator_liveness != "live" or _directory_liveness(directory, run_id) == "live")
    ]
    unique = {pid for pid in pids if pid}
    report.coordinator_pid = unique.pop() if len(unique) == 1 else 0
    return run, directories


_HFLOW_CMDLINE_RE = re.compile(r"(?:^|[/\s'\"])hflow(?:\.py|\.cli|\b)")


def _process_matches_run(
    pid: int, run_id: str, directories: list[Path] | None = None,
) -> bool:
    if pid <= 1 or pid == os.getpid() or not run_id or _pid_liveness(pid) != "live":
        return False
    cmdline = ""
    proc_cmdline = Path(f"/proc/{pid}/cmdline")
    try:
        if proc_cmdline.is_file():
            cmdline = proc_cmdline.read_bytes().replace(b"\x00", b" ").decode("utf-8", errors="replace")
    except OSError:
        cmdline = ""
    if not cmdline:
        try:
            command = subprocess.run(
                ["ps", "-ww", "-p", str(pid), "-o", "args="],
                stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=2.0,
            )
            if command.returncode == 0:
                cmdline = command.stdout
        except (OSError, subprocess.TimeoutExpired):
            return False
    if not cmdline:
        return False
    if re.search(rf"(?<![\w.-]){re.escape(run_id)}(?![\w.-])", cmdline):
        return True
    # Real v3 coordinator invocations generate run_id dynamically after launch, so run_id
    # is absent from argv. Verify via active exclusive coordinator.lock + matching
    # coordinator.pid (and optional lstart) + hflow coordinator cmdline.
    if directories and _HFLOW_CMDLINE_RE.search(cmdline):
        current_lstart = process_start_time(pid)
        for directory in directories:
            if not _safe_path(directory):
                continue
            if _lock_liveness(directory / "coordinator.lock") != "live":
                continue
            record = _read_pid_record(directory / "coordinator.pid", run_id)
            if not record:
                continue
            try:
                rec_pid = int(record.get("pid") or 0)
            except (TypeError, ValueError):
                continue
            if rec_pid != pid:
                continue
            recorded_lstart = str(record.get("lstart") or "").strip()
            if recorded_lstart and current_lstart and recorded_lstart != current_lstart:
                continue
            return True
    return False


def _stop_coordinator(
    ledger: Any, run_id: str, directories: list[Path], report: StopRunReport, wait_secs: float,
) -> bool:
    pid = report.coordinator_pid
    if report.coordinator_liveness != "live":
        return True
    if report.previous_status != "cancelled":
        matched = _process_matches_run(pid, run_id, directories) if directories else _process_matches_run(pid, run_id)
        if not matched:
            _stop_refusal(report, "coordinator_pid_unverified")
            return False
        try:
            os.kill(pid, signal.SIGTERM)
            report.signalled_coordinator = True
        except ProcessLookupError:
            pass
        except OSError as exc:
            _stop_refusal(report, "coordinator_signal_failed", str(exc))
            return False

    deadline = time.monotonic() + max(0.0, wait_secs)
    while True:
        latest = ledger.get_run(run_id)
        if latest:
            report.new_status = latest["status"]
        live_marker = any(_directory_liveness(path, run_id) == "live" for path in directories)
        if not live_marker and (_pid_liveness(pid) == "dead" or report.new_status == "cancelled"):
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _stop_refusal(report, "coordinator_stop_timeout")
            return False
        time.sleep(min(0.05, remaining))


def _stop_git_plans(
    ledger: Any, run: dict[str, Any], attempts: list[dict[str, Any]], discard_unmerged: bool,
) -> list[WorktreeGcPlan]:
    repo_path = run.get("repo_path")
    if not repo_path:
        return []
    repo = _resolve_gc_path(repo_path)
    if not repo.is_dir():
        return []
    probe = _git(repo, "rev-parse", "--git-dir")
    if probe.returncode != 0:
        return []
    summary = run.get("summary") or {}
    work_dir = summary.get("work_dir")
    work_branch = summary.get("work_branch") or summary.get("branch") or ""
    extra = [(str(_resolve_gc_path(work_dir)), work_branch)] if isinstance(work_dir, str) and work_dir else []
    normalized_attempts: list[dict[str, Any]] = []
    for row in attempts:
        copied = dict(row)
        raw_wd = copied.get("work_dir")
        if isinstance(raw_wd, str) and raw_wd.strip():
            copied["work_dir"] = str(_resolve_gc_path(raw_wd))
        normalized_attempts.append(copied)
    active: set[str] = set()
    for other in ledger.list_runs(limit=2**63 - 1):
        if other["run_id"] == run["run_id"] or other["status"] not in {
            "planned", "running", "paused", "awaiting_closeout", "blocked",
        }:
            continue
        other_dir = (other.get("summary") or {}).get("work_dir")
        if isinstance(other_dir, str) and other_dir:
            active.add(str(_resolve_gc_path(other_dir)))
        active.update(
            str(_resolve_gc_path(item["work_dir"])) for item in ledger.list_attempts(other["run_id"])
            if item.get("work_dir") and _local_host(item)
        )
    if not discard_unmerged:
        from . import prune as _prune_mod

        prot_paths, _prot_inodes = _prune_mod._collect_protected_research_from_ledger_or_default(
            ledger, raise_on_error=True,
        )
        for prot_p in prot_paths:
            active.add(str(prot_p))
    target = _run_spec(run).get("target_branch") or run.get("target_ref") or "main"
    return plan_run_git_gc(
        repo, normalized_attempts, run_id=run["run_id"], target_branch=target, base_sha=run.get("base_sha") or "",
        discard_unmerged=discard_unmerged, active_paths=tuple(active), extra_worktrees=extra, run=run,
    )


def plan_stop_run(
    ledger: Any,
    run_id: str,
    *,
    runs_dirs: list[Path] | None = None,
    discard_unmerged: bool = False,
    keep_git: bool = False,
    reason: str = "stopped_by_operator",
) -> StopRunReport:
    """Build a dry-run stop plan for a v3 run without mutating state."""
    report = StopRunReport(run_id=run_id)
    try:
        run, directories = _stop_context(ledger, run_id, runs_dirs, report)
        if run is None:
            return report
        attempts = ledger.list_attempts(run_id)
        report.planned_terminals = _terminal_ids(run_id, attempts, _inventory(report.errors))
        if not keep_git:
            report.git_gc.plans = _stop_git_plans(ledger, run, attempts, discard_unmerged)
            report.git_gc.kept_paths = [
                plan.worktree_path for plan in report.git_gc.plans if plan.action == "keep"
            ]
        for plan in report.git_gc.plans:
            if plan.discard_unmerged and plan._research_paths:
                report.notes.append(
                    f"Discarded unpromoted research in {plan.worktree_path}: "
                    + ", ".join(plan._research_paths)
                )
        report.notes.append(f"Cancel with reason {reason}")
        if report.coordinator_liveness == "live":
            matched = (
                _process_matches_run(report.coordinator_pid, run_id, directories)
                if directories
                else _process_matches_run(report.coordinator_pid, run_id)
            )
            if not matched:
                _stop_refusal(report, "coordinator_pid_unverified")
    except Exception as exc:
        _stop_refusal(report, "stop_plan_failed", str(exc))
    report.ok = not report.errors
    return report


def _make_stop_remove_guard(ledger: Any, errors: list[str]) -> Callable[[Path], Any]:
    """Build a ``remove_guard`` context manager holding ``LOCK_EX`` across live promotion checks."""
    from . import ledger as _ledger_mod, prune as _prune_mod

    @contextmanager
    def _stop_remove_guard(_wt_path: Path):
        lock_paths = _prune_mod._resolve_guard_db_paths(ledger=ledger)
        if lock_paths:
            try:
                lcm = _ledger_mod.ledger_io_lock(lock_paths, exclusive=True)
                lcm.__enter__()
            except OSError as exc:
                errors.append(f"ledger lock failed before stop worktree removal: {exc}")
                yield None
                return
        else:
            lcm = None
        try:
            try:
                live_paths, _ = _prune_mod._collect_protected_research_from_ledger_or_default(
                    ledger, db_paths=lock_paths if ledger is None else None, raise_on_error=True,
                )
            except OSError as exc:
                errors.append(f"live research protection check failed before stop removal: {exc}")
                yield None
                return
            yield tuple(str(p) for p in live_paths)
        finally:
            if lcm is not None:
                lcm.__exit__(None, None, None)

    return _stop_remove_guard


def execute_stop_run(
    ledger: Any,
    run_id: str,
    *,
    runs_dirs: list[Path] | None = None,
    discard_unmerged: bool = False,
    keep_git: bool = False,
    reason: str = "stopped_by_operator",
    close_terminal_fn: Callable[[str], bool] | None = None,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    signal_wait_secs: float = 10.0,
) -> StopRunReport:
    """Stop a v3 run (live, dead-coordinator, or awaiting_closeout), close terminals, cancel ledger, and run safe git GC."""
    report = StopRunReport(run_id=run_id, dry_run=False)
    try:
        run, directories = _stop_context(ledger, run_id, runs_dirs, report)
        if run is None or not _stop_coordinator(ledger, run_id, directories, report, signal_wait_secs):
            return report
        with _cleanup_locks(directories, run_id) as locked:
            if locked is None:
                _stop_refusal(report, "coordinator_lock_unavailable")
                return report
            latest = ledger.get_run(run_id)
            if latest is None or latest["status"] == "completed":
                _stop_refusal(report, "already_completed" if latest else "not_found")
                return report
            attempts = ledger.list_attempts(run_id)
            inventory = _inventory(report.errors, list_terminals_fn)
            report.planned_terminals = _terminal_ids(run_id, attempts, inventory)
            report.closed_terminals = _close_terminals(report.planned_terminals, close_terminal_fn, report.errors)
            terminal_cleanup_failed = bool(report.errors)
            result = ledger.cancel_run(run_id, reason=reason)
            if not result["ok"]:
                _stop_refusal(report, result["reason"])
                return report
            report.new_status = "cancelled"
            report.reason = result.get("reason", reason)
            for directory in locked:
                _unlink_pid(directory, report.errors)
            if not keep_git and terminal_cleanup_failed:
                report.notes.append("Git cleanup deferred because terminal cleanup failed")
            elif not keep_git:
                plans = _stop_git_plans(ledger, latest, attempts, discard_unmerged)
                for plan in plans:
                    if plan.discard_unmerged and plan._research_paths:
                        report.notes.append(
                            f"Discarded unpromoted research in {plan.worktree_path}: "
                            + ", ".join(plan._research_paths)
                        )
                remove_guard = _make_stop_remove_guard(ledger, report.errors) if not discard_unmerged else None
                report.git_gc = apply_run_git_gc(plans, remove_guard=remove_guard)
                report.errors.extend(report.git_gc.errors)
    except Exception as exc:
        _stop_refusal(report, "stop_failed", str(exc))
    report.ok = not report.errors
    return report


def _watchdog_close(tid: str) -> bool:
    from .v1_driver import hc_bin

    for action in ("kill", "rm"):
        try:
            result = subprocess.run(
                [hc_bin(), action, tid], capture_output=True, text=True, timeout=2.0,
                stdin=subprocess.DEVNULL,
            )
        except (OSError, subprocess.TimeoutExpired):
            if action == "rm":
                return False
    if result.returncode == 0:
        return True
    for stream in (result.stderr, result.stdout):
        try:
            error = json.loads(stream).get("error", {})
            if error.get("kind") == "not_found":
                return True
        except (ValueError, AttributeError):
            pass
    return False


def run_watchdog_loop(
    *,
    pipe_fd: int,
    run_id: str,
    ledger_db: str,
    run_dir: str,
    caller_tid: str = "",
) -> int:
    """Wait on coordinator pipe EOF; on unexpected coordinator death (SIGKILL), reap terminals and cancel run."""
    from .ledger import Ledger
    from .prune import read_terminal_inventory

    try:
        while True:
            data = os.read(pipe_fd, 64)
            if data.startswith(b"OK"):
                return 0
            if not data:
                break
    except OSError:
        return 1
    finally:
        try:
            os.close(pipe_fd)
        except OSError:
            pass

    directory = _coordinator_dir(run_dir)
    if not _safe_path(directory) or not directory.is_dir() or not ledger_db:
        return 1
    lock = None
    if fcntl is not None:
        # Kernel descriptor close order may make EOF observable before flock release.
        deadline = time.monotonic() + 0.5
        while lock is None:
            lock = acquire_coordinator_lock(directory)
            if lock is None:
                if time.monotonic() >= deadline:
                    return 0 if _directory_liveness(directory, run_id) == "live" else 1
                time.sleep(0.02)
    elif _directory_liveness(directory, run_id) == "live":
        return 1
    try:
        ledger = Ledger(ledger_db)
        run = ledger.get_run(run_id)
        if not run:
            return 1
        if run["status"] == "completed":
            return 0
        errors: list[str] = []
        inventory = _inventory(errors, read_terminal_inventory)
        terminals = _terminal_ids(run_id, ledger.list_attempts(run_id), inventory, caller_tid, live_only=False)
        _close_terminals(terminals, _watchdog_close, errors)
        result = ledger.cancel_run(run_id, reason="coordinator_sigkill")
        if result["ok"]:
            _unlink_pid(directory, errors)
        return 0 if result["ok"] and not errors else 1
    finally:
        release_coordinator_lock(lock)
