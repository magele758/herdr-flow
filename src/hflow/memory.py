"""L2 shared memory for snapshots, task boards, artifacts, and verdicts."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import replace
from fnmatch import translate
import hashlib
import heapq
import json
import math
import mimetypes
from ntpath import splitdrive
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
from typing import Any

from .comms import EventComms
from .contracts import (
    ArtifactEntry,
    ArtifactManifest,
    AuditVerdict,
    BoardTask,
    NextCheckpoint,
    TaskBoard,
    VerdictComparison,
    WriteClaim,
    aggregate_audit_subscores,
    new_id,
    normalize_audit_subscores,
)
from .ledger import Ledger
from .workspace_hydration import hydrate_workspace, resolve_hydration_policy


class MemoryValidationError(ValueError):
    """Raised when a shared-memory input violates its contract."""


def _normalize_paths(paths: list[str]) -> list[str]:
    normalized = {}
    for path in paths:
        if not isinstance(path, str) or not path.strip() or "\0" in path:
            raise MemoryValidationError(f"Invalid relative write path: {path!r}")
        path = path.replace("\\", "/")
        parts = [part for part in path.split("/") if part and part != "."]
        relative = "/".join(parts)
        if path.startswith("/") or splitdrive(relative)[0] or ".." in parts:
            raise MemoryValidationError(f"Write path escapes the workspace: {path!r}")
        normalized[relative] = None
    return [] if "" in normalized else list(normalized)


# Each slash-terminated path component is matched separately. The final
# globstar gives every matched path ownership of its descendants.
_NON_SEPARATOR = re.compile(r"[^/]").fullmatch


def _glob_tokens(part: str) -> list[str]:
    tokens = []
    index = 0
    while index < len(part):
        end = index + 1
        if part[index] == "[":
            start = end + part.startswith("!", end)
            start += part.startswith("]", start)
            closing = part.find("]", start)
            if closing >= 0:
                end = closing + 1
        tokens.append(part[index:end])
        index = end
    return tokens


class _ScopePattern:
    """Finite-state matcher for a union of repository-relative path scopes."""

    def __init__(self, paths: list[str]):
        self.edges: list[list[tuple[Callable[[str], object], int]]] = []
        self.empty: list[list[int]] = []
        self.accepting: set[int] = set()
        start = self._state()
        for path in paths or ["**"]:
            state = self._state()
            self.empty[start].append(state)
            for part in [*path.split("/"), "**"]:
                following = self._state()
                if part == "**":
                    component = self._state()
                    self.edges[state].append((_NON_SEPARATOR, component))
                    self.edges[component].extend([
                        (_NON_SEPARATOR, component),
                        ("/".__eq__, state),
                    ])
                    self.empty[state].append(following)
                else:
                    for token in _glob_tokens(part):
                        if token == "*":
                            self.edges[state].append((_NON_SEPARATOR, state))
                            continue
                        target = self._state()
                        if token == "?":
                            match = _NON_SEPARATOR
                        elif len(token) > 1:
                            compiled = re.compile(translate(token))
                            match = lambda char, compiled=compiled: char != "/" and compiled.fullmatch(char)
                        else:
                            match = token.__eq__
                        self.edges[state].append((match, target))
                        state = target
                    self.edges[state].append(("/".__eq__, following))
                state = following
            self.accepting.add(state)
        self.start = self._closure({start})

    def _state(self) -> int:
        self.edges.append([])
        self.empty.append([])
        return len(self.edges) - 1

    def _closure(self, states: set[int]) -> frozenset[int]:
        pending = list(states)
        while pending:
            for target in self.empty[pending.pop()]:
                if target not in states:
                    states.add(target)
                    pending.append(target)
        return frozenset(states)

    def advance(self, states: frozenset[int], char: str) -> frozenset[int]:
        return self._closure({
            target for state in states for match, target in self.edges[state] if match(char)
        })

    def matches_path(self, rel_path: str) -> bool:
        if not rel_path or "\x00" in rel_path or rel_path.startswith("/"):
            return False
        parts = rel_path.split("/")
        if any(p in ("", ".", "..") for p in parts):
            return False
        states = self.start
        for ch in f"{rel_path}/":
            states = self.advance(states, ch)
            if not states:
                return False
        return bool(states & self.accepting)


def compile_scope_matcher(
    allowed_paths: list[str] | tuple[str, ...],
) -> tuple[_ScopePattern, list[str]]:
    """Compile normalized board path scopes into a component-scoped matcher."""
    normalized = _normalize_paths(list(allowed_paths))
    return _ScopePattern(normalized), normalized


def path_matches_scope(
    rel_path: str,
    allowed_paths: list[str] | tuple[str, ...],
) -> bool:
    """Return True when ``rel_path`` matches the normalized board path scope."""
    matcher, _ = compile_scope_matcher(allowed_paths)
    return matcher.matches_path(rel_path)


def _scope_search(left: list[str], right: list[str], *, outside: bool = False) -> bool:
    """Find a common path, or a left-side path outside the right scope."""
    a, b = _ScopePattern(left), _ScopePattern(right)
    # Character ranges and literals only change membership at these boundaries.
    # One representative per interval suffices, even for Unicode classes.
    boundaries = {1, ord("."), ord("/"), ord("/") + 1}
    for char in "".join(left + right):
        boundaries.update((ord(char), ord(char) + 1))
    alphabet = [chr(value) for value in sorted(boundaries) if 0 < value <= 0x10FFFF]
    start = (a.start, b.start, "")
    pending = deque([start])
    seen = {start}
    while pending:
        a_states, b_states, component = pending.popleft()
        if component == "" and a.accepting & a_states:
            if bool(b.accepting & b_states) != outside:
                return True
        for char in alphabet:
            if char == "/":
                if component != "name":
                    continue
                next_component = ""
            else:
                next_component = component + "." if char == "." and component in ("", ".") else "name"
            next_a = a.advance(a_states, char)
            if not next_a:
                continue
            next_b = b.advance(b_states, char)
            if not next_b and not outside:
                continue
            state = (next_a, next_b, next_component)
            if state not in seen:
                seen.add(state)
                pending.append(state)
    return False


def paths_overlap(paths_a: list[str], paths_b: list[str]) -> bool:
    """Check whether two relative path or glob scopes share a possible path."""
    left, right = _normalize_paths(paths_a), _normalize_paths(paths_b)
    return not left or not right or _scope_search(left, right)


def validate_board_dag(tasks: list[BoardTask], *, check_parallel_path_overlap: bool = True) -> list[str]:
    """Validate task dependencies and return a deterministic topological order."""
    scopes = {}
    for task in tasks:
        if not isinstance(task.id, str) or not task.id.strip():
            raise MemoryValidationError("Board task ID must be non-empty")
        if task.id in scopes:
            raise MemoryValidationError(f"Duplicate board task ID: {task.id!r}")
        scopes[task.id] = _normalize_paths(task.allowed_paths)

    successors: dict[str, list[str]] = {task_id: [] for task_id in scopes}
    degrees = {}
    for task in tasks:
        dependencies = set(task.depends_on)
        if task.id in dependencies:
            raise MemoryValidationError(f"Task {task.id!r} depends on itself")
        unknown = dependencies - scopes.keys()
        if unknown:
            raise MemoryValidationError(f"Task {task.id!r} has unknown dependencies: {sorted(unknown)!r}")
        degrees[task.id] = len(dependencies)
        for dependency in dependencies:
            successors[dependency].append(task.id)

    ready = [task_id for task_id, degree in degrees.items() if degree == 0]
    heapq.heapify(ready)
    order: list[str] = []
    ancestors: dict[str, set[str]] = {task_id: set() for task_id in scopes}
    while ready:
        task_id = heapq.heappop(ready)
        order.append(task_id)
        for successor in successors[task_id]:
            ancestors[successor].update(ancestors[task_id])
            ancestors[successor].add(task_id)
            degrees[successor] -= 1
            if degrees[successor] == 0:
                heapq.heappush(ready, successor)
    if len(order) != len(tasks):
        raise MemoryValidationError(f"Board dependency cycle among: {sorted(scopes.keys() - set(order))!r}")

    if check_parallel_path_overlap:
        for index, task_id in enumerate(order):
            for later in order[index + 1:]:
                if task_id in ancestors[later]:
                    continue
                left, right = scopes[task_id], scopes[later]
                if not left or not right or _scope_search(left, right):
                    raise MemoryValidationError(
                        f"Parallel write scopes overlap for {task_id!r} {left or ['.']!r} "
                        f"and {later!r} {right or ['.']!r}"
                    )
    return order


def _git_env() -> dict[str, str]:
    env = os.environ.copy()
    for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX"):
        env.pop(key, None)
    env["GIT_OPTIONAL_LOCKS"] = "0"
    return env


def _git_result(cwd: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            ["git", *args], cwd=cwd, env=_git_env() if env is None else env,
            stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="surrogateescape", check=False,
            timeout=120,
        )
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout if isinstance(exc.stdout, str) else ""
        stderr = exc.stderr if isinstance(exc.stderr, str) else ""
        return subprocess.CompletedProcess(["git", *args], 124, stdout, stderr or "timeout")
    except OSError as exc:
        raise RuntimeError(f"Could not run git {args[0]} in {cwd}: {exc}") from exc


def _git(cwd: Path, *args: str, env: dict[str, str] | None = None) -> str:
    result = _git_result(cwd, *args, env=env)
    if result.returncode:
        raise RuntimeError(f"git {args[0]} failed in {cwd}: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout.rstrip("\n")


def freeze_git_snapshot(repo_path: str, source_dir: str | None = None, *, include_dirty: bool = True) -> str:
    """Return the source HEAD or anchor a snapshot of the source working files."""
    repo = Path(repo_path).resolve()
    source = Path(source_dir).resolve() if source_dir is not None else repo
    if source != repo:
        repo_git_dir = _git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")
        source_git_dir = _git(source, "rev-parse", "--path-format=absolute", "--git-common-dir")
        if Path(repo_git_dir).resolve() != Path(source_git_dir).resolve():
            raise RuntimeError(f"Snapshot source {source} is outside the repository {repo}")
    head = _git(source, "rev-parse", "--verify", "HEAD")
    if not include_dirty or not _git(
        source, "status", "--porcelain=v1", "--untracked-files=all", "--", ".",
    ):
        return head

    with TemporaryDirectory(prefix="hflow-index-") as directory:
        env = _git_env()
        env["GIT_INDEX_FILE"] = str(Path(directory) / "index")
        _git(source, "read-tree", head, env=env)
        _git(source, "add", "-A", "--", ".", env=env)
        tree = _git(source, "write-tree", env=env)
        snapshot = _git(
            source, "-c", "user.name=hflow", "-c", "user.email=hflow@localhost",
            "commit-tree", tree, "-p", head, "-m", "hflow snapshot", env=env,
        )
    short_sha = _git(source, "rev-parse", "--short", snapshot)
    _git(source, "update-ref", f"refs/hflow/snapshots/{short_sha}", snapshot)
    return snapshot


_WORKTREE_ADD_LOCK = threading.Lock()


def materialize_worktree(
    repo_path: str,
    branch: str,
    base_sha: str,
    worktree_dir: Path,
    *,
    symlink_node_modules: bool = True,
    source_dir: str | Path | None = None,
    hydration_mode: str | None = None,
) -> Path:
    """Create an isolated worktree anchored at the supplied commit ID."""
    repo = Path(_git(Path(repo_path), "rev-parse", "--show-toplevel"))
    destination = Path(worktree_dir).absolute()
    if not re.fullmatch(r"[0-9a-fA-F]{4,64}", base_sha):
        raise RuntimeError(f"Worktree base must be an immutable commit SHA: {base_sha!r}")
    commit = _git(repo, "rev-parse", "--verify", "--end-of-options", f"{base_sha}^{{commit}}")
    if not commit.startswith(base_sha.lower()):
        raise RuntimeError(f"Worktree base did not resolve to the requested commit: {base_sha!r}")

    with _WORKTREE_ADD_LOCK:
        _git(repo, "worktree", "add", "-B", branch, str(destination), commit)
    if symlink_node_modules and hydration_mode != "off":
        hydrate_workspace(
            source_dir or repo,
            destination,
            repo_root=repo,
            policy=resolve_hydration_policy(repo, mode=hydration_mode),
        )
    return destination


_JSON_FENCE = re.compile(r"```json[ \t]*\r?\n(.*?)\r?\n?[ \t]*```", re.IGNORECASE | re.DOTALL)


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"JSON number out of range: {value}")
    return number


def _string_list(value: Any) -> list[str]:
    return [item for item in value if isinstance(item, str)] if isinstance(value, list) else []


def _defect_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    out: list[str] = []
    for item in value:
        if isinstance(item, str):
            if item.strip():
                out.append(item)
        elif isinstance(item, dict):
            sev = str(item.get("severity") or item.get("level") or "").strip()
            loc = str(item.get("location") or item.get("file") or item.get("path") or "").strip()
            msg = str(
                item.get("message")
                or item.get("summary")
                or item.get("description")
                or item.get("detail")
                or item.get("title")
                or ""
            ).strip()
            parts = [p for p in (f"[{sev}]" if sev else "", loc, msg) if p]
            out.append(" ".join(parts) if parts else json.dumps(item, ensure_ascii=False, sort_keys=True))
    return out


_DEFECT_PRIORITY = re.compile(r"^\s*(?:\[\s*P([0-3])\s*\]|P([0-3])\b)\s*[:：-]?\s*", re.IGNORECASE)


def _merged_defects(data: dict[str, Any]) -> list[str]:
    """Keep flat order, filling in missing labels and retaining explicit P0s."""
    flat = _defect_list(data.get("defects"))
    buckets = (("blocking_defects", "0"), ("blocking_p0", "0"), ("advisory_defects", "1"), ("advisory_p1", "1"))
    if not any(data.get(key) for key, _ in buckets):
        return flat

    defects: dict[str, str] = {}

    def add(text: str, default: str = "") -> None:
        # Formations may already have prefixed a labeled item with its bucket.
        body = text.strip()
        priority = ""
        while label := _DEFECT_PRIORITY.match(body):
            if priority != "0":
                priority = label[1] or label[2]
                text = body
            body = body[label.end():].strip()
        if not priority and default:
            priority = default
            text = f"[P{default}] {body}"
        previous = defects.get(body)
        if previous is None or previous.strip() == body or priority == "0":
            defects[body] = text

    for item in flat:
        add(item)
    for key, default in buckets:
        value = data.get(key)
        for item in _defect_list([value] if isinstance(value, str) else value):
            add(item, default)
    return list(defects.values())


def parse_strict_verdict_json(
    raw_text: str,
    *,
    auditor_runner: str,
    model_family: str,
    verify_passed: bool,
    subject_sha: str = "",
    criteria_rev: str = "v1",
    run_id: str = "",
    task_id: str = "",
    attempt_id: str = "",
    verify_output_tail: str = "",
) -> AuditVerdict:
    """Read one auditor object and require an explicit, consistent verdict."""
    context = dict(
        auditor_runner=auditor_runner, model_family=model_family, verify_passed=verify_passed is True,
        subject_sha=subject_sha, criteria_rev=criteria_rev, run_id=run_id, task_id=task_id,
        attempt_id=attempt_id, verify_output_tail=verify_output_tail,
    )
    try:
        raw = raw_text.strip()
        if not raw.startswith("{"):
            blocks = _JSON_FENCE.findall(raw)
            if len(blocks) == 1:
                raw = blocks[0]
        data = json.loads(
            raw, object_pairs_hook=_unique_keys, parse_constant=_reject_constant, parse_float=_finite_float,
        )
        if not isinstance(data, dict) or any(type(data.get(key)) is not bool for key in ("passed", "decision")):
            raise ValueError("passed and decision must be JSON booleans")
        if data["passed"] != data["decision"]:
            raise ValueError("decision must explicitly agree with passed")
        raw_subscores = data.get("subscores")
        if raw_subscores is None:
            raw_subscores = data.get("sub_scores")
        if raw_subscores is None:
            raw_subscores = data.get("dimension_scores")
        subscores = normalize_audit_subscores(raw_subscores, strict=True) if raw_subscores is not None else {}
        score = data.get("score")
        if score is None and subscores:
            score = aggregate_audit_subscores(subscores)
        elif score is not None:
            if type(score) not in (float, int):
                raise ValueError("score must be a finite JSON number")
            try:
                if not math.isfinite(float(score)):
                    raise ValueError("score must be a finite JSON number")
            except OverflowError as exc:
                raise ValueError("score out of float range") from exc
    except (ValueError, RecursionError):
        return AuditVerdict(
            passed=False, decision="inconclusive", summary="Invalid or unparseable auditor output", **context,
        )

    passed = data["passed"] and verify_passed is True
    decision = "pass" if passed else "fail"
    summary = data.get("summary")
    findings = data.get("findings")
    error_fingerprint = data.get("error_fingerprint")
    diff_warning = data.get("diff_warning")
    triage = data.get("needs_human_triage")
    audit_round = data.get("audit_round")
    streak = data.get("non_convergence_streak")
    prior_verdict_id = data.get("prior_verdict_id")
    incremental_from = data.get("incremental_from")
    return AuditVerdict(
        passed=passed, decision=decision,
        summary=summary if isinstance(summary, str) and summary else f"Audit decision: {decision}",
        defects=_merged_defects(data),
        evidence_refs=_string_list(data.get("evidence_refs")),
        findings=[item for item in findings if isinstance(item, dict)] if isinstance(findings, list) else [],
        error_fingerprint=error_fingerprint if isinstance(error_fingerprint, str) else "",
        score=score, subscores=subscores,
        diff_warning=diff_warning if isinstance(diff_warning, str) else "",
        needs_human_triage=triage if isinstance(triage, dict) else None,
        audit_round=audit_round if type(audit_round) is int else 1,
        non_convergence_streak=streak if type(streak) is int else 0,
        prior_verdict_id=prior_verdict_id if isinstance(prior_verdict_id, str) else "",
        incremental_from=incremental_from if isinstance(incremental_from, str) else "",
        **context,
    )


def compare_verdicts(mainline: AuditVerdict, independent: AuditVerdict) -> VerdictComparison:
    """Compare decisions about the same commit and acceptance criteria."""
    discrepancies = []
    if mainline.subject_sha != independent.subject_sha or mainline.criteria_rev != independent.criteria_rev:
        outcome, details = "stale", "Verdicts refer to different subjects or criteria revisions"
    elif "inconclusive" in (mainline.decision, independent.decision):
        outcome, details = "inconclusive", "At least one verdict is inconclusive"
    elif mainline.decision == independent.decision:
        outcome = f"match_{mainline.decision}"
        details = f"Both verdicts report {mainline.decision}"
    else:
        outcome = "mismatch"
        details = f"Mainline reports {mainline.decision}, independent audit reports {independent.decision}"
        mainline_defects, audit_defects = set(mainline.defects), set(independent.defects)
        discrepancies = [
            *[f"mainline only: {defect}" for defect in sorted(mainline_defects - audit_defects)],
            *[f"independent only: {defect}" for defect in sorted(audit_defects - mainline_defects)],
        ]
    return VerdictComparison(
        subject_sha=mainline.subject_sha, criteria_rev=mainline.criteria_rev,
        mainline_verdict_id=mainline.verdict_id, audit_verdict_id=independent.verdict_id,
        outcome=outcome, details=details, discrepancies=discrepancies,
    )


_MAX_ARTIFACT_BYTES = 100 * 1024 * 1024


def _artifact_source(path: Path, workspace: Path, run_dir: Path) -> tuple[Path, Path]:
    if ".." in path.parts or "\0" in str(path):
        raise MemoryValidationError(f"Artifact path traverses a parent directory: {path}")
    if not path.is_absolute():
        return workspace.resolve(), path
    for root in (workspace, run_dir):
        resolved = root.resolve()
        for prefix in (root.absolute(), resolved):
            if path.is_relative_to(prefix):
                return resolved, path.relative_to(prefix)
    raise MemoryValidationError(f"Artifact path is outside the attempt workspace and run directory: {path}")


def open_regular_nofollow(root: Path, parts: tuple[str, ...] | list[str]) -> tuple[int, os.stat_result]:
    """Open a regular file below ``root`` without following links and return ``(fd, fstat)``.

    Every component is opened relative to its parent with ``O_NOFOLLOW``. Symlinks, ``..``, NUL bytes,
    path separators inside a component and non-regular files raise ``MemoryValidationError``.
    The caller owns the returned descriptor.
    """
    parts = tuple(parts)
    if not parts or any(
        not isinstance(part, str) or not part or part in (".", "..") or "\0" in part or "/" in part or "\\" in part
        for part in parts
    ):
        raise MemoryValidationError(f"Invalid artifact path components: {parts!r}")
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        directory = os.open(root, directory_flags)
        try:
            for part in parts[:-1]:
                child = os.open(part, directory_flags, dir_fd=directory)
                os.close(directory)
                directory = child
            fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        finally:
            os.close(directory)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise MemoryValidationError(f"Artifact is not a regular file: {'/'.join(parts)}")
        except BaseException:
            os.close(fd)
            raise
    except OSError as exc:
        raise MemoryValidationError(f"Cannot open artifact {'/'.join(parts)}: {exc}") from exc
    return fd, info


def _copy_artifact(root: Path, path: Path, destination: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    try:
        fd, info = open_regular_nofollow(root, path.parts)
    except MemoryValidationError as exc:
        raise MemoryValidationError(f"Cannot copy artifact {path}: {exc}") from exc
    try:
        if info.st_size > _MAX_ARTIFACT_BYTES:
            raise MemoryValidationError(f"Artifact exceeds {_MAX_ARTIFACT_BYTES} bytes: {path}")
        with os.fdopen(fd, "rb", closefd=False) as source, destination.open("xb") as target:
            for chunk in iter(lambda: source.read(65536), b""):
                size += len(chunk)
                if size > _MAX_ARTIFACT_BYTES:
                    raise MemoryValidationError(f"Artifact exceeds {_MAX_ARTIFACT_BYTES} bytes: {path}")
                digest.update(chunk)
                target.write(chunk)
    except OSError as exc:
        raise MemoryValidationError(f"Cannot copy artifact {path}: {exc}") from exc
    finally:
        os.close(fd)
    return digest.hexdigest(), size


def _validate_checkpoint(checkpoint: NextCheckpoint) -> None:
    if not checkpoint.snapshot_sha.strip():
        raise MemoryValidationError("Next checkpoint requires a snapshot SHA")
    if not checkpoint.done and not (
        any(item.strip() for item in checkpoint.remaining) or checkpoint.next_instructions.strip()
    ):
        raise MemoryValidationError("An unfinished Next checkpoint requires remaining work or instructions")


class SharedMemory:
    """L2 façade over the ledger, its events, and run artifact storage."""

    def __init__(self, ledger: Ledger, comms: EventComms | None = None):
        self.ledger = ledger
        self.comms = comms

    def _event(self, run_id: str, event_type: str, actor: str, **fields: Any) -> None:
        event = self.ledger.append_event(run_id, event_type, actor, **fields)
        if self.comms is not None and self.comms.emitter is not None:
            self.comms.emitter.emit(event.type, **event.to_dict())

    def create_board(
        self,
        run_id: str,
        tasks: list[BoardTask],
        *,
        actor: str = "coordinator",
        check_overlap: bool = True,
    ) -> TaskBoard:
        validate_board_dag(tasks, check_parallel_path_overlap=check_overlap)
        normalized = [replace(task, allowed_paths=_normalize_paths(task.allowed_paths)) for task in tasks]
        board = self.ledger.save_board(TaskBoard(run_id=run_id, tasks=normalized))
        self._event(run_id, "board.updated", actor, payload=board.to_dict())
        return board

    def runnable_tasks(self, run_id: str) -> list[BoardTask]:
        board = self.ledger.get_board(run_id)
        if board is None:
            return []
        accepted = {task.id for task in board.tasks if task.status in ("accepted", "integrated")}
        return sorted(
            (task for task in board.tasks
             if task.status in ("queued", "runnable") and accepted.issuperset(task.depends_on)),
            key=lambda task: (-task.priority, task.id),
        )

    def claim_write_scope(
        self,
        run_id: str,
        task_id: str,
        attempt_id: str,
        workspace: str,
        paths: list[str],
        *,
        lease_secs: float = 3600.0,
    ) -> WriteClaim:
        normalized = _normalize_paths(paths)
        if not math.isfinite(lease_secs) or lease_secs <= 0:
            raise MemoryValidationError("Write claim requires a finite positive lease")
        board = self.ledger.get_board(run_id)
        if board is not None:
            task = next((task for task in board.tasks if task.id == task_id), None)
            if task is None:
                raise MemoryValidationError(f"Unknown board task: {task_id!r}")
            allowed = _normalize_paths(task.allowed_paths)
            if allowed and _scope_search(normalized, allowed, outside=True):
                raise MemoryValidationError(f"Write claim {paths!r} exceeds {task_id!r} scope {allowed!r}")
        return self.ledger.acquire_claim(WriteClaim(
            claim_id=new_id("claim"), run_id=run_id, task_id=task_id, attempt_id=attempt_id,
            workspace=workspace, paths=normalized, lease_expires_at=time.time() + lease_secs,
        ))

    def publish_artifact(
        self,
        run_id: str,
        task_id: str,
        attempt_id: str,
        *,
        base_sha: str,
        subject_sha: str,
        files: list[tuple[str, Path | str]],
        actor: str = "",
    ) -> ArtifactManifest:
        if not run_id or run_id in (".", "..") or any(char in run_id for char in "/\\\0"):
            raise MemoryValidationError(f"Invalid artifact run ID: {run_id!r}")
        run_dir = self.ledger.run_dir(run_id)
        attempt = self.ledger.get_attempt(attempt_id)
        if attempt is not None and (attempt["run_id"], attempt["task_id"]) != (run_id, task_id):
            raise MemoryValidationError(f"Attempt {attempt_id!r} does not belong to {run_id!r}/{task_id!r}")
        workspace = Path(attempt["work_dir"]) if attempt and attempt.get("work_dir") else run_dir
        manifest = ArtifactManifest(new_id("artifact"), run_id, task_id, attempt_id, base_sha, subject_sha)
        artifacts = run_dir / "artifacts"
        if run_dir.is_symlink() or artifacts.is_symlink():
            raise MemoryValidationError(f"Artifact storage contains a symbolic link: {artifacts}")
        artifacts.mkdir(parents=True, exist_ok=True)
        destination = artifacts / manifest.manifest_id

        with TemporaryDirectory(prefix=".publish-", dir=artifacts) as directory:
            staged = Path(directory) / "files"
            staged.mkdir()
            staged_names_cf: set[str] = set()
            for index, (kind, source) in enumerate(files, start=1):
                root, path = _artifact_source(Path(source), workspace, run_dir)
                name = path.name
                if not name:
                    raise MemoryValidationError("Artifact path must name a file")
                while name.casefold() in staged_names_cf or (staged / name).exists():
                    name = f"{index}-{name}"
                staged_names_cf.add(name.casefold())
                sha256, size = _copy_artifact(root, path, staged / name)
                manifest.entries.append(ArtifactEntry(
                    kind=kind, uri=str(destination / name), sha256=sha256, size_bytes=size,
                    media_type=mimetypes.guess_type(name)[0] or "application/octet-stream",
                ))
            staged.rename(destination)
        try:
            manifest_path = self.ledger.save_manifest(manifest)
        except Exception:
            shutil.rmtree(destination)
            raise
        self._event(
            run_id, "artifact.published", actor or task_id, task_id=task_id, attempt_id=attempt_id,
            subject_sha=subject_sha, payload_ref=str(manifest_path), payload=manifest.to_dict(),
        )
        return manifest

    def publish_next(self, checkpoint: NextCheckpoint, *, actor: str = "") -> tuple[Path, NextCheckpoint]:
        _validate_checkpoint(checkpoint)
        path = self.ledger.save_next_checkpoint(checkpoint)
        self._event(
            checkpoint.run_id, "next.published", actor or checkpoint.task_id,
            task_id=checkpoint.task_id, attempt_id=checkpoint.attempt_id, subject_sha=checkpoint.snapshot_sha,
            payload_ref=str(path), payload=checkpoint.to_dict(), event_id=f"next-published-{checkpoint.checkpoint_id}",
        )
        return path, checkpoint

    def resume_from_next(self, checkpoint_id: str, new_attempt_id: str, *, actor: str = "coordinator") -> NextCheckpoint:
        if not checkpoint_id.strip() or not new_attempt_id.strip():
            raise MemoryValidationError("Next consumption requires checkpoint and consumer attempt IDs")
        checkpoint = self.ledger.get_next_checkpoint(checkpoint_id)
        if checkpoint is None:
            raise MemoryValidationError(f"Unknown Next checkpoint: {checkpoint_id!r}")
        _validate_checkpoint(checkpoint)
        checkpoint = self.ledger.consume_next_checkpoint(checkpoint_id, new_attempt_id)
        self._event(
            checkpoint.run_id, "next.consumed", actor, task_id=checkpoint.task_id,
            attempt_id=new_attempt_id, subject_sha=checkpoint.snapshot_sha,
            payload={"checkpoint_id": checkpoint_id, "consumer_attempt_id": new_attempt_id},
            event_id=f"next-consumed-{checkpoint_id}",
        )
        return checkpoint

    def submit_verdict(self, verdict: AuditVerdict, *, actor: str = "") -> tuple[Path, AuditVerdict]:
        path = self.ledger.save_verdict(verdict)
        self._event(
            verdict.run_id, "verdict.submitted", actor or verdict.auditor_runner,
            task_id=verdict.task_id, attempt_id=verdict.attempt_id, subject_sha=verdict.subject_sha,
            payload_ref=str(path), payload=verdict.to_dict(), event_id=f"verdict-submitted-{verdict.verdict_id}",
        )
        return path, verdict

    def compare_run_verdict(self, run_id: str, audit_verdict_id: str, mainline_verdict_id: str) -> VerdictComparison:
        independent = self.ledger.get_verdict(audit_verdict_id)
        mainline = self.ledger.get_verdict(mainline_verdict_id)
        for verdict_id, verdict in ((audit_verdict_id, independent), (mainline_verdict_id, mainline)):
            if verdict is None or verdict.run_id != run_id:
                raise MemoryValidationError(f"Verdict {verdict_id!r} was not found in run {run_id!r}")
        comparison = compare_verdicts(mainline, independent)
        self._event(
            run_id, "verdict.compared", "coordinator", task_id=mainline.task_id, subject_sha=comparison.subject_sha,
            payload=comparison.to_dict(),
        )
        return comparison
