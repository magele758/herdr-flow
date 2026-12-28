"""Remote Compute Pool for offloading heavy verify, build, sharded tests, and UI capture.

Pure stdlib Python 3.10+. Keeps AI coding CLIs and credentials on the local control host
while dispatching heavy execution to SSH / WSL2 compute nodes via incremental git bundles,
warm persistent workspace slots, capability routing, circuit breaking, and local fallback.
"""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
import errno
from fnmatch import fnmatchcase
try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from typing import Any, Callable, NamedTuple, Sequence
import uuid

from . import fleet, sre_bridge
from .contracts import (
    ComputeNodeStatus,
    ComputeRunResult,
    FleetNode,
    UiVerifyPolicy,
    VerifyResult,
    compute_pool_config,
    hflow_home,
    strip_sre_token_env,
)
from .sre_bridge import SreReporter

RunCmd = Callable[..., Any]


_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_UNITTEST_FAILURE = re.compile(r"^(?:FAIL|ERROR):\s+(\w+)\s+\(([\w.]+)\)")
_PYTEST_FAILURE = re.compile(r"^FAILED\s+(.+?\.py(?:::[^\[]*?(?:\[.*?\])?)?)(?: - .*|$)")
_PLAYWRIGHT_FAILURE = re.compile(r"^(?:\d+\)\s*)?\[[^\]]+\]\s+›\s+(.+?:\d+)(?::\d+)?(?:\s+›|\s*$)")
_JS_FAILURE = re.compile(r"^FAIL\s+(.+?\.[cm]?[jt]sx?)(?:\s|$)")
_PYTHON = re.compile(r"python(?:3(?:\.\d+)?)?")
_ASSIGNMENT = re.compile(r"[A-Za-z_]\w*=.*")
_SKIP_DIRS = {".git", "venv", "__pycache__", "node_modules", "coverage", "playwright-report", "test-results"}
_SCOPE = {"-s": "--start-directory", "-p": "--pattern", "-t": "--top-level-directory"}
_VALUE_OPTIONS = {
    "unittest": "-k --durations",
    "pytest": "-k -m -c -o -p -W -n -r --numprocesses --dist --tb --capture --color --maxfail "
              "--timeout --junitxml --junit-xml --basetemp --rootdir --confcutdir --cov --cov-report "
              "--durations --durations-min --log-level --log-cli-level --import-mode",
    "jest": "-c -w -t --config --maxWorkers --testNamePattern --testTimeout --setupFilesAfterEnv "
            "--selectProjects --reporters --testEnvironment --maxConcurrency",
    "vitest": "-c -t --config --testNamePattern --project --pool --maxWorkers --minWorkers --reporter "
              "--testTimeout --hookTimeout --environment --mode --dir --root",
    "playwright": "-c -g -j --config --project --grep --grep-invert --workers --reporter --timeout "
                  "--retries --repeat-each --output --trace --browser --max-failures",
}
_FLAG_OPTIONS = {
    "unittest": "-v -q -f -c -b --verbose --quiet --failfast --catch --buffer --locals",
    "pytest": "-q -qq -v -vv -vvv -x -s -ra -rA --disable-warnings --strict-config --strict-markers "
              "--showlocals --no-header --no-summary --continue-on-collection-errors --full-trace "
              "--no-cov --verbose --quiet --exitfirst",
    "jest": "--ci --runInBand -i --verbose --silent --bail --coverage --no-cache --no-watch "
            "--runTestsByPath --passWithNoTests --noStackTrace --detectOpenHandles --forceExit",
    "vitest": "--run --no-watch --coverage --silent --passWithNoTests --no-color --globals "
              "--no-isolate --no-file-parallelism",
    "playwright": "--headed --fully-parallel --quiet --forbid-only --pass-with-no-tests -x",
}


def extract_failed_targets(output: str, *, max_targets: int = 16) -> list[str]:
    """Extract failing identifiers in log order, keeping one entry per target."""
    if max_targets <= 0:
        return []
    targets: dict[str, None] = {}
    for line in _ANSI.sub("", output).splitlines():
        line = line.strip()
        unit = _UNITTEST_FAILURE.match(line)
        playwright = _PLAYWRIGHT_FAILURE.match(line)
        js = _JS_FAILURE.match(line)
        target = ""
        if unit:
            method, name = unit.groups()
            if name.endswith("." + method) or method in {
                "setUpClass", "tearDownClass", "setUpModule", "tearDownModule",
            }:
                target = name
            else:
                target = f"{name}.{method}"
        elif playwright:
            target = playwright[1]
        elif js:
            target = js[1]
        elif pytest := _PYTEST_FAILURE.match(line):
            target = pytest[1]
        if target:
            targets[target] = None
            if len(targets) >= max_targets:
                break
    return list(targets)


def _simple_commands(command: str) -> list[list[str]]:
    """Parse literal words and unquoted &&, declining shell expansion and control flow."""
    parts: list[list[str]] = []
    quote = ""
    escaped = False
    start = 0
    try:
        for index, char in enumerate(command):
            if char in "\r\n\0":
                return []
            if escaped:
                escaped = False
                continue
            if char == "\\" and quote != "'":
                escaped = True
                continue
            if quote:
                if char == quote:
                    quote = ""
                elif quote == '"' and char in ("$", chr(96)):
                    return []
                continue
            if char in "'\"":
                quote = char
            elif char == "&":
                if index < start:
                    continue
                if not command.startswith("&&", index):
                    return []
                parts.append(shlex.split(command[start:index]))
                start = index + 2
            elif char in "$;|<>(){}*?[]~#!" or char == chr(96):
                return []
        parts.append(shlex.split(command[start:]))
    except ValueError:
        return []
    return parts if all(parts) and not escaped else []


@dataclass(frozen=True)
class _TestCommand:
    kind: str
    assignments: tuple[str, ...]
    prefix: tuple[str, ...]
    options: tuple[str, ...]
    selectors: tuple[str, ...]
    scope: dict[str, str] | None

    def targeted(self, targets: Sequence[str], *, python_path: str = "") -> str:
        prefix = list(self.prefix)
        options = list(self.options)
        if self.kind == "jest" and "--runTestsByPath" not in options:
            options.append("--runTestsByPath")
        if self.kind == "vitest" and prefix[-1] != "run" and "--run" not in options:
            prefix.append("run")
        if self.kind == "vitest":
            targets = ["./" + target if target.startswith("-") else target for target in targets]
        if self.kind == "playwright":
            targets = [_playwright_selector(target) for target in targets]
        env = dict(assignment.split("=", 1) for assignment in self.assignments)
        if python_path:
            inherited_path = env.pop("PYTHONPATH", None)
        assignments = [f"{key}={shlex.quote(value)}" for key, value in env.items()]
        if python_path:
            value = shlex.quote(python_path)
            if inherited_path is None:
                value += chr(36) + '{PYTHONPATH:+:"$PYTHONPATH"}'
            elif inherited_path:
                value = shlex.quote(f"{python_path}:{inherited_path}")
            assignments.append("PYTHONPATH=" + value)
        delimiter = [] if self.kind in {"vitest", "playwright"} else ["--"]
        return " ".join([*assignments, shlex.join([*prefix, *options, *delimiter, *targets])])


def _playwright_selector(target: str) -> str:
    path, colon, line = target.rpartition(":")
    if not colon or not line.isdigit():
        path, colon, line = target, "", ""
    # Playwright removes the trailing :line before compiling the file regex.
    path = path.replace("\\", "/")
    root = "" if path.startswith("/") else r"(?:^|/)"
    return root + re.escape(path) + "$" + colon + line


def _test_command(words: Sequence[str]) -> _TestCommand | None:
    index = 0
    while index < len(words) and _ASSIGNMENT.fullmatch(words[index]):
        index += 1
    argv = words[index:]
    if not argv:
        return None
    executable = Path(argv[0]).name
    kind, prefix_length = executable, 1
    if _PYTHON.fullmatch(executable) and tuple(argv[1:2]) == ("-m",) and len(argv) >= 3:
        kind, prefix_length = argv[2], 3
    elif executable == "npx" and len(argv) >= 2:
        prefix_length = 3 if tuple(argv[1:2]) == ("--no-install",) else 2
        if len(argv) < prefix_length:
            return None
        kind = argv[prefix_length - 1]
    elif executable not in {"pytest", "py.test", "jest", "vitest", "playwright"}:
        return None
    if kind == "playwright":
        if tuple(argv[prefix_length:prefix_length + 1]) != ("test",):
            return None
        prefix_length += 1
    if kind == "vitest" and tuple(argv[prefix_length:prefix_length + 1]) == ("run",):
        prefix_length += 1
    kind = "pytest" if kind == "py.test" else kind
    if kind not in _VALUE_OPTIONS:
        return None
    args = list(argv[prefix_length:])
    discovery = kind == "unittest" and args[:1] == ["discover"]
    scope_options = {**_SCOPE, **{name: name for name in _SCOPE.values()}} if discovery else {}
    scope: dict[str, str] = {}
    value_options = _VALUE_OPTIONS[kind].split()
    flag_options = _FLAG_OPTIONS[kind].split()
    options: list[str] = []
    selectors: list[str] = []
    remaining = iter(args[1:] if discovery else args)
    for arg in remaining:
        if arg == "--":
            selectors.extend(remaining)
            break
        if not arg.startswith("-"):
            selectors.append(arg)
            continue
        name, equals, value = arg.partition("=")
        if name in scope_options:
            value = value if equals else next(remaining, "")
            if not value:
                return None
            scope[scope_options[name]] = value
        elif name in flag_options or (equals and name in value_options):
            options.append(arg)
        elif name in value_options:
            value = next(remaining, "")
            if not value:
                return None
            options.extend((arg, value))
        else:
            return None
    if discovery:
        if len(selectors) > 3:
            return None
        for name, value in zip(_SCOPE.values(), selectors):
            scope.setdefault(name, value)
        selectors.clear()
    return _TestCommand(kind, tuple(words[:index]), tuple(argv[:prefix_length]),
                        tuple(options), tuple(selectors), scope if discovery else None)


def build_rerun_command(command: str, failed_targets: Sequence[str]) -> str | None:
    """Build a targeted fail-first rerun command for supported test runners."""
    parts = _simple_commands(command)
    test = _test_command(parts[0]) if len(parts) == 1 else None
    targets = list(dict.fromkeys(target for target in failed_targets if target and "\0" not in target))
    if not test or not targets:
        return None
    scope = test.scope or {}
    python_path = scope.get("--top-level-directory", scope.get("--start-directory", ""))
    if python_path == "." or (
        "--top-level-directory" not in scope and re.fullmatch(r"\w+(?:\.\w+)+", python_path)
    ):
        python_path = ""
    return test.targeted(targets, python_path=python_path)


def _workspace_path(root: Path, value: str) -> Path | None:
    path = root / value
    resolved = path.resolve()
    if not resolved.is_relative_to(root) or resolved != Path(os.path.abspath(path)):
        return None
    return resolved


def _candidate_files(start: Path, *, packages_only: bool) -> list[Path]:
    result = []
    for dirname, dirs, files in os.walk(start):
        parent = Path(dirname)
        dirs[:] = [
            name for name in sorted(dirs) if not name.startswith(".") and name not in _SKIP_DIRS
            and (not packages_only or (parent / name / "__init__.py").is_file())
        ]
        if packages_only and "__init__.py" in files:
            init = parent / "__init__.py"
            # Package hooks can alter collection and suppress recursion.
            if init.is_symlink() or re.search(r"\bload_tests\b", init.read_text(errors="replace")):
                return []
        result.extend(parent / name for name in files if not (parent / name).is_symlink())
    return result


def _test_file(path: Path, kind: str, pattern: str) -> bool:
    name = path.name
    if kind == "unittest":
        return name.endswith(".py") and path.stem.isidentifier() and fnmatchcase(name, pattern)
    if kind == "pytest":
        return fnmatchcase(name, "test_*.py") or fnmatchcase(name, "*_test.py")
    if not re.fullmatch(r"\.[cm]?[jt]sx?", path.suffix):
        return False
    return path.stem.endswith((".test", ".spec")) or (kind == "jest" and "__tests__" in path.parts)


@dataclass(frozen=True)
class _ShardCheck:
    test: _TestCommand | None
    targets: tuple[str, ...]
    python_path: str = ""

    def command(self, targets: Sequence[str]) -> str:
        if not self.test:
            return targets[0]
        if self.test.kind == "unittest":
            targets = [".".join(Path(name).relative_to(self.python_path or ".").with_suffix("").parts)
                       for name in targets]
        return self.test.targeted(targets, python_path=self.python_path)


def _discover_check(root: Path, test: _TestCommand) -> _ShardCheck | None:
    if test.kind == "unittest" and test.scope is None:
        return None
    # Filters and custom collection scopes can change which files the runner discovers.
    unsafe_options = {
        "pytest": {"-k", "-m", "-c", "-o", "--rootdir", "--pyargs"},
        "jest": {"-t", "-c", "--testNamePattern", "--config", "--selectProjects"},
        "vitest": {"-t", "-c", "--testNamePattern", "--config", "--root", "--dir", "--project"},
        "playwright": {"-g", "-c", "--grep", "--grep-invert", "--project", "--config"},
    }
    if any(option.partition("=")[0] in unsafe_options.get(test.kind, ()) for option in test.options):
        return None
    scope = test.scope or {}
    start_name = scope.get("--start-directory", ".")
    start = _workspace_path(root, start_name)
    default_top = start
    if (test.kind == "unittest" and (not start or not start.is_dir())
            and re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+", start_name)):
        start = _workspace_path(root, start_name.replace(".", "/"))
        default_top = root
    if not start or not start.is_dir():
        return None
    top = _workspace_path(root, scope.get("--top-level-directory", str(default_top or start)))
    if not top or not start.is_relative_to(top):
        return None
    if test.kind == "unittest" and top != start and not (start / "__init__.py").is_file():
        return None
    pattern = scope.get("--pattern", "test*.py")
    candidates: set[Path] = set()
    for selector in test.selectors or [str(start)]:
        path = _workspace_path(root, selector)
        if path and path.is_dir():
            candidates.update(candidate for candidate in _candidate_files(path, packages_only=test.kind == "unittest")
                              if _test_file(candidate.relative_to(root), test.kind, pattern))
        elif path and path.is_file() and (
            (test.kind == "pytest" and path.suffix == ".py")
            or (test.kind not in {"pytest", "unittest"} and re.fullmatch(r"\.[cm]?[jt]sx?", path.suffix))
        ):
            candidates.add(path)
        else:
            return None
    targets = tuple(sorted(path.relative_to(root).as_posix() for path in candidates))
    if test.kind == "vitest":
        # Vitest uses case-insensitive substring matching for its file filters.
        filters = [target.casefold() for target in targets]
        if any(a in b for i, a in enumerate(filters) for j, b in enumerate(filters) if i != j):
            return None
    python_path = top.relative_to(root).as_posix() if test.kind == "unittest" and top != root else ""
    return _ShardCheck(test, targets, python_path) if targets else None


def _assignment_words(words: Sequence[str]) -> str:
    assignments = []
    for index, word in enumerate(words):
        if not _ASSIGNMENT.fullmatch(word):
            return " ".join([*assignments, shlex.join(words[index:])])
        key, value = word.split("=", 1)
        assignments.append(f"{key}={shlex.quote(value)}")
    return " ".join(assignments)


def _independent_check(words: Sequence[str]) -> bool:
    argv = [word for word in words if not _ASSIGNMENT.fullmatch(word)]
    if not argv:
        return False
    executable = Path(argv[0]).name
    if executable in {"ruff", "mypy", "eslint", "tsc", "shellcheck", "pyright"}:
        return True
    return executable in {"make", "npm", "yarn", "pnpm", "cargo", "go", "uv"} and bool(
        {"check", "lint", "test", "typecheck", "verify"}.intersection(argv[1:3])
    )


def _norm_rel_selector(path: str) -> str:
    """Normalize leading './' segments without corrupting hidden names (.tests) or '..'."""
    text = str(path or "").strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    while len(text) > 1 and text.endswith("/"):
        text = text[:-1]
    return text


def targets_within_command_scope(command: str, targets: Sequence[str]) -> bool:
    """True when fail-first targets belong to ``command``'s path/node selectors (if any)."""
    if not targets:
        return False
    words_list = _simple_commands(command)
    if len(words_list) != 1:
        return True
    test = _test_command(words_list[0])
    if test is None or test.kind == "unittest" or not test.selectors:
        return True
    norm_selectors: list[tuple[str, str]] = []
    for sel in test.selectors:
        raw_sel = str(sel or "").strip()
        if test.kind == "pytest" and "::" in raw_sel:
            file_part, node_part = raw_sel.split("::", 1)
            norm_selectors.append((_norm_rel_selector(file_part), node_part))
            continue
        clean = _norm_rel_selector(raw_sel)
        if not clean or clean == ".":
            return True
        norm_selectors.append((clean, ""))
    for target in targets:
        raw = str(target or "").strip()
        if test.kind == "pytest":
            path_part, has_node, target_node = raw.partition("::")
            norm_target = _norm_rel_selector(path_part)
            matched = False
            for sel_path, sel_node in norm_selectors:
                if sel_node:
                    if norm_target == sel_path and has_node and (
                        target_node == sel_node
                        or target_node.startswith(sel_node + "::")
                        or target_node.startswith(sel_node + "[")
                    ):
                        matched = True
                        break
                elif norm_target == sel_path or norm_target.startswith(sel_path + "/"):
                    matched = True
                    break
            if not matched:
                return False
        else:
            if test.kind == "playwright":
                path_part, colon, line = raw.rpartition(":")
                path_part = path_part if (colon and line.isdigit()) else raw
            else:
                path_part = raw
            norm_target = _norm_rel_selector(path_part)
            if not any(norm_target == sel_path or norm_target.startswith(sel_path + "/") for sel_path, _ in norm_selectors):
                return False
    return True


def _committed_init_has_load_tests(
    work_dir: str,
    revision: str,
    init_files: Sequence[str],
    *,
    dir_prefixes: Sequence[str] = (),
) -> bool:
    """Return True if committed unittest tree has symlinked package/init files or load_tests hooks."""
    rev = (_git_text(work_dir, "rev-parse", "--verify", "--end-of-options", f"{revision or 'HEAD'}^{{commit}}") or "").strip()
    if not rev:
        return True
    # Unittest follows symlinks when loading packages/initializers, so refuse sharding if any
    # committed symlink lives inside the discovered unittest directories.
    tree_text = _git_text(work_dir, "ls-tree", "-r", "-z", "--end-of-options", rev)
    if tree_text is None:
        return True
    prefixes = [p.strip("/") for p in dir_prefixes]
    for record in tree_text.split("\0"):
        if not record:
            continue
        meta, sep, rel = record.partition("\t")
        if not sep or not rel:
            continue
        if meta.split(" ", 1)[0] != "120000":
            continue
        if not prefixes or any(not p or rel == p or rel.startswith(p + "/") for p in prefixes):
            return True
    if not init_files:
        return False
    try:
        proc = subprocess.run(
            ["git", "-C", work_dir, "grep", "-q", "-w", "load_tests", rev, "--", *init_files],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            timeout=30, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return True
    return proc.returncode != 1


def _discover_check_from_tree(
    root: Path,
    test: _TestCommand,
    present: set[str],
    *,
    work_dir: str = "",
    subject_sha: str = "",
) -> _ShardCheck | None:
    """Discover shardable test targets directly from committed Git paths (``present``)."""
    if test.kind == "unittest" and test.scope is None:
        return None
    unsafe_options = {
        "pytest": {"-k", "-m", "-c", "-o", "--rootdir", "--pyargs"},
        "jest": {"-t", "-c", "--testNamePattern", "--config", "--selectProjects"},
        "vitest": {"-t", "-c", "--testNamePattern", "--config", "--root", "--dir", "--project"},
        "playwright": {"-g", "-c", "--grep", "--grep-invert", "--project", "--config"},
    }
    if any(option.partition("=")[0] in unsafe_options.get(test.kind, ()) for option in test.options):
        return None
    norm_present = {p.lstrip("./") for p in present if p and not p.startswith("/")}
    dirs: set[str] = {""}
    for rel in norm_present:
        parts = Path(rel).parts[:-1]
        for idx in range(1, len(parts) + 1):
            dirs.add("/".join(parts[:idx]))

    def _rel_posix(raw_path: str) -> str | None:
        candidate = _workspace_path(root, raw_path)
        if candidate is None:
            return None
        try:
            rel = candidate.relative_to(root).as_posix()
        except ValueError:
            return None
        return "" if rel == "." else rel.strip("/")

    scope = test.scope or {}
    start_name = scope.get("--start-directory", ".")
    start_rel = _rel_posix(start_name)
    default_top_rel = start_rel
    if (test.kind == "unittest" and (start_rel is None or start_rel not in dirs)
            and re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+", start_name)):
        start_rel = _rel_posix(start_name.replace(".", "/"))
        default_top_rel = ""
    if start_rel is None or start_rel not in dirs:
        return None
    top_rel = _rel_posix(scope["--top-level-directory"]) if "--top-level-directory" in scope else default_top_rel
    if top_rel is None:
        return None
    if top_rel and start_rel != top_rel and not start_rel.startswith(top_rel + "/"):
        return None
    if test.kind == "unittest" and top_rel != start_rel:
        init_file = f"{start_rel}/__init__.py" if start_rel else "__init__.py"
        if init_file not in norm_present:
            return None

    def _under_dir(rel_file: str, base_dir: str) -> bool:
        if not base_dir:
            return True
        return rel_file.startswith(base_dir + "/")

    def _pkg_valid(rel_file: str, base_dir: str) -> bool:
        if test.kind != "unittest":
            return True
        sub = rel_file[len(base_dir) + 1:] if base_dir else rel_file
        parent_parts = Path(sub).parts[:-1]
        prefix = base_dir
        for part in parent_parts:
            if part in _SKIP_DIRS or part.startswith("."):
                return False
            prefix = f"{prefix}/{part}" if prefix else part
            if f"{prefix}/__init__.py" not in norm_present:
                return False
        return True

    def _skip_dir_in_path(rel_file: str, base_dir: str) -> bool:
        sub = rel_file[len(base_dir) + 1:] if base_dir else rel_file
        return any(part in _SKIP_DIRS or part.startswith(".") for part in Path(sub).parts[:-1])

    pattern = scope.get("--pattern", "test*.py")
    candidates: set[str] = set()
    init_files: set[str] = set()
    dir_prefixes: list[str] = []
    selectors = list(test.selectors) if test.selectors else [start_rel or "."]
    for selector in selectors:
        sel_rel = _rel_posix(selector)
        if sel_rel is None:
            return None
        if sel_rel in norm_present:
            suffix = Path(sel_rel).suffix
            if ((test.kind == "pytest" and suffix == ".py")
                    or (test.kind not in {"pytest", "unittest"} and re.fullmatch(r"\.[cm]?[jt]sx?", suffix))):
                candidates.add(sel_rel)
            else:
                return None
        elif sel_rel in dirs:
            dir_prefixes.append(sel_rel)
            for rel_file in norm_present:
                if not _under_dir(rel_file, sel_rel):
                    continue
                if _skip_dir_in_path(rel_file, sel_rel) or not _pkg_valid(rel_file, sel_rel):
                    continue
                if test.kind == "unittest" and Path(rel_file).name == "__init__.py":
                    init_files.add(rel_file)
                if _test_file(Path(rel_file), test.kind, pattern):
                    candidates.add(rel_file)
        else:
            return None
    if test.kind == "unittest":
        if _committed_init_has_load_tests(
            work_dir or str(root), subject_sha or "HEAD", sorted(init_files), dir_prefixes=dir_prefixes,
        ):
            return None
    targets = tuple(sorted(candidates))
    if test.kind == "vitest":
        filters = [target.casefold() for target in targets]
        if any(a in b for i, a in enumerate(filters) for j, b in enumerate(filters) if i != j):
            return None
    python_path = top_rel if test.kind == "unittest" and top_rel else ""
    return _ShardCheck(test, targets, python_path) if targets else None


def _discover_checks(
    work_dir: str,
    command: str,
    *,
    present: set[str] | None = None,
    subject_sha: str = "",
) -> list[_ShardCheck]:
    root = Path(work_dir).resolve()
    words_list = _simple_commands(command)
    checks: list[_ShardCheck] = []
    try:
        for words in words_list:
            test = _test_command(words)
            if test:
                check = (
                    _discover_check_from_tree(root, test, present, work_dir=work_dir, subject_sha=subject_sha)
                    if present is not None
                    else _discover_check(root, test)
                )
            else:
                check = None
            if check:
                checks.append(check)
            elif len(words_list) > 1 and (test or _independent_check(words)):
                checks.append(_ShardCheck(None, (_assignment_words(words),)))
            else:
                return []
    except (OSError, RuntimeError, ValueError):
        return []
    return checks


def discover_shardable_targets(work_dir: str, command: str) -> tuple[str, list[str]]:
    """Inspect a verification command and return (runner_kind, target_list) when shardable."""
    checks = _discover_checks(work_dir, command)
    if not checks:
        return "", []
    test = checks[0].test
    kind = test.kind if len(checks) == 1 and test else "chain"
    return kind, [target for check in checks for target in check.targets]


def _git_text(work_dir: str, *args: str) -> str | None:
    try:
        proc = subprocess.run(
            ["git", "-C", work_dir, *args],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=30, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return (proc.stdout or b"").decode("utf-8", errors="replace")


def worktree_has_uncommitted_edits(work_dir: str) -> bool:
    """True when ``work_dir`` is inside a Git worktree that ``status`` reports as dirty."""
    top = _git_text(work_dir, "rev-parse", "--show-toplevel")
    if not top:
        return False
    try:
        root = Path(top.strip()).resolve()
        work = Path(work_dir).resolve()
        if root != work and root not in work.parents:
            return False
    except OSError:
        return False
    status = _git_text(work_dir, "status", "--porcelain", "--untracked-files=normal")
    return bool(status and status.strip())


def remote_checkout_ignores_dirty_edits(work_dir: str, subject_sha: str) -> bool:
    """Remote HEAD checkouts do not contain uncommitted edits in ``work_dir``."""
    if not worktree_has_uncommitted_edits(work_dir):
        return False
    subject = (subject_sha or "").strip()
    if not subject or subject.lower() == "head":
        return True
    head = (_git_text(work_dir, "rev-parse", "--verify", "HEAD^{commit}") or "").strip().lower()
    if not head:
        return False
    resolved = (
        _git_text(work_dir, "rev-parse", "--verify", "--end-of-options", f"{subject}^{{commit}}")
        or ""
    ).strip().lower()
    return bool(resolved) and resolved == head


def committed_paths(work_dir: str, subject_sha: str) -> set[str] | None:
    """Regular-file paths in the commit relative to ``work_dir``, or None if Git cannot answer."""
    revision = (subject_sha or "HEAD").strip() or "HEAD"
    # Without --full-tree, git -C work_dir ls-tree already outputs paths relative to work_dir.
    text = _git_text(work_dir, "ls-tree", "-r", "-z", "--end-of-options", revision)
    if text is None:
        return None
    paths: set[str] = set()
    for record in text.split("\0"):
        if not record:
            continue
        meta, sep, rel = record.partition("\t")
        if not sep or not rel:
            continue
        mode = meta.split(" ", 1)[0]
        # Skip symlinks (120000) and submodules/gitlinks (160000).
        if mode not in {"100644", "100755"}:
            continue
        paths.add(rel)
    return paths


def _checks_present_at(checks: list[_ShardCheck], present: set[str] | None) -> list[_ShardCheck]:
    if present is None:
        return checks
    limited: list[_ShardCheck] = []
    for check in checks:
        if check.test is None:
            limited.append(check)
            continue
        targets = tuple(target for target in check.targets if target in present)
        if not targets:
            # Never silently drop a check from a command chain.
            return []
        limited.append(_ShardCheck(check.test, targets, check.python_path))
    return limited


def build_sharded_commands(
    work_dir: str,
    command: str,
    shard_count: int,
    *,
    present: set[str] | None = None,
    subject_sha: str = "",
) -> list[tuple[str, str]]:
    """Split a shardable test command into balanced (shard_id, command) pairs."""
    if shard_count < 1:
        return []
    checks = _checks_present_at(
        _discover_checks(work_dir, command, present=present, subject_sha=subject_sha),
        present,
    )
    if not checks:
        return []
    count = min(shard_count, sum(len(check.targets) for check in checks))
    shards: list[list[str]] = [[] for _ in range(count)]
    offset = 0
    for check in checks:
        for index, shard in enumerate(shards):
            targets = check.targets[(index - offset) % count::count]
            if targets:
                shard.append(check.command(targets))
        offset += len(check.targets)
    return [(f"shard-{index}", " && ".join(shard)) for index, shard in enumerate(shards, 1)]


_COMMAND_MARKER = "HFLOW_COMPUTE_RESULT="
_CAPTURE_MARKER = "HFLOW_COMPUTE_CAPTURE="
_TAIL_LIMIT = 8000
_ARTIFACT_LIMIT = 100 * 1024 * 1024
_GIT_ID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_ENV_ERROR = re.compile(
    r"no space left on device|disk quota exceeded|read-only file system|"
    r"error: (?:Wsl/|WSL_E_)|(?:^|\n)ssh: |"
    r"(?:^|\n)(?:/bin/sh|bash): .*: (?:command )?not found",
    re.IGNORECASE,
)
_REMOTE_PATH_SETUP = 'export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"\n'

# Python's start_new_session uses setsid on POSIX, including macOS without the setsid CLI.
_SUPERVISOR = r"""
import glob
import json
import os
import signal
import socket
import subprocess
import sys
import time

command, timeout, remote, updates, marker = sys.argv[1:]
env = dict(os.environ, **json.loads(updates))
if remote == "1":
    home = os.path.expanduser("~")
    versions = []
    nvm = env.get("NVM_DIR") or os.path.join(home, ".nvm")
    for node in glob.glob(os.path.join(nvm, "versions", "node", "v*", "bin", "node")):
        parts = node.split(os.sep)[-3][1:].split(".")
        if all(part.isdigit() for part in parts):
            versions.append((tuple(map(int, parts)), os.path.dirname(node)))
    paths = [os.path.join(home, ".local", "bin"), "/opt/homebrew/bin", "/usr/local/bin"]
    if versions:
        paths.insert(0, max(versions)[1])
    env["PATH"] = os.pathsep.join((*paths, env.get("PATH", "")))
    modules = os.path.join(home, ".hflow-tools", "pw", "node_modules")
    env["NODE_PATH"] = os.pathsep.join(filter(None, (modules, env.get("NODE_PATH"))))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        env["PORT"] = str(listener.getsockname()[1])

def interrupted(signum, frame):
    raise SystemExit(128 + signum)

def send_group(pid, sig):
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        return False
    return True

for sig in (signal.SIGHUP, signal.SIGTERM, signal.SIGINT):
    signal.signal(sig, interrupted)

child = subprocess.Popen(
    ["/bin/sh", "-c", command], env=env, stdin=subprocess.DEVNULL, start_new_session=True,
)
try:
    try:
        code = child.wait(timeout=float(timeout))
        result = str(code)
    except subprocess.TimeoutExpired:
        code, result = 124, "timeout"
finally:
    if send_group(child.pid, signal.SIGTERM):
        try:
            child.wait(timeout=0.4)
        except subprocess.TimeoutExpired:
            pass
        else:
            time.sleep(0.1)
        send_group(child.pid, signal.SIGKILL)
        child.wait()
print("\n" + marker + result, file=sys.stderr, flush=True)
sys.exit(code if code >= 0 else 128 - code)
"""

_CAPTURE_MODE_B = r"""
from dataclasses import fields
import json
import os
import runpy
import shutil
import sys

try:
    from hflow.ui_verify import capture_ui
except ModuleNotFoundError:
    binary = shutil.which("hflow")
    if not binary:
        raise SystemExit(127)
    runpy.run_path(binary, run_name="hflow_compute_capture")
    from hflow.ui_verify import capture_ui
from hflow.contracts import UiVerifyPolicy

data = json.loads(sys.argv[1])
policy = UiVerifyPolicy(**{f.name: data[f.name] for f in fields(UiVerifyPolicy) if f.name in data})
result = capture_ui(policy, work_dir=os.getcwd(), output_dir=os.environ["HFLOW_UI_VERIFY_DIR"],
                    subject_sha=sys.argv[2])
if result.output_tail:
    print(result.output_tail, file=sys.stderr)
print(sys.argv[3] + json.dumps({"reason": result.reason, "telemetry": result.telemetry}),
      file=sys.stderr, flush=True)
raise SystemExit(0 if result.status == "captured" else 1)
"""


def _kill_pgroup(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.kill()
        except (ProcessLookupError, PermissionError, OSError):
            return
    try:
        proc.wait(timeout=1)
    except subprocess.TimeoutExpired:
        pass


def _popen_interruptible(
    argv: Sequence[str],
    timeout: float,
    *,
    cwd: str | None,
    env: dict[str, str] | None,
    input: bytes | None,
    stdin: Any,
    stdout: Any,
    stop_event: threading.Event | None,
) -> subprocess.CompletedProcess:
    """Run ``argv`` in its own session and SIGKILL the group when stop or timeout hits."""
    if stop_event is not None and stop_event.is_set():
        raise OSError("aborted")
    proc = subprocess.Popen(
        list(argv),
        cwd=cwd,
        env=env,
        stdin=subprocess.PIPE if input is not None else (stdin if stdin is not None else subprocess.DEVNULL),
        stdout=stdout if stdout is not None else subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    holder: dict[str, Any] = {}

    def _communicate() -> None:
        try:
            holder["result"] = proc.communicate(input=input)
        except Exception as exc:
            holder["error"] = exc

    thread = threading.Thread(target=_communicate, daemon=True)
    thread.start()
    deadline = time.monotonic() + max(0.0, float(timeout))
    aborted = False
    timed_out = False
    try:
        while thread.is_alive():
            if stop_event is not None and stop_event.is_set():
                aborted = True
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            if stop_event is not None:
                if stop_event.wait(min(0.1, remaining)):
                    aborted = True
                    break
            else:
                time.sleep(min(0.1, remaining))
        if aborted or timed_out:
            _kill_pgroup(proc)
    except BaseException:
        _kill_pgroup(proc)
        raise
    finally:
        thread.join(1.0)
    if "error" in holder:
        raise holder["error"]
    out, err = holder.get("result", (None, None))
    if timed_out and not aborted:
        raise subprocess.TimeoutExpired(list(argv), timeout, output=out, stderr=err)
    if aborted:
        raise OSError("aborted")
    code = proc.returncode if proc.returncode is not None else proc.wait(timeout=1)
    return subprocess.CompletedProcess(list(argv), int(code), out, err)


def _text(data: str | bytes | None) -> str:
    return data.decode("utf-8", "replace") if isinstance(data, bytes) else data or ""


def _fields(proc: Any) -> tuple[int, str, str]:
    return int(proc.returncode), _text(proc.stdout), _text(proc.stderr)


def _output(stdout: str, stderr: str) -> str:
    return "\n".join(part for part in (stdout.rstrip(), stderr.rstrip()) if part)


def _tagged(text: str, prefix: str) -> tuple[str, str]:
    result = ""
    lines = []
    for line in text.splitlines():
        if line.startswith(prefix):
            result = line[len(prefix):]
        else:
            lines.append(line)
    return "\n".join(lines), result


def _remote_path(path: str) -> str:
    return '"$HOME"/' + shlex.quote(path[2:])


def _fingerprint(node: ComputeNodeStatus | None) -> str:
    if node is None:
        return f"Python {platform.python_version()} / {platform.system()} {platform.machine()}"
    return " / ".join(
        part for part in (node.os, node.arch, node.wsl_distro, ",".join(sorted(node.capabilities))) if part
    )


def _supervised(command: str, timeout: int, env: dict[str, str] | None, *, remote: bool) -> list[str]:
    return [
        "python3" if remote else sys.executable, "-I", "-c", _SUPERVISOR, command, str(timeout),
        "1" if remote else "0", json.dumps(env or {}), _COMMAND_MARKER,
    ]


class _Workspace(NamedTuple):
    subject_sha: str
    common_dir: Path
    relative_dir: str
    slug: str


def _repo_slug(common_dir: Path) -> str:
    name = common_dir.parent.name if common_dir.name == ".git" else common_dir.stem
    name = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-._")[:80] or "repo"
    digest = hashlib.sha256(os.fsencode(common_dir)).hexdigest()[:12]
    return f"{name}-{digest}"


def _archive_member(name: str) -> str:
    return name.removeprefix("./")


def _is_recording(name: str) -> bool:
    return re.fullmatch(r"recording\.[A-Za-z0-9]{1,10}", name) is not None


def _is_frame(name: str) -> bool:
    return re.fullmatch(r"keyframes/[^/\\:\x00]+\.(?:png|jpe?g|webp)", name, re.IGNORECASE) is not None


def _unpack_capture(data: bytes, output_dir: Path) -> tuple[str, list[str], str]:
    """Validate and stage capture files before publishing them into the local output directory."""
    output_dir.mkdir(parents=True, exist_ok=True)
    if output_dir.is_symlink() or (output_dir / "keyframes").is_symlink():
        raise ValueError("capture output directory contains a symlink")
    with tempfile.TemporaryDirectory(prefix=".compute-capture-", dir=output_dir) as tmp:
        staging = Path(tmp)
        seen: set[str] = set()
        total = 0
        with tarfile.open(fileobj=io.BytesIO(data), mode="r|gz") as archive:
            for member in archive:
                name = _archive_member(member.name)
                if member.isdir() and name in {".", "", "keyframes"}:
                    continue
                if (not member.isfile() or name in seen or len(seen) >= 256 or member.size < 0
                        or not (_is_recording(name) or _is_frame(name) or name == "telemetry.json")):
                    raise ValueError("unexpected capture archive member")
                total += member.size
                if total > _ARTIFACT_LIMIT:
                    raise ValueError("capture archive exceeds size limit")
                source = archive.extractfile(member)
                if source is None:
                    raise ValueError("unreadable capture archive member")
                seen.add(name)
                target = staging / name
                target.parent.mkdir(parents=True, exist_ok=True)
                with source, target.open("wb") as destination:
                    shutil.copyfileobj(source, destination)
        for name in sorted(seen):
            target = output_dir / name
            target.parent.mkdir(parents=True, exist_ok=True)
            (staging / name).replace(target)

    videos = sorted((name for name in seen if _is_recording(name)),
                    key=lambda name: (name != "recording.mp4", name != "recording.webm", name))
    frames = sorted(str(output_dir / name) for name in seen if _is_frame(name))
    return (
        str(output_dir / videos[0]) if videos else "",
        frames,
        str(output_dir / "telemetry.json") if "telemetry.json" in seen else "",
    )


class ComputePool:
    """Slot-aware, capability-routed SSH/WSL2 compute pool with circuit breaking and fallback."""

    def __init__(
        self,
        *,
        config: dict[str, Any] | None = None,
        nodes: list[FleetNode] | None = None,
        run_cmd: RunCmd | None = None,
        sre_reporter: SreReporter | None = None,
    ) -> None:
        self.config = compute_pool_config(config)
        self._nodes = list(nodes) if nodes is not None else None
        self._injected_nodes = nodes is not None
        self._run_cmd = run_cmd
        self._sre_reporter = sre_reporter if sre_reporter is not None else sre_bridge.get_default_reporter()
        # Allow the slot release and the resulting breaker transition to share a critical section.
        self._lock = threading.RLock()
        self._pending_sre_events: deque[tuple[Any, ...]] = deque()
        self._sre_dispatch_lock = threading.Lock()
        self._slots_cv = threading.Condition(self._lock)
        self._probe_lock = threading.Lock()
        self._active: dict[str, set[int]] = {}
        self._slot_locks: dict[tuple[str, int], Any] = {}
        self._circuit: dict[str, tuple[float, str]] = {}
        self._tripped_hosts: set[str] = set()
        self._warm: set[tuple[str, str, int]] = set()

    def _call(
        self, argv: Sequence[str], timeout: int, *, cwd: str | None = None,
        env: dict[str, str] | None = None, input: bytes | None = None,
        stdin: Any = None, stdout: Any = None,
        stop_event: threading.Event | None = None,
    ) -> Any:
        if stop_event is not None and stop_event.is_set():
            raise OSError("aborted")
        if self._run_cmd is not None:
            kwargs = {"cwd": cwd, "env": env, "input": input}
            return self._run_cmd(list(argv), timeout=timeout,
                                 **{key: value for key, value in kwargs.items() if value is not None})
        if stop_event is not None:
            return _popen_interruptible(
                argv, timeout, cwd=cwd, env=env, input=input, stdin=stdin, stdout=stdout,
                stop_event=stop_event,
            )
        return subprocess.run(
            list(argv), timeout=timeout, cwd=cwd, env=env, input=input,
            stdin=stdin if stdin is not None else (None if input is not None else subprocess.DEVNULL),
            stdout=stdout if stdout is not None else subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def _ssh(self, node: ComputeNodeStatus | FleetNode, script: str, timeout: int, **kwargs: Any) -> Any:
        build_argv = getattr(fleet, "ssh_argv_for_node", None)
        if build_argv is not None:
            argv = build_argv(node.host_alias, script, wsl_distro=node.wsl_distro, control_master=True)
        elif node.wsl_distro:
            raise OSError("WSL SSH transport is unavailable")
        else:
            argv = ["ssh", *fleet.SSH_BASE_OPTS, "--", node.host_alias, script]
        stop_event = kwargs.pop("stop_event", None)
        return self._call(argv, timeout, stop_event=stop_event, **kwargs)

    @staticmethod
    def _matches(patterns: Sequence[str], *names: str) -> bool:
        return any(fnmatchcase(name.lower(), pattern.lower()) for pattern in patterns for name in names if name)

    def _statuses_locked(self) -> list[ComputeNodeStatus]:
        statuses = []
        seen: set[str] = set()
        for node in self._nodes or ():
            alias = node.host_alias
            names = (alias, node.id, node.hostname or "")
            if node.is_local or alias.lower() == "local" or alias.lower() in seen:
                continue
            if self.config["hosts"] and not self._matches(self.config["hosts"], *names):
                continue
            if self._matches(self.config["exclude_hosts"], *names):
                continue
            seen.add(alias.lower())
            slots = min(max(1, (node.ncpu or 1) // 2), 4)
            if node.os.lower() == "darwin" and (node.mem_free_mb or 0) <= 8192:
                slots = 1
            slots = self.config["max_slots"].get(alias, slots)
            until, error = self._circuit.get(alias, (0.0, ""))
            statuses.append(ComputeNodeStatus(
                host_alias=alias, online=node.online, os=node.os, arch=node.arch,
                wsl_distro=node.wsl_distro or self.config["host_wsl_distros"].get(alias, ""),
                ncpu=node.ncpu, mem_free_mb=node.mem_free_mb, disk_free_mb=node.disk_free_mb,
                load1=node.load1, gpus=list(node.gpus), capabilities=list(node.capabilities),
                max_slots=slots, active_slots=len(self._active.get(alias, ())),
                circuit_open_until=until, last_error=error,
            ))
        return statuses

    def list_nodes(self, *, refresh: bool = False) -> list[ComputeNodeStatus]:
        """Return compute node statuses applying allow/exclude filters and slot caps."""
        if not self._injected_nodes and (self._nodes is None or refresh):
            with self._probe_lock:
                if self._nodes is None or refresh:
                    kwargs = {"run_cmd": self._run_cmd} if self._run_cmd is not None else {}
                    nodes = fleet.probe_fleet(include_local=False, **kwargs)
                    with self._lock:
                        self._nodes = nodes
        with self._lock:
            return self._statuses_locked()

    def _issues(self, node: ComputeNodeStatus, now: float) -> list[str]:
        issues = []
        if not node.online:
            return ["offline"]
        if (node.mem_free_mb or 0) < self.config["min_free_mem_mb"]:
            issues.append("insufficient_memory")
        if (node.disk_free_mb or 0) < self.config["min_free_disk_mb"]:
            issues.append("insufficient_disk")
        if node.circuit_open_until > now:
            issues.append("circuit_open")
        if node.active_slots >= node.max_slots:
            issues.append("slots_full")
        return issues

    def doctor(self, *, notify_sre: bool | None = None) -> dict[str, Any]:
        """Probe configured compute nodes and report toolchains, capacity, and readiness."""
        nodes = self.list_nodes(refresh=True)
        now = time.time()
        rows = []
        for node in nodes:
            issues = self._issues(node, now)
            rows.append({**node.to_dict(), "issues": issues, "ready": not issues})
        ready = sum(row["ready"] for row in rows)
        report: dict[str, Any] = {
            "ok": bool(ready),
            "nodes": rows,
            "ready": ready,
            "total": len(rows),
            "summary": f"{ready}/{len(rows)} compute nodes ready",
        }
        should_notify = notify_sre is True
        if notify_sre is None:
            try:
                should_notify = bool(self._sre_reporter.current_config().get("notify_on_doctor"))
            except Exception:
                should_notify = False
        if should_notify:
            alerts: list[dict[str, Any]] = []
            try:
                results = self._sre_reporter.report_doctor_issues(rows, force=bool(notify_sre))
                if results:
                    alerts = [
                        result.to_dict() if hasattr(result, "to_dict") else dict(result)
                        for result in results
                    ]
            except Exception:
                alerts = []
            if notify_sre is True or alerts:
                report["sre_alerts"] = alerts
        return report

    def _ranked_locked(
        self, preferred_host: str, required: Sequence[str], excluded: Sequence[str], repo_slug: str,
        *, prefer_gui: bool = False,
    ) -> list[ComputeNodeStatus]:
        if preferred_host.lower() == "local":
            return []
        required_caps = {cap.lower() for cap in required}
        now = time.time()
        ranked = []
        for node in self._statuses_locked():
            alias = node.host_alias
            caps = self._node_caps(node)
            if (self._issues(node, now) or self._matches(excluded, alias)
                    or not required_caps.issubset(caps)):
                continue
            affinity = any(host == alias and slug == repo_slug and slot not in self._active.get(alias, ())
                           for host, slug, slot in self._warm)
            preferred = (alias.lower() == preferred_host.lower()
                         or (prefer_gui and ("gui" in caps or node.os.lower() == "darwin")))
            cpus = node.ncpu or 1
            score = (node.active_slots / node.max_slots, not preferred, -int(affinity),
                     (node.load1 or 0.0) / cpus, -cpus, alias)
            ranked.append((score, node))
        return [node for _, node in sorted(ranked, key=lambda entry: entry[0])]

    def select_node(
        self,
        *,
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        exclude_hosts: Sequence[str] = (),
        repo_slug: str = "",
    ) -> ComputeNodeStatus | None:
        """Select the least-loaded eligible healthy compute node matching capabilities."""
        if preferred_host.lower() == "local":
            return None
        self.list_nodes()
        with self._lock:
            ranked = self._ranked_locked(preferred_host, required_capabilities, exclude_hosts, repo_slug)
            return ranked[0] if ranked else None

    @staticmethod
    def _node_caps(node: ComputeNodeStatus) -> set[str]:
        caps = {cap.lower() for cap in node.capabilities}
        if node.os:
            os_low = node.os.strip().lower()
            caps.add(os_low)
            if os_low == "darwin":
                caps.add("macos")
            elif os_low == "macos":
                caps.add("darwin")
        if node.arch:
            caps.add(node.arch.strip().lower())
        if node.wsl_distro:
            caps.add("wsl")
        return caps

    @staticmethod
    def _slot_lock_path(host_alias: str, slot: int) -> Path:
        raw = (host_alias or "remote").strip().lower()
        safe_host = re.sub(r"[^A-Za-z0-9._-]+", "-", raw).strip("-.") or "remote"
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
        return hflow_home() / "compute-slots" / f"{safe_host}-{digest}__slot-{slot}.lock"

    def _try_acquire_slot_lock(self, host_alias: str, slot: int) -> tuple[Any, str]:
        """Acquire a non-blocking cross-process/cross-instance lock for (host, slot).

        Returns ``(handle, state)`` where ``state`` is ``"acquired"``, ``"busy"``
        (held by another caller), or ``"error"`` (cannot safely acquire lock; fail closed).
        """
        if fcntl is None:
            return True, "acquired"
        path = self._slot_lock_path(host_alias, slot)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = path.open("a+", encoding="utf-8")
        except OSError:
            return None, "error"
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return handle, "acquired"
        except BlockingIOError:
            try:
                handle.close()
            except OSError:
                pass
            return None, "busy"
        except OSError as exc:
            try:
                handle.close()
            except OSError:
                pass
            if exc.errno in {errno.EAGAIN, errno.EWOULDBLOCK}:
                return None, "busy"
            if exc.errno in {errno.ENOSYS, errno.EOPNOTSUPP}:
                return True, "acquired"
            return None, "error"

    @staticmethod
    def _release_slot_lock(handle: Any) -> None:
        if handle is None or isinstance(handle, bool):
            return
        try:
            if fcntl is not None:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            handle.close()
        except OSError:
            pass

    def _slot_contention_locked(
        self, preferred: str, required: Sequence[str], excluded: Sequence[str],
    ) -> bool:
        """Caller holds ``self._lock``. True when any eligible node is only full."""
        if preferred.lower() == "local":
            return False
        required_caps = {cap.lower() for cap in required}
        now = time.time()
        for node in self._statuses_locked():
            if self._issues(node, now) != ["slots_full"]:
                continue
            if self._matches(excluded, node.host_alias):
                continue
            if not required_caps.issubset(self._node_caps(node)):
                continue
            return True
        return False

    def _slot_contention(
        self, preferred: str, required: Sequence[str], excluded: Sequence[str],
    ) -> bool:
        """True when a healthy node is only temporarily out of free slots."""
        if preferred.lower() == "local":
            return False
        self.list_nodes()
        with self._lock:
            return self._slot_contention_locked(preferred, required, excluded)

    def _reserve_locked(
        self, preferred: str, capabilities: Sequence[str], excluded: Sequence[str], slug: str,
        *, prefer_gui: bool = False,
    ) -> tuple[tuple[ComputeNodeStatus, int] | None, bool]:
        """Atomically try to reserve a free slot across threads & processes.

        Returns ``(lease, contended)`` where ``contended`` is True when at least one
        eligible healthy node exists whose slots are currently occupied (in-process or
        by another ComputePool instance / process).
        """
        ranked = self._ranked_locked(preferred, capabilities, excluded, slug, prefer_gui=prefer_gui)
        contended = False
        for node in ranked:
            slots = self._active.setdefault(node.host_alias, set())
            ordered_slots = sorted(
                (idx for idx in range(node.max_slots) if idx not in slots),
                key=lambda idx: ((node.host_alias, slug, idx) not in self._warm, idx),
            )
            for slot in ordered_slots:
                lock_handle, lock_state = self._try_acquire_slot_lock(node.host_alias, slot)
                if lock_state == "busy":
                    contended = True
                    continue
                if lock_state != "acquired":
                    continue
                slots.add(slot)
                self._slot_locks[(node.host_alias, slot)] = lock_handle
                return (node, slot), False
        if not contended:
            contended = self._slot_contention_locked(preferred, capabilities, excluded)
        return None, contended

    def _reserve(
        self, preferred: str, capabilities: Sequence[str], excluded: Sequence[str], slug: str,
        *, prefer_gui: bool = False,
    ) -> tuple[ComputeNodeStatus, int] | None:
        if preferred.lower() == "local":
            return None
        self.list_nodes()
        with self._lock:
            lease, _ = self._reserve_locked(preferred, capabilities, excluded, slug, prefer_gui=prefer_gui)
            return lease

    def _release(self, node: ComputeNodeStatus, slot: int) -> None:
        with self._lock:
            self._active.get(node.host_alias, set()).discard(slot)
            lock_handle = self._slot_locks.pop((node.host_alias, slot), None)
            self._release_slot_lock(lock_handle)
            self._slots_cv.notify_all()

    def _trip_locked(
        self,
        node: ComputeNodeStatus,
        error: str,
        *,
        repo_slug: str = "",
        slot: int | None = None,
    ) -> bool:
        alias = node.host_alias
        error_text = str(error or "")
        cooldown_secs = int(self.config["circuit_cooldown_secs"])
        now = time.time()
        prev_until, _ = self._circuit.get(alias, (0.0, ""))
        opened_now = prev_until <= now
        self._circuit[alias] = (now + cooldown_secs, error_text[-512:])
        self._tripped_hosts.add(alias)
        if not opened_now:
            return False
        self._pending_sre_events.append((
            "opened", alias, error_text, cooldown_secs, repo_slug, slot,
        ))
        return True

    def _mark_recovered_locked(
        self,
        node: ComputeNodeStatus,
        *,
        repo_slug: str = "",
        slot: int | None = None,
    ) -> bool:
        alias = node.host_alias
        if alias not in self._tripped_hosts:
            return False
        until, _ = self._circuit.get(alias, (0.0, ""))
        if until > time.time():
            return False
        self._tripped_hosts.discard(alias)
        self._circuit.pop(alias, None)
        self._pending_sre_events.append(("recovered", alias, repo_slug, slot))
        return True

    def _drain_sre_events(self) -> None:
        with self._sre_dispatch_lock:
            while True:
                with self._lock:
                    if not self._pending_sre_events:
                        return
                    event = self._pending_sre_events.popleft()
                try:
                    if event[0] == "opened":
                        _, alias, error, cooldown_secs, repo_slug, slot = event
                        self._sre_reporter.report_circuit_opened(
                            alias, error, cooldown_secs=cooldown_secs,
                            failure_domain="remote_env_error", repo_slug=repo_slug,
                            slot=slot, async_send=True,
                        )
                    else:
                        _, alias, repo_slug, slot = event
                        self._sre_reporter.report_circuit_recovered(
                            alias, repo_slug=repo_slug, slot=slot, async_send=True,
                        )
                except Exception:
                    pass

    def _trip(
        self,
        node: ComputeNodeStatus,
        error: str,
        *,
        repo_slug: str = "",
        slot: int | None = None,
    ) -> None:
        with self._lock:
            self._trip_locked(node, error, repo_slug=repo_slug, slot=slot)
        self._drain_sre_events()

    def _mark_recovered(
        self,
        node: ComputeNodeStatus,
        *,
        repo_slug: str = "",
        slot: int | None = None,
    ) -> None:
        with self._lock:
            self._mark_recovered_locked(node, repo_slug=repo_slug, slot=slot)
        self._drain_sre_events()

    def _git(self, work_dir: str, *args: str, timeout: int) -> Any:
        return self._call(["git", *args], timeout, cwd=work_dir)

    def _workspace(self, work_dir: str, subject_sha: str, timeout: int) -> _Workspace:
        proc = self._git(
            work_dir, "rev-parse", "--path-format=absolute", "--git-common-dir",
            "--show-prefix", "--verify", "--end-of-options", f"{subject_sha or 'HEAD'}^{{commit}}",
            timeout=timeout,
        )
        code, stdout, stderr = _fields(proc)
        parts = stdout.splitlines()
        if code or len(parts) != 3 or not _GIT_ID.fullmatch(parts[-1]):
            raise ValueError(stderr.strip() or "could not resolve a committed Git workspace")
        common = Path(parts[0]).resolve()
        return _Workspace(parts[-1], common, parts[1].rstrip("/"), _repo_slug(common))

    def _work_slug(self, work_dir: str) -> str:
        try:
            return self._workspace(work_dir, "", 5).slug
        except (OSError, subprocess.SubprocessError, ValueError):
            return ""

    def _send_bundle(
        self, node: ComputeNodeStatus | FleetNode, workspace: _Workspace, remote_dir: str,
        base_sha: str, remaining: Callable[[], int],
    ) -> None:
        sha = workspace.subject_sha
        object_format = "--object-format=sha256" if len(sha) == 64 else "--object-format=sha1"
        ref = "refs/heads/hflow-compute"
        script = f"""set -eu
slot={_remote_path(remote_dir)}
mkdir -p "$slot"
if [ ! -d "$slot/.git" ]; then git init -q {object_format} "$slot"; fi
bundle=$(mktemp "$slot/.git/hflow-bundle.XXXXXXXX")
trap 'rm -f "$bundle"' EXIT
trap 'exit 1' HUP INT TERM
cat > "$bundle"
git -C "$slot" bundle unbundle "$bundle" >/dev/null
git -C "$slot" -c core.hooksPath=/dev/null checkout -q --detach -f {sha}
git -C "$slot" clean -ffdx -e node_modules/ -e .venv/ -e target/ -e .pytest_cache/
"""
        with tempfile.TemporaryDirectory(prefix="hflow-compute-bundle-") as tmp:
            stage = Path(tmp) / "bundle.git"
            # A private named ref advertises arbitrary commits without modifying the real repository.
            git_env = dict(os.environ)
            for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
                        "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES"):
                git_env.pop(key, None)
            commands = (
                ["git", "init", "-q", "--bare", object_format, str(stage)],
                ["git", f"--git-dir={stage}", "update-ref", ref, sha],
            )
            for index, argv in enumerate(commands):
                code, out, err = _fields(self._call(argv, remaining(), env=git_env))
                if code:
                    raise OSError(_output(out, err) or "cannot prepare Git bundle")
                if index == 0:
                    info = stage / "objects" / "info"
                    info.mkdir(parents=True, exist_ok=True)
                    (info / "alternates").write_bytes(os.fsencode(workspace.common_dir / "objects") + b"\n")
            revision = f"{base_sha}..{ref}" if base_sha else ref
            argv = ["git", f"--git-dir={stage}", "bundle", "create", "-", revision]
            if self._run_cmd is not None:
                bundle = self._call(argv, remaining(), env=git_env)
                if bundle.returncode:
                    raise OSError(_text(bundle.stderr) or "Git bundle creation failed")
                data = bundle.stdout if isinstance(bundle.stdout, bytes) else bundle.stdout.encode()
                proc = self._ssh(node, _REMOTE_PATH_SETUP + script, remaining(), input=data)
            else:
                with tempfile.TemporaryFile() as bundle_file:
                    result = self._call(argv, remaining(), env=git_env, stdout=bundle_file)
                    if result.returncode:
                        raise OSError(_text(result.stderr) or "Git bundle creation failed")
                    bundle_file.seek(0)
                    proc = self._ssh(node, _REMOTE_PATH_SETUP + script, remaining(), stdin=bundle_file)
            code, out, err = _fields(proc)
            if code:
                raise OSError(_output(out, err) or "remote Git bundle import failed")

    def sync_workspace(
        self,
        node: ComputeNodeStatus | FleetNode,
        work_dir: str,
        *,
        subject_sha: str = "",
        slot: int = 0,
        timeout_secs: int = 120,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
    ) -> dict[str, Any]:
        """Incrementally sync target commit into a warm remote workspace slot via git bundle.

        ``clean_untracked=False`` or ``preserve_build_outputs=True`` skips ``git clean`` only when
        the slot HEAD already equals the target commit; switching commits always cleans.
        """
        deadline = time.monotonic() + timeout_secs

        def remaining() -> int:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("workspace sync timed out")
            return math.ceil(left)

        try:
            if not isinstance(slot, int) or slot < 0:
                raise ValueError("invalid compute slot")
            workspace = self._workspace(work_dir, subject_sha, remaining())
            sha = workspace.subject_sha
            remote_dir = f"~/.hflow-compute/{workspace.slug}/slot-{slot}"
            slot_path = _remote_path(remote_dir)
            probe = f'git -C {slot_path} rev-parse --verify HEAD 2>/dev/null || true'
            code, stdout, stderr = _fields(self._ssh(node, _REMOTE_PATH_SETUP + probe, remaining()))
            if code:
                raise OSError(_output(stdout, stderr) or "remote HEAD probe failed")
            head = stdout.strip()
            base_sha = ""
            if len(head) == len(sha) and _GIT_ID.fullmatch(head):
                if head == sha:
                    base_sha = head
                else:
                    ancestor = self._git(work_dir, "merge-base", "--is-ancestor", head, sha, timeout=remaining())
                    if ancestor.returncode == 0:
                        base_sha = head
            if head == sha:
                clean = f"""set -eu
git -C {slot_path} -c core.hooksPath=/dev/null checkout -q --detach -f {sha}
"""
                if clean_untracked and not preserve_build_outputs:
                    clean += f"git -C {slot_path} clean -ffdx -e node_modules/ -e .venv/ -e target/ -e .pytest_cache/\n"
                code, out, err = _fields(self._ssh(node, _REMOTE_PATH_SETUP + clean, remaining()))
                if code:
                    raise OSError(_output(out, err) or "remote workspace cleanup failed")
            else:
                self._send_bundle(node, workspace, remote_dir, base_sha, remaining)
            with self._lock:
                self._warm.add((node.host_alias, workspace.slug, slot))
            return {"ok": True, "error": "", "remote_dir": remote_dir, "repo_slug": workspace.slug,
                    "relative_dir": workspace.relative_dir, "subject_sha": sha,
                    "base_sha": base_sha, "transferred": head != sha}
        except subprocess.TimeoutExpired:
            return {"ok": False, "error": "workspace sync timed out"}
        except (OSError, ValueError) as exc:
            return {"ok": False, "error": str(exc)}

    @staticmethod
    def _remote_cwd(sync: dict[str, Any]) -> str:
        path = sync["remote_dir"]
        if sync.get("relative_dir"):
            path += "/" + sync["relative_dir"]
        return _remote_path(path)

    @staticmethod
    def _result(
        code: int | None, output: str, started: float, *, node: ComputeNodeStatus | None = None,
        slot: int = 0, completion: str = "", require_completion: bool = False,
    ) -> ComputeRunResult:
        targets = extract_failed_targets(output) if code else []
        transport_error = not completion and (require_completion or code == 255)
        host_error = node is not None and (
            transport_error or code in (126, 127) or (bool(code) and not targets and _ENV_ERROR.search(output))
        )
        if completion == "timeout":
            status, domain = "timeout", "timeout"
        elif code is None or host_error:
            status, domain = "error", "remote_env_error" if node is not None else ""
        elif code:
            status, domain = "fail", "verify_fail"
        else:
            status, domain = "pass", ""
        return ComputeRunResult(
            ok=status == "pass", status=status, exit_code=code, host=node.host_alias if node else "local",
            slot=slot, duration_ms=round((time.monotonic() - started) * 1000), output=output,
            output_tail=output[-_TAIL_LIMIT:], failure_domain=domain, env_fingerprint=_fingerprint(node),
            failed_targets=targets if status == "fail" else [],
        )

    @staticmethod
    def _aborted_result(
        started: float, *, node: ComputeNodeStatus | None = None, slot: int = 0,
    ) -> ComputeRunResult:
        return ComputeRunResult(
            ok=False, status="error", host=node.host_alias if node else "", slot=slot,
            duration_ms=round((time.monotonic() - started) * 1000),
            output="verification aborted", output_tail="verification aborted",
            failure_domain="aborted", env_fingerprint=_fingerprint(node),
        )

    def _execute(
        self, command: str, timeout: int, env: dict[str, str] | None, started: float, *,
        work_dir: str, node: ComputeNodeStatus | None = None, slot: int = 0,
        prelude: str = "", stop_event: threading.Event | None = None,
    ) -> ComputeRunResult:
        argv = _supervised(command, timeout, env, remote=node is not None)
        completion = ""
        try:
            if node is None:
                extra_token_envs: tuple[str, ...] = ()
                if self._sre_reporter is not sre_bridge.get_default_reporter():
                    try:
                        reporter_token_env = self._sre_reporter.current_config().get("token_env")
                    except Exception:
                        reporter_token_env = None
                    if isinstance(reporter_token_env, str):
                        extra_token_envs = (reporter_token_env,)
                local_env = strip_sre_token_env(os.environ, extra_token_envs=extra_token_envs)
                # The supervisor applies the caller's explicit overrides to its child.
                proc = self._call(argv, timeout + 10, cwd=work_dir, env=local_env, stop_event=stop_event)
            else:
                script = f"set -e\n{_REMOTE_PATH_SETUP}cd {work_dir} || exit 126\n{prelude}exec {shlex.join(argv)}"
                # Windows OpenSSH launches commands through a shell with a smaller argument limit.
                if node.wsl_distro:
                    proc = self._ssh(node, "exec /bin/sh -s", timeout + 10, input=script.encode(), stop_event=stop_event)
                else:
                    proc = self._ssh(node, script, timeout + 10, stop_event=stop_event)
        except subprocess.TimeoutExpired as exc:
            code = None
            reason = "remote SSH command timed out" if node else "local command timed out"
            output = _output(_output(_text(exc.stdout), _text(exc.stderr)), reason)
            completion = "" if node else "timeout"
        except OSError as exc:
            code, output = None, str(exc)
        else:
            code, stdout, stderr = _fields(proc)
            stderr, completion = _tagged(stderr, _COMMAND_MARKER)
            output = _output(stdout, stderr)
        if stop_event is not None and stop_event.is_set():
            return self._aborted_result(started, node=node, slot=slot)
        return self._result(code, output, started, node=node, slot=slot,
                            completion=completion, require_completion=self._run_cmd is None)

    def run_command(
        self,
        command: str,
        work_dir: str,
        *,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        timeout_secs: int | None = None,
        env: dict[str, str] | None = None,
        fallback_local: bool | None = None,
        check_id: str = "default",
        stop_event: threading.Event | None = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
    ) -> ComputeRunResult:
        """Run a verification/build command on a remote compute slot with failover and optional local fallback."""
        started = time.monotonic()
        timeout = timeout_secs if timeout_secs is not None else self.config["remote_timeout_secs"]
        allow_local = self.config["fallback_local"] if fallback_local is None else fallback_local
        if preferred_host.lower() == "local":
            return self._execute(command, timeout, env, started, work_dir=work_dir, stop_event=stop_event)
        if stop_event is not None and stop_event.is_set():
            return self._aborted_result(started)
        if remote_checkout_ignores_dirty_edits(work_dir, subject_sha):
            if allow_local:
                return self._execute(command, timeout, env, started, work_dir=work_dir, stop_event=stop_event)
            return ComputeRunResult(
                ok=False, status="error", host="", failure_domain="dirty_worktree",
                duration_ms=round((time.monotonic() - started) * 1000),
                output_tail="dirty worktree was not synced; a remote HEAD checkout would ignore uncommitted edits",
            )
        slug = self._work_slug(work_dir)
        attempted: list[str] = []
        last: ComputeRunResult | None = None
        deadline = started + max(0, timeout)
        self.list_nodes()
        while stop_event is None or not stop_event.is_set():
            with self._slots_cv:
                lease, contended = self._reserve_locked(preferred_host, required_capabilities, attempted, slug)
                if lease is None:
                    remaining_wait = deadline - time.monotonic()
                    if not contended or remaining_wait <= 0:
                        break
                    self._slots_cv.wait(timeout=min(0.05, remaining_wait))
                    continue
            node, slot = lease
            attempted.append(node.host_alias)
            last = None
            effective_slug = slug
            try:
                sync = self.sync_workspace(
                    node, work_dir, subject_sha=subject_sha, slot=slot,
                    clean_untracked=clean_untracked, preserve_build_outputs=preserve_build_outputs,
                )
                if sync["ok"]:
                    effective_slug = str(sync.get("repo_slug") or slug)
                    last = self._execute(command, timeout, env, started, work_dir=self._remote_cwd(sync),
                                         node=node, slot=slot, stop_event=stop_event)
                else:
                    last = self._result(None, str(sync.get("error") or "workspace sync failed"),
                                        started, node=node, slot=slot)
            finally:
                with self._lock:
                    self._release(node, slot)
                    if stop_event is not None and stop_event.is_set():
                        last = self._aborted_result(started, node=node, slot=slot)
                    elif last is not None:
                        if last.failure_domain == "remote_env_error":
                            self._trip_locked(node, last.output_tail, repo_slug=effective_slug, slot=slot)
                        elif last.ok:
                            self._mark_recovered_locked(node, repo_slug=effective_slug, slot=slot)
                self._drain_sre_events()
            if last.failure_domain != "remote_env_error":
                return last
        if stop_event is not None and stop_event.is_set():
            return self._aborted_result(started)
        if allow_local:
            return self._execute(command, timeout, env, started, work_dir=work_dir, stop_event=stop_event)
        if last is not None:
            return last
        return ComputeRunResult(ok=False, status="error", host="", failure_domain="remote_env_error",
                                duration_ms=round((time.monotonic() - started) * 1000),
                                output_tail="no eligible remote compute slot")

    def run_command_sequence(
        self,
        commands: Sequence[str],
        work_dir: str,
        *,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        timeout_secs: int | None = None,
        env: dict[str, str] | None = None,
        fallback_local: bool | None = None,
        check_ids: Sequence[str] = (),
        stop_event: threading.Event | None = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
    ) -> list[ComputeRunResult]:
        """Run sequential commands inside ONE held (node, slot) lease without cleaning between steps.

        On ``remote_env_error`` at any step, fails over to the next eligible node (or local fallback)
        and restarts the sequence from Step 1 so downstream steps always observe upstream artifacts.
        """
        cmd_list = [str(cmd) for cmd in commands]
        if not cmd_list:
            return []
        if len(cmd_list) == 1:
            cid = str(check_ids[0]) if check_ids and str(check_ids[0]).strip() else "default"
            return [self.run_command(
                cmd_list[0], work_dir,
                subject_sha=subject_sha,
                preferred_host=preferred_host,
                required_capabilities=required_capabilities,
                timeout_secs=timeout_secs,
                env=env,
                fallback_local=fallback_local,
                check_id=cid,
                stop_event=stop_event,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
            )]
        started = time.monotonic()
        timeout = timeout_secs if timeout_secs is not None else self.config["remote_timeout_secs"]
        allow_local = self.config["fallback_local"] if fallback_local is None else fallback_local

        def _run_local_sequence() -> list[ComputeRunResult]:
            local_results: list[ComputeRunResult] = []
            for cmd in cmd_list:
                step_started = time.monotonic()
                if stop_event is not None and stop_event.is_set():
                    local_results.append(self._aborted_result(step_started))
                    break
                res = self._execute(cmd, timeout, env, step_started, work_dir=work_dir, stop_event=stop_event)
                local_results.append(res)
                if not res.ok:
                    break
            return local_results

        if preferred_host.lower() == "local":
            return _run_local_sequence()
        if stop_event is not None and stop_event.is_set():
            return [self._aborted_result(started)]
        if remote_checkout_ignores_dirty_edits(work_dir, subject_sha):
            if allow_local:
                return _run_local_sequence()
            return [ComputeRunResult(
                ok=False, status="error", host="", failure_domain="dirty_worktree",
                duration_ms=round((time.monotonic() - started) * 1000),
                output_tail="dirty worktree was not synced; a remote HEAD checkout would ignore uncommitted edits",
            )]
        slug = self._work_slug(work_dir)
        attempted: list[str] = []
        last_results: list[ComputeRunResult] = []
        deadline = started + max(0, timeout)
        self.list_nodes()
        while stop_event is None or not stop_event.is_set():
            with self._slots_cv:
                lease, contended = self._reserve_locked(preferred_host, required_capabilities, attempted, slug)
                if lease is None:
                    remaining_wait = deadline - time.monotonic()
                    if not contended or remaining_wait <= 0:
                        break
                    self._slots_cv.wait(timeout=min(0.05, remaining_wait))
                    continue
            node, slot = lease
            attempted.append(node.host_alias)
            attempt_results: list[ComputeRunResult] = []
            effective_slug = slug
            aborted = False
            try:
                sync_started = time.monotonic()
                sync = self.sync_workspace(
                    node, work_dir, subject_sha=subject_sha, slot=slot,
                    clean_untracked=clean_untracked, preserve_build_outputs=preserve_build_outputs,
                )
                if not sync["ok"]:
                    attempt_results.append(self._result(
                        None, str(sync.get("error") or "workspace sync failed"),
                        sync_started, node=node, slot=slot,
                    ))
                else:
                    effective_slug = str(sync.get("repo_slug") or slug)
                    remote_cwd = self._remote_cwd(sync)
                    for cmd in cmd_list:
                        step_started = time.monotonic()
                        if stop_event is not None and stop_event.is_set():
                            aborted = True
                            attempt_results.append(self._aborted_result(step_started, node=node, slot=slot))
                            break
                        step_res = self._execute(
                            cmd, timeout, env, step_started,
                            work_dir=remote_cwd, node=node, slot=slot, stop_event=stop_event,
                        )
                        attempt_results.append(step_res)
                        if not step_res.ok:
                            break
            finally:
                with self._lock:
                    self._release(node, slot)
                    if stop_event is not None and stop_event.is_set():
                        aborted = True
                        if not attempt_results or attempt_results[-1].failure_domain != "aborted":
                            attempt_results.append(self._aborted_result(started, node=node, slot=slot))
                    elif attempt_results:
                        tail_res = attempt_results[-1]
                        if tail_res.failure_domain == "remote_env_error":
                            self._trip_locked(node, tail_res.output_tail, repo_slug=effective_slug, slot=slot)
                        elif len(attempt_results) == len(cmd_list) and all(item.ok for item in attempt_results):
                            self._mark_recovered_locked(node, repo_slug=effective_slug, slot=slot)
                self._drain_sre_events()
            last_results = attempt_results
            if aborted:
                return last_results
            if attempt_results and attempt_results[-1].failure_domain != "remote_env_error":
                return attempt_results
        if stop_event is not None and stop_event.is_set():
            return [self._aborted_result(started)]
        if allow_local:
            return _run_local_sequence()
        if last_results:
            return last_results
        return [ComputeRunResult(
            ok=False, status="error", host="", failure_domain="remote_env_error",
            duration_ms=round((time.monotonic() - started) * 1000),
            output_tail="no eligible remote compute slot",
        )]

    def run_sharded_verification(
        self,
        command: str,
        work_dir: str,
        *,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        max_shards: int = 0,
        force_shard: bool = False,
        timeout_secs: int | None = None,
        fallback_local: bool | None = None,
        check_id: str = "default",
        stop_event: threading.Event | None = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
    ) -> ComputeRunResult:
        """Distribute a shardable test suite across multiple healthy remote compute slots."""
        if stop_event is not None and stop_event.is_set():
            return self._aborted_result(time.monotonic())
        options = dict(subject_sha=subject_sha, preferred_host=preferred_host,
                       required_capabilities=required_capabilities, timeout_secs=timeout_secs,
                       fallback_local=fallback_local, stop_event=stop_event,
                       clean_untracked=clean_untracked, preserve_build_outputs=preserve_build_outputs)
        if max_shards == 1 or (not force_shard and not self.config["shard_verify"]) or preferred_host.lower() == "local":
            return self.run_command(command, work_dir, check_id=check_id, **options)
        if preferred_host.lower() != "local" and remote_checkout_ignores_dirty_edits(work_dir, subject_sha):
            return self.run_command(command, work_dir, check_id=check_id, **options)
        self.list_nodes()
        with self._lock:
            nodes = self._ranked_locked(preferred_host, required_capabilities, (), "")
            capacity = sum(node.max_slots - node.active_slots for node in nodes)
        count = min(capacity, max_shards) if max_shards > 0 else capacity
        if preferred_host.lower() != "local":
            present = committed_paths(work_dir, subject_sha or "HEAD")
            if present is None and _git_text(work_dir, "rev-parse", "--show-toplevel"):
                return self.run_command(command, work_dir, check_id=check_id, **options)
        else:
            present = None
        shards = (
            build_sharded_commands(
                work_dir, command, count, present=present, subject_sha=subject_sha or "HEAD",
            )
            if count > 1
            else []
        )
        if len(shards) < 2:
            return self.run_command(command, work_dir, check_id=check_id, **options)
        if not subject_sha:
            try:
                options["subject_sha"] = self._workspace(work_dir, "", 5).subject_sha
            except (OSError, subprocess.SubprocessError, ValueError):
                pass

        def run_shard(shard: tuple[str, str]) -> ComputeRunResult:
            shard_id, shard_command = shard
            return self.run_command(
                shard_command, work_dir, check_id=f"{check_id}:{shard_id}", **options,
            )

        started = time.monotonic()
        executor = ThreadPoolExecutor(max_workers=len(shards))
        try:
            results = list(executor.map(run_shard, shards))
        except BaseException:
            if stop_event is not None:
                stop_event.set()
            executor.shutdown(wait=False, cancel_futures=True)
            raise
        else:
            executor.shutdown(wait=True)
        failure = next((run for domain in ("aborted", "remote_env_error") for run in results
                        if run.failure_domain == domain), None)
        if failure is None:
            failure = next((run for status in ("timeout", "error", "fail") for run in results
                            if run.status == status), None)
        output = "\n".join(
            f"[{shard_id} @ {run.host}] {run.status}\n{run.output or run.output_tail}"
            for (shard_id, _), run in zip(shards, results)
        )
        return ComputeRunResult(
            ok=failure is None, status=failure.status if failure else "pass",
            exit_code=failure.exit_code if failure else 0,
            host=",".join(dict.fromkeys(run.host for run in results if run.host)),
            duration_ms=round((time.monotonic() - started) * 1000),
            output=output, output_tail=output[-_TAIL_LIMIT:],
            failure_domain=failure.failure_domain if failure else "",
            env_fingerprint="; ".join(dict.fromkeys(run.env_fingerprint for run in results if run.env_fingerprint)),
            failed_targets=list(dict.fromkeys(target for run in results for target in run.failed_targets)),
            shard_results=[
                {"shard_id": shard_id, "command": shard_command, **run.to_dict()}
                for (shard_id, shard_command), run in zip(shards, results)
            ],
        )

    def _capture_archive(self, node: ComputeNodeStatus, remote_out: str) -> bytes:
        # Pass only regular capture files. The controller validates each member again.
        check_sizes = (
            "import os,sys; sizes=[os.stat(p, follow_symlinks=False) for p in sys.argv[1:]]; "
            "raise SystemExit(len(sizes)>256 or any(s.st_nlink!=1 for s in sizes) "
            f"or sum(s.st_size for s in sizes)>{_ARTIFACT_LIMIT})"
        )
        script = f"""set -eu
{_REMOTE_PATH_SETUP}cd {remote_out}
set --
for name in recording.* telemetry.json; do
  if [ -f "$name" ] && [ ! -L "$name" ]; then set -- "$@" "$name"; fi
done
if [ -d keyframes ] && [ ! -L keyframes ]; then
  for name in keyframes/*; do
    case "$name" in
      *.png|*.jpg|*.jpeg|*.webp)
        if [ -f "$name" ] && [ ! -L "$name" ]; then set -- "$@" "$name"; fi ;;
    esac
  done
fi
python3 -I -c {shlex.quote(check_sizes)} "$@"
export COPYFILE_DISABLE=1
if [ "$#" -eq 0 ]; then exec tar -czf - -T /dev/null; fi
exec tar -czf - -- "$@"
"""
        proc = self._ssh(node, script, 120)
        if proc.returncode or not isinstance(proc.stdout, bytes):
            raise OSError(_text(proc.stderr) or "remote capture archive transfer failed")
        return proc.stdout

    def run_remote_ui_capture(
        self,
        policy: UiVerifyPolicy,
        *,
        work_dir: str,
        output_dir: str | Path,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        env: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Run UI capture on a remote slot and pull its media and telemetry back locally."""
        output = Path(output_dir).absolute()
        capture: dict[str, Any] = {
            "ok": False, "host": "", "output_dir": str(output), "video_path": "",
            "keyframe_paths": [], "telemetry_path": "", "telemetry": {}, "exit_code": None,
            "output_tail": "", "reason": "no_eligible_compute_node",
        }
        custom = policy.record_command.strip()
        capabilities = tuple(required_capabilities) if custom else (*required_capabilities, "playwright")
        prefer_gui = preferred_host.lower() in {"gui", "darwin"}
        preferred = "auto" if prefer_gui else preferred_host
        if self.select_node(preferred_host=preferred, required_capabilities=capabilities) is None:
            return capture
        slug = self._work_slug(work_dir)
        lease = self._reserve(preferred, capabilities, (), slug, prefer_gui=prefer_gui)
        if lease is None:
            return capture
        node, slot = lease
        capture["host"] = node.host_alias
        remote_out = _remote_path(f"~/.hflow-compute/.capture-{uuid.uuid4().hex}")
        cleanup = False
        trip_error: str | None = None
        effective_slug = slug
        try:
            sync = self.sync_workspace(node, work_dir, subject_sha=subject_sha, slot=slot)
            if not sync["ok"]:
                capture.update(
                    reason="workspace_sync_failed",
                    failure_domain="remote_env_error",
                    output_tail=str(sync.get("error", ""))[-_TAIL_LIMIT:],
                )
                trip_error = capture["output_tail"]
            else:
                effective_slug = str(sync.get("repo_slug") or slug)
                prelude = f'export HFLOW_UI_VERIFY_DIR={remote_out}\nmkdir -m 700 "$HFLOW_UI_VERIFY_DIR" || exit 126\n'
                child_env = {key: value for key, value in (env or {}).items() if key != "HFLOW_UI_VERIFY_DIR"}
                if custom:
                    command = policy.record_command
                    timeout = max(5, min(1800, policy.record_timeout_secs))
                else:
                    command = shlex.join([
                        "python3", "-I", "-c", _CAPTURE_MODE_B, json.dumps(asdict(policy)),
                        sync.get("subject_sha", subject_sha), _CAPTURE_MARKER,
                    ])
                    timeout = (max(5, min(600, policy.scenario_timeout_secs))
                               + max(5, min(300, policy.ready_timeout_secs)) + 90)
                cleanup = True
                run = self._execute(command, timeout, child_env, time.monotonic(),
                                    work_dir=self._remote_cwd(sync), node=node, slot=slot, prelude=prelude)
                from .ui_verify import _load_telemetry, redact_text

                stdout, metadata = (run.output, "") if custom else _tagged(run.output, _CAPTURE_MARKER)
                capture.update(exit_code=run.exit_code, output_tail=redact_text(stdout, limit=_TAIL_LIMIT))
                if run.failure_domain == "remote_env_error":
                    trip_error = capture["output_tail"]
                    capture["reason"] = "record_command_missing" if run.exit_code == 127 else "remote_env_error"
                else:
                    details = json.loads(metadata) if metadata else {}
                    if not isinstance(details, dict):
                        raise ValueError("invalid capture status")
                    video, frames, telemetry_path = _unpack_capture(self._capture_archive(node, remote_out), output)
                    telemetry = details.get("telemetry", {})
                    if not isinstance(telemetry, dict):
                        telemetry = {}
                    if telemetry_path and Path(telemetry_path).stat().st_size <= 2 * 1024 * 1024:
                        telemetry = {**_load_telemetry(Path(telemetry_path)), **telemetry}
                    capture.update(video_path=video, keyframe_paths=frames,
                                   telemetry_path=telemetry_path, telemetry=telemetry)
                    if run.status == "timeout":
                        capture["reason"] = "timeout"
                    elif not run.ok:
                        fallback_reason = {2: "assertion_failed", 3: "page_crash"}.get(run.exit_code, "command_failed")
                        capture["reason"] = details.get("reason") or fallback_reason
                    elif not video and not frames:
                        capture["reason"] = "no_media"
                    else:
                        capture.update(ok=True, reason="")
        except (OSError, ValueError, subprocess.SubprocessError, tarfile.TarError) as exc:
            capture["reason"] = "capture_artifact_error"
            detail = type(exc).__name__ if isinstance(exc, subprocess.TimeoutExpired) else str(exc)
            capture["output_tail"] = _output(capture["output_tail"], detail)[-_TAIL_LIMIT:]
        finally:
            try:
                if cleanup:
                    self._ssh(node, f"rm -rf -- {remote_out}", 15)
            except (OSError, subprocess.SubprocessError):
                pass
            finally:
                with self._lock:
                    self._release(node, slot)
                    if trip_error is not None:
                        self._trip_locked(node, trip_error, repo_slug=effective_slug, slot=slot)
                    elif capture["ok"]:
                        self._mark_recovered_locked(node, repo_slug=effective_slug, slot=slot)
                self._drain_sre_events()
        return capture

    def to_verify_result(self, run: ComputeRunResult, *, check_id: str, command: str, subject_sha: str) -> VerifyResult:
        """Convert ComputeRunResult to a VerifyResult record."""
        return VerifyResult(
            check_id=check_id,
            command=command,
            subject_sha=subject_sha,
            status=run.status,
            exit_code=run.exit_code,
            duration_ms=run.duration_ms,
            output_tail=run.output_tail,
            env_fingerprint=run.env_fingerprint,
            host=run.host,
            cached=run.cached,
            failure_domain=run.failure_domain,
            failed_targets=list(run.failed_targets),
        )
