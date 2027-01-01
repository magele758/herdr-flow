"""Pluggable local-only repository rules engine for Herdr Flow.

Loads user-defined rule packs from `$HFLOW_HOME/rules/` without requiring any
tracked or untracked files inside target Git repositories. Pure Python 3.10+
standard library only.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from fnmatch import fnmatchcase
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
from typing import Any, Sequence
from urllib.parse import unquote, urlsplit

try:
    import tomllib
except ImportError:  # Python 3.10
    tomllib = None

from .contracts import (
    DELIVERY_AUTONOMY_MODES, DELIVERY_SHIP_MODES, DELIVERY_TARGETS, RESEARCH_PRIVACY_MODES,
    UI_VERIFY_BLOCK_ON, UI_VERIFY_MODES, UI_VERIFY_ON_FAIL, DeliveryPolicy, ExecutionSpec,
    ResearchPolicy, UiVerifyPolicy, hflow_home, normalize_research_root_dir,
)

VALID_RULE_STAGES: tuple[str, ...] = ("briefing", "verify", "qa", "closeout", "release")
SHARD_SCOPE_TEST_CONSTRAINT = (
    "Run ONLY this shard's own required_checks / minimal targeted tests. "
    "NEVER run full-repo unit suites, full builds, or full evaluations inside the shard; "
    "repo-level gates run at integration/QA/closeout/deliver."
)
_RISK_ORDER = {tier: index for index, tier in enumerate(("", "trivial", "low", "medium", "high", "critical"))}
_MATCH_FIELDS = ("repo_names", "remotes", "package_names", "root_commits", "path_globs")
_HOOK_STATUSES = {"pass", "skip", "warn", "pending_gate", "blocked", "error"}
_FAILED_STATUSES = {"pending_gate", "blocked", "error"}
_GIT_TIMEOUT = 10
_CHECK_TIMEOUT = 300
_PRODUCE_CHECK_TIMEOUT = 1800
_MIN_CHECK_TIMEOUT = 30
_MAX_CHECK_TIMEOUT = 7200
ENV_HFLOW_RULE_CHECK_TIMEOUT = "HFLOW_RULE_CHECK_TIMEOUT"
ENV_HFLOW_RULE_PRODUCE_TIMEOUT = "HFLOW_RULE_PRODUCE_TIMEOUT"


@dataclass(frozen=True)
class RepoIdentity:
    """Canonical repository identity resolved across main checkouts, worktrees, and shared clones."""

    input_path: str
    canonical_root: str
    repo_names: tuple[str, ...] = ()
    remotes: tuple[str, ...] = ()
    package_names: tuple[str, ...] = ()
    root_commit: str = ""

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["repo_names"] = list(self.repo_names)
        d["remotes"] = list(self.remotes)
        d["package_names"] = list(self.package_names)
        return d


@dataclass(frozen=True)
class RulePack:
    """User-defined repository rule plugin loaded from `$HFLOW_HOME/rules/<pack_id>`."""

    pack_id: str
    title: str
    enabled: bool = True
    priority: int = 100
    source_dir: str = ""
    match: dict[str, Any] = field(default_factory=dict)
    briefing_markdown: str = ""
    constraints: tuple[str, ...] = ()
    acceptance_criteria: tuple[str, ...] = ()
    default_verify_command: str = ""
    extra_verify_commands: tuple[str, ...] = ()
    min_risk_tier: str = ""
    stages: dict[str, Any] = field(default_factory=dict)
    check_script: str = ""
    ui_verify: dict[str, Any] = field(default_factory=dict)
    delivery: dict[str, Any] = field(default_factory=dict)
    timeout_secs: int | None = None
    produce_timeout_secs: int | None = None
    research: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["constraints"] = list(self.constraints)
        d["acceptance_criteria"] = list(self.acceptance_criteria)
        d["extra_verify_commands"] = list(self.extra_verify_commands)
        for key in ("timeout_secs", "produce_timeout_secs"):
            if d[key] is None:
                d.pop(key, None)
        return d


@dataclass
class RuleStageResult:
    """Outcome of evaluating a single rule pack at a lifecycle stage."""

    pack_id: str
    stage: str
    status: str = "pass"  # pass | skip | warn | pending_gate | blocked | error
    passed: bool = True
    summary: str = ""
    defects: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    artifacts: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def blocked(self) -> bool:
        return not self.passed

    def to_dict(self) -> dict[str, Any]:
        return {**asdict(self), "blocked": self.blocked}


@dataclass
class RuleEvaluationReport:
    """Aggregated repo-rules evaluation across all matched packs for a target repository."""

    repo: RepoIdentity
    stage: str
    matched_packs: list[str] = field(default_factory=list)
    passed: bool = True
    blocked: bool = False
    status: str = "no_rules"
    summary: str = ""
    results: list[RuleStageResult] = field(default_factory=list)
    merged_constraints: list[str] = field(default_factory=list)
    merged_criteria: list[str] = field(default_factory=list)
    default_verify_command: str = ""
    extra_verify_commands: list[str] = field(default_factory=list)
    min_risk_tier: str = ""
    briefing_blocks: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "repo": self.repo.to_dict(),
            "stage": self.stage,
            "matched_packs": list(self.matched_packs),
            "passed": self.passed,
            "blocked": self.blocked,
            "status": self.status,
            "summary": self.summary,
            "results": [r.to_dict() for r in self.results],
            "merged_constraints": list(self.merged_constraints),
            "merged_criteria": list(self.merged_criteria),
            "default_verify_command": self.default_verify_command,
            "extra_verify_commands": list(self.extra_verify_commands),
            "min_risk_tier": self.min_risk_tier,
            "briefing_blocks": list(self.briefing_blocks),
        }


def rules_dir(home: Path | None = None) -> Path:
    base = Path(home).expanduser().resolve() if home is not None else hflow_home()
    return base / "rules"


def _path_identity(repo_path: str | Path, repo_hint: str | Path | None) -> RepoIdentity:
    path = Path(repo_path).expanduser().resolve()
    root = Path(repo_hint).expanduser().resolve() if repo_hint else path
    return RepoIdentity(str(path), str(root), (root.name,))


def _git(path: Path, *args: str) -> str:
    try:
        result = subprocess.run(
            ["git", "-C", str(path), *args], stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8",
            errors="replace", timeout=_GIT_TIMEOUT, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return result.stdout.rstrip("\n") if result.returncode == 0 else ""


def _git_root(path: Path) -> Path | None:
    common = _git(path, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if not common:
        return None
    # A separate Git directory or bare repository need not end in .git.
    first_worktree = _git(path, "worktree", "list", "--porcelain", "-z").partition("\0")[0]
    if first_worktree.startswith("worktree "):
        return Path(first_worktree.removeprefix("worktree ")).resolve()
    directory = Path(common).resolve()
    return directory.parent if directory.name == ".git" else directory


def _local_origin(root: Path, origin: str) -> Path | None:
    if not origin:
        return None
    try:
        url = urlsplit(origin)
        if url.scheme == "file" and url.netloc.lower() in ("", "localhost"):
            candidate = Path(unquote(url.path))
        elif url.scheme or url.netloc or re.match(r"^[^/]+:", origin):
            return None
        else:
            candidate = Path(origin)
        candidate = (root / candidate.expanduser()).resolve()
        # Git discovery in an arbitrary subdirectory can find its enclosing repo.
        if (candidate / ".git").exists() or (
            (candidate / "HEAD").is_file() and (candidate / "objects").is_dir()
        ):
            return candidate
    except (OSError, RuntimeError, ValueError):
        pass
    return None


def _remote_ids(remote: str) -> tuple[str, ...]:
    try:
        if "://" in remote:
            url = urlsplit(remote)
            if url.scheme == "file" or not url.hostname:
                return ()
            host, path = url.hostname, unquote(url.path)
        else:
            scp = re.fullmatch(r"(?:[^/@]+@)?(\[[^\]]+\]|[^/:]+):(.+)", remote)
            if not scp:
                return ()
            host, path = scp.groups()
    except ValueError:
        return ()
    slug = path.strip("/").removesuffix(".git")
    if len(slug.split("/")) < 2:
        return ()
    return (f"{host.lower()}/{slug}", slug)


def _project_names(text: str) -> list[str]:
    if tomllib is not None:
        config = tomllib.loads(text)
        tools = config.get("tool", {})
        names = []
        for section in (config.get("project"), tools.get("poetry") if isinstance(tools, dict) else None):
            if isinstance(section, dict) and isinstance(section.get("name"), str):
                names.append(section["name"])
        return names

    # On Python 3.10 read only the conventional package name fields.
    names_by_table: dict[str, str] = {}
    table = ""
    for line in text.splitlines():
        header = re.match(r"^\s*\[([^\]]+)\]\s*(?:#.*)?$", line)
        if header:
            table = header[1].strip()
        elif line.lstrip().startswith("["):
            table = ""
        elif table in ("project", "tool.poetry"):
            match = re.match(r"""^\s*name\s*=\s*(["'])([\w.-]+)\1\s*(?:#.*)?$""", line)
            if match:
                names_by_table[table] = match[2]
    return [names_by_table[table] for table in ("project", "tool.poetry") if table in names_by_table]


def _package_names(root: Path) -> list[str]:
    names: list[str] = []
    try:
        package = json.loads((root / "package.json").read_text(encoding="utf-8"))
        if isinstance(package, dict) and isinstance(package.get("name"), str):
            names.append(package["name"])
    except (OSError, ValueError):
        pass
    try:
        names.extend(_project_names((root / "pyproject.toml").read_text(encoding="utf-8")))
    except (OSError, ValueError):
        pass
    return [name for name in names if name]


def resolve_repo_identity(repo_path: str | Path, *, repo_hint: str | Path | None = None) -> RepoIdentity:
    identity = _path_identity(repo_path, repo_hint)
    source = Path(identity.canonical_root)
    root = _git_root(source)
    if root is None:
        return identity

    roots = [root]
    for _ in range(2):
        origin = _local_origin(root, _git(root, "config", "--get", "remote.origin.url"))
        upstream = _git_root(origin) if origin is not None else None
        if upstream is None or upstream in roots:
            break
        roots.append(upstream)
        root = upstream

    remotes: dict[str, None] = {}
    for checkout in reversed(roots):
        output = _git(checkout, "config", "--null", "--get-regexp", r"^remote\..*\.(url|pushurl)$")
        for entry in output.split("\0"):
            for remote in _remote_ids(entry.partition("\n")[2]):
                remotes[remote] = None

    worktree = _git(Path(identity.input_path), "rev-parse", "--show-toplevel")
    metadata_roots = (root, Path(worktree)) if worktree and Path(worktree) != root else (root,)
    names = tuple(dict.fromkeys(name for checkout in metadata_roots for name in _package_names(checkout)))
    commits = _git(Path(identity.input_path), "rev-list", "--max-parents=0", "HEAD")
    if not commits and Path(identity.input_path) != root:
        commits = _git(root, "rev-list", "--max-parents=0", "HEAD")
    return RepoIdentity(identity.input_path, str(root), (root.name,), tuple(remotes), names, commits.partition("\n")[0])


def _rules_root(home: Path | None) -> Path:
    root = rules_dir(home)
    if root.is_symlink():
        raise ValueError(f"Rules directory must not be a symlink: {root}")
    return root


def _contained_path(root: Path, path: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(root):
        raise ValueError(f"Path escapes {root}: {path}")
    return resolved


def _component(value: str, label: str) -> str:
    if not value or value in (".", "..") or any(char in value for char in "/\\\0"):
        raise ValueError(f"Invalid {label}: {value!r}")
    return value


def _typed(data: dict[str, Any], key: str, default: Any) -> Any:
    value = data.get(key, default)
    if type(value) is not type(default):
        raise ValueError(f"{key} must be {type(default).__name__}")
    return value


def _strings(data: dict[str, Any], key: str) -> tuple[str, ...]:
    values = _typed(data, key, [])
    if any(not isinstance(value, str) or not value.strip() or "\0" in value for value in values):
        raise ValueError(f"{key} must contain non-empty strings")
    return tuple(values)


def _rule_file(root: Path, path: Path) -> Path | None:
    resolved = _contained_path(root, path)
    if not path.exists() and not path.is_symlink():
        return None
    if not resolved.is_file():
        raise ValueError(f"Expected a rule file: {path}")
    return resolved


def _check_script(path: Path) -> Path:
    if path.suffix not in (".py", ".sh"):
        raise ValueError(f"Unsupported check script type: {path}")
    if path.stat().st_mode & 0o022:
        raise ValueError(f"Check script is writable by group or others: {path}")
    return path


def _reject_ui_choice(data: dict[str, Any], keys: tuple[str, ...], allowed: tuple[str, ...], label: str) -> None:
    allowed_set = set(allowed)
    for key in keys:
        if key not in data or data[key] is None:
            continue
        text = str(data[key]).strip().lower()
        if text and text not in allowed_set:
            raise ValueError(f"Unknown ui_verify {label}: {data[key]}")


def _parse_pack_ui_verify(raw: dict[str, Any]) -> dict[str, Any]:
    if "uiVerify" in raw:
        data = raw.get("uiVerify")
    elif "ui_verify" in raw:
        data = raw.get("ui_verify")
    else:
        return {}
    if data is None:
        return {}
    if isinstance(data, (bool, str)):
        policy = UiVerifyPolicy.from_dict(data)
        return {} if policy.is_default() else policy.to_dict()
    if not isinstance(data, dict):
        raise ValueError("ui_verify must be an object")
    if not data:
        return {}
    _reject_ui_choice(data, ("mode",), UI_VERIFY_MODES, "mode")
    _reject_ui_choice(data, ("on_fail", "onFail"), UI_VERIFY_ON_FAIL, "on_fail")
    _reject_ui_choice(data, ("block_on", "blockOn", "severity"), UI_VERIFY_BLOCK_ON, "block_on")
    policy = UiVerifyPolicy.from_dict(data)
    return {} if policy.is_default() else policy.to_dict()


_DELIVERY_STR_FIELDS = ("judge_slot", "target_branch", "ship_instructions", "rollback_command", "source_pack")
_DELIVERY_BOOL_FIELDS = ("dual_for_high_risk", "notify_inbox", "notify_on_delivered", "reuse_qa_verdict")
_DELIVERY_LIST_FIELDS = (
    "required_gates", "ship_steps", "post_ship_verify", "forbid_patterns", "human_escalation_triggers",
)
_DELIVERY_FIELDS = frozenset((
    "autonomy", "target", "ship_mode", "min_confidence", "max_fix_rounds", "ci_timeout_secs", "judge",
    "_explicit_fields", *_DELIVERY_STR_FIELDS, *_DELIVERY_BOOL_FIELDS, *_DELIVERY_LIST_FIELDS,
))
_DELIVERY_KEYS = ("delivery", "deliveryPolicy", "delivery_policy")


def _snake_key(key: str) -> str:
    return re.sub(r"(?<=[a-z0-9])([A-Z])", lambda m: "_" + m.group(1).lower(), key)


def _delivery_number(data: dict[str, Any], key: str, low: float, high: float, *, integer: bool) -> None:
    value = data.get(key)
    if value is None:
        return
    kind = int if integer else (int, float)
    if isinstance(value, bool) or not isinstance(value, kind) or not low <= value <= high:
        raise ValueError(f"delivery.{key} must be {'an integer' if integer else 'a number'} in [{low:g}, {high:g}]")


def _parse_pack_delivery(raw: dict[str, Any]) -> dict[str, Any]:
    data = next((raw[key] for key in _DELIVERY_KEYS if raw.get(key) is not None), None)
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError("delivery must be an object")
    if not data:
        return {}
    data = {_snake_key(str(key)): value for key, value in data.items()}
    unknown = data.keys() - _DELIVERY_FIELDS
    if unknown:
        raise ValueError(f"Unknown delivery fields: {', '.join(sorted(unknown))}")
    data.pop("_explicit_fields", None)
    data.pop("source_pack", None)

    judge = data.pop("judge", None)
    if judge is not None:
        if not isinstance(judge, dict):
            raise ValueError("delivery.judge must be an object")
        judge = {_snake_key(str(key)): value for key, value in judge.items()}
        extra = judge.keys() - {"slot", "dual_for_high_risk", "min_confidence"}
        if extra:
            raise ValueError(f"Unknown delivery.judge fields: {', '.join(sorted(extra))}")
        for key, flat in (("slot", "judge_slot"), ("dual_for_high_risk", None), ("min_confidence", None)):
            if key in judge:
                data.setdefault(flat or key, judge[key])

    choices = (
        ("autonomy", (*DELIVERY_AUTONOMY_MODES, "auto")), ("target", DELIVERY_TARGETS),
        ("ship_mode", DELIVERY_SHIP_MODES),
    )
    for key, allowed in choices:
        if key in data and (not isinstance(data[key], str) or data[key].strip().lower() not in allowed):
            raise ValueError(f"delivery.{key} must be one of: {', '.join(allowed)}")
        if key in data:
            data[key] = data[key].strip().lower()
    _delivery_number(data, "min_confidence", 0.0, 1.0, integer=False)
    _delivery_number(data, "max_fix_rounds", 0, 10, integer=True)
    _delivery_number(data, "ci_timeout_secs", 30, 7200, integer=True)
    for key in _DELIVERY_BOOL_FIELDS:
        if key in data and not isinstance(data[key], bool):
            raise ValueError(f"delivery.{key} must be a boolean")
    for key in _DELIVERY_STR_FIELDS:
        if key in data and not isinstance(data[key], str):
            raise ValueError(f"delivery.{key} must be a string")
    for key in _DELIVERY_LIST_FIELDS:
        if key in data:
            if not isinstance(data[key], list):
                raise ValueError(f"delivery.{key} must be a list")
            _strings(data, key)
    return DeliveryPolicy.from_dict(data).to_dict()


_RESEARCH_BOOL_FIELDS = (
    "inject_directive", "inject_context", "auto_index_on_closeout", "preserve_race_losers",
)
_RESEARCH_STR_FIELDS = ("root_dir", "topic_slug", "privacy_check", "source_pack")
_RESEARCH_FIELDS = frozenset((
    "max_context_topics", "max_context_chars", "_explicit_fields",
    *_RESEARCH_BOOL_FIELDS, *_RESEARCH_STR_FIELDS, "default_dir",
))
_RESEARCH_KEYS = ("research", "researchPolicy", "research_policy")


def _research_int(data: dict[str, Any], key: str, low: int, high: int) -> None:
    if key not in data or data[key] is None:
        return
    value = data[key]
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f"research.{key} must be an integer in [{low}, {high}]")


def _parse_pack_research(raw: dict[str, Any]) -> dict[str, Any]:
    data = next((raw[key] for key in _RESEARCH_KEYS if raw.get(key) is not None), None)
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError("research must be an object")
    if not data:
        return {}
    data = {_snake_key(str(key)): value for key, value in data.items()}
    unknown = data.keys() - _RESEARCH_FIELDS
    if unknown:
        raise ValueError(f"Unknown research fields: {', '.join(sorted(unknown))}")
    data.pop("_explicit_fields", None)
    data.pop("source_pack", None)
    if "default_dir" in data and "root_dir" not in data:
        data["root_dir"] = data.pop("default_dir")
    else:
        data.pop("default_dir", None)

    if "root_dir" in data:
        raw_root = data["root_dir"]
        if raw_root is None or (isinstance(raw_root, str) and not raw_root.strip()):
            data.pop("root_dir")
        elif not isinstance(raw_root, str):
            raise ValueError("research.root_dir must be a relative path string")
        else:
            normalized = normalize_research_root_dir(raw_root)
            if not normalized:
                raise ValueError("research.root_dir must be a safe relative path")
            data["root_dir"] = normalized
    if "topic_slug" in data:
        if data["topic_slug"] is None or (isinstance(data["topic_slug"], str) and not data["topic_slug"].strip()):
            data.pop("topic_slug")
        elif not isinstance(data["topic_slug"], str):
            raise ValueError("research.topic_slug must be a string")
    if "privacy_check" in data:
        value = data["privacy_check"]
        if value is None or (isinstance(value, str) and not value.strip()):
            data.pop("privacy_check")
        elif not isinstance(value, str) or value.strip().lower() not in RESEARCH_PRIVACY_MODES:
            raise ValueError(f"research.privacy_check must be one of: {', '.join(RESEARCH_PRIVACY_MODES)}")
        else:
            data["privacy_check"] = value.strip().lower()
    for key in _RESEARCH_BOOL_FIELDS:
        if key in data and data[key] is None:
            data.pop(key)
        elif key in data and not isinstance(data[key], bool):
            raise ValueError(f"research.{key} must be a boolean")
    for key in ("max_context_topics", "max_context_chars"):
        if key in data and data[key] is None:
            data.pop(key)
    _research_int(data, "max_context_topics", 0, 50)
    _research_int(data, "max_context_chars", 0, 8000)
    parsed = ResearchPolicy.from_dict(data)
    return {} if parsed.is_default() else parsed.to_dict()


def _parse_rule_timeout_field(data: dict[str, Any], key: str) -> int | None:
    if key not in data:
        return None
    value = data[key]
    if isinstance(value, bool) or not isinstance(value, int) or not _MIN_CHECK_TIMEOUT <= value <= _MAX_CHECK_TIMEOUT:
        raise ValueError(f"{key} must be an integer in [{_MIN_CHECK_TIMEOUT}, {_MAX_CHECK_TIMEOUT}]")
    return value


def _parse_timeout_override(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value <= 0:
            return None
        return max(_MIN_CHECK_TIMEOUT, min(_MAX_CHECK_TIMEOUT, value))
    if isinstance(value, str):
        match = re.fullmatch(r"([+-]?)([0-9]+)", value.strip())
        if match is None:
            return None
        sign, digits = match.groups()
        digits = digits.lstrip("0")
        if not digits or sign == "-":
            return None
        if len(digits) > len(str(_MAX_CHECK_TIMEOUT)):
            return _MAX_CHECK_TIMEOUT
        return max(_MIN_CHECK_TIMEOUT, min(_MAX_CHECK_TIMEOUT, int(digits)))
    return None


def _resolve_check_timeout(pack: RulePack | None = None, *, produce: bool = False) -> int | float:
    default = _PRODUCE_CHECK_TIMEOUT if produce else _CHECK_TIMEOUT
    env_key = ENV_HFLOW_RULE_PRODUCE_TIMEOUT if produce else ENV_HFLOW_RULE_CHECK_TIMEOUT
    env_override = _parse_timeout_override(os.environ.get(env_key))
    if env_override is not None:
        return env_override
    if pack is not None:
        pack_raw = pack.produce_timeout_secs if produce else pack.timeout_secs
        pack_override = _parse_timeout_override(pack_raw)
        if pack_override is not None:
            return pack_override
    return default


def _load_rule_pack(root: Path, config: Path, pack_id: str, *, directory_pack: bool) -> RulePack:
    raw = json.loads(config.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("rule.json must contain an object")
    _component(pack_id, "pack ID")
    if _typed(raw, "pack_id", pack_id) != pack_id:
        raise ValueError("pack_id must match its directory or file name")
    match = _typed(raw, "match", {})
    if _typed(match, "mode", "any") not in ("any", "all"):
        raise ValueError("match.mode must be any or all")
    unknown_fields = match.keys() - {*_MATCH_FIELDS, "mode"}
    if unknown_fields:
        raise ValueError(f"Unknown match fields: {', '.join(sorted(unknown_fields))}")
    for key in _MATCH_FIELDS:
        _strings(match, key)

    stages = _typed(raw, "stages", {})
    for stage in stages:
        if stage not in VALID_RULE_STAGES:
            raise ValueError(f"Unknown rule stage: {stage}")
        settings = _typed(stages, stage, {})
        _strings(settings, "commands")
        _typed(settings, "skip_script", False)

    min_risk_tier = _typed(raw, "min_risk_tier", "")
    if min_risk_tier not in _RISK_ORDER:
        raise ValueError(f"Unknown min_risk_tier: {min_risk_tier}")

    source = config.parent
    blocks = [_typed(raw, "briefing_markdown", "")]
    scripts = []
    if directory_pack:
        for name in ("RULES.md", "BRIEFING.md"):
            path = _rule_file(root, source / name)
            if path is not None:
                blocks.append(path.read_text(encoding="utf-8"))
        for name in ("check.py", "check.sh"):
            path = _rule_file(root, source / name)
            if path is not None:
                scripts.append(_check_script(path))
    script_name = _typed(raw, "check_script", "")
    if script_name:
        path = _rule_file(root, source / script_name)
        if path is None:
            raise ValueError(f"Missing check_script: {script_name}")
        scripts.insert(0, _check_script(path))

    return RulePack(
        pack_id=pack_id, title=_typed(raw, "title", pack_id), enabled=_typed(raw, "enabled", True),
        priority=_typed(raw, "priority", 100), source_dir=str(source), match=match,
        briefing_markdown="\n\n".join(block.strip() for block in blocks if block.strip()),
        constraints=_strings(raw, "constraints"), acceptance_criteria=_strings(raw, "acceptance_criteria"),
        default_verify_command=_typed(raw, "default_verify_command", ""),
        extra_verify_commands=_strings(raw, "extra_verify_commands"), min_risk_tier=min_risk_tier,
        stages=stages, check_script=str(scripts[0]) if scripts else "",
        ui_verify=_parse_pack_ui_verify(raw), delivery=_parse_pack_delivery(raw),
        research=_parse_pack_research(raw),
        timeout_secs=_parse_rule_timeout_field(raw, "timeout_secs"),
        produce_timeout_secs=_parse_rule_timeout_field(raw, "produce_timeout_secs"),
    )


def load_rule_packs(home: Path | None = None, *, include_disabled: bool = False) -> list[RulePack]:
    root = _rules_root(home)
    if not root.exists():
        return []
    packs: dict[str, RulePack] = {}
    for entry in sorted(root.iterdir()):
        resolved = _contained_path(root, entry)
        if resolved.is_dir():
            pack_id, config_path = entry.name, entry / "rule.json"
        elif entry.name.endswith(".rule.json"):
            pack_id, config_path = entry.name.removesuffix(".rule.json"), entry
        else:
            continue
        try:
            if _rule_file(root, config_path) is None:
                continue
            if pack_id in packs:
                raise ValueError(f"Duplicate rule pack: {pack_id}")
            packs[pack_id] = _load_rule_pack(root, config_path, pack_id, directory_pack=resolved.is_dir())
        except (OSError, ValueError, RuntimeError) as exc:
            raise ValueError(f"{config_path}: {exc}") from exc
    return sorted(
        (pack for pack in packs.values() if pack.enabled or include_disabled),
        key=lambda pack: (pack.priority, pack.pack_id),
    )


def _matches(pack: RulePack, identity: RepoIdentity) -> bool:
    match = pack.match
    dimensions = []
    for key in ("repo_names", "package_names", "root_commits"):
        if match.get(key):
            values = (identity.root_commit,) if key == "root_commits" else getattr(identity, key)
            dimensions.append(any(value in match[key] for value in values))
    if match.get("remotes"):
        dimensions.append(any(
            pattern in remote or fnmatchcase(remote, pattern)
            for pattern in match["remotes"] for remote in identity.remotes
        ))
    if match.get("path_globs"):
        dimensions.append(any(fnmatchcase(identity.canonical_root, pattern) for pattern in match["path_globs"]))
    return bool(dimensions) and (all(dimensions) if match.get("mode") == "all" else any(dimensions))


def match_rule_packs(
    repo_path: str | Path,
    *,
    home: Path | None = None,
    repo_hint: str | Path | None = None,
) -> tuple[RepoIdentity, list[RulePack]]:
    packs = load_rule_packs(home)
    if not packs:
        return _path_identity(repo_path, repo_hint), []
    ident = resolve_repo_identity(repo_path, repo_hint=repo_hint)
    return ident, [pack for pack in packs if _matches(pack, ident)]


def _default_verify(packs: list[RulePack]) -> str:
    return next((pack.default_verify_command for pack in packs if pack.default_verify_command.strip()), "")


def _min_risk(packs: list[RulePack]) -> str:
    return max((pack.min_risk_tier for pack in packs), key=_RISK_ORDER.__getitem__, default="")


def repo_rule_criteria_set(packs: Sequence[RulePack]) -> set[str]:
    """Return pack constraints and acceptance criteria for filtering shard briefings."""
    return {item for pack in packs for item in (*pack.constraints, *pack.acceptance_criteria)}


def _apply_shard_scope(report: RuleEvaluationReport) -> None:
    report.merged_criteria = []
    report.extra_verify_commands = []
    report.briefing_blocks = []
    if SHARD_SCOPE_TEST_CONSTRAINT not in report.merged_constraints:
        report.merged_constraints.append(SHARD_SCOPE_TEST_CONSTRAINT)


def enrich_execution_spec(
    spec: ExecutionSpec,
    *,
    home: Path | None = None,
) -> tuple[ExecutionSpec, list[RulePack]]:
    _, matched = match_rule_packs(spec.repo_path, home=home)
    if not matched:
        return spec, matched
    policy = spec.qa_policy
    minimum = _min_risk(matched)
    if minimum and _RISK_ORDER[minimum] > _RISK_ORDER.get(policy.risk_tier, _RISK_ORDER["medium"]):
        policy = replace(policy, risk_tier=minimum)
    additions = [item for pack in matched for item in (*pack.constraints, *pack.acceptance_criteria)]
    ui_verify = spec.ui_verify
    if ui_verify.is_default():
        for pack in matched:
            if pack.ui_verify:
                ui_verify = UiVerifyPolicy.from_dict(pack.ui_verify)
                break
    delivery = _merge_delivery(spec.delivery, matched)
    research = _merge_research(spec.research, matched)
    return replace(
        spec, verify_command=spec.verify_command if spec.verify_command.strip() else _default_verify(matched),
        criteria=list(dict.fromkeys([*spec.criteria, *additions])), qa_policy=policy,
        ui_verify=ui_verify, delivery=delivery, research=research,
        target_branch=spec.target_branch or delivery.target_branch or spec.target_branch,
    ), matched


def _merge_delivery(current: DeliveryPolicy, matched: list[RulePack]) -> DeliveryPolicy:
    """Use the first matched pack's delivery contract as base; explicit spec fields win on top."""
    pack = next((item for item in matched if item.delivery), None)
    if pack is None:
        return current
    base = {**pack.delivery, "source_pack": pack.pack_id}
    merged = DeliveryPolicy.from_dict(base)
    default = DeliveryPolicy()
    explicit = set(current.explicit_fields())
    if not explicit:
        explicit = {
            name for name in default.to_dict() if name != "_explicit_fields" and getattr(current, name) != getattr(default, name)
        }
    if current.reuse_qa_verdict is not None:
        explicit.add("reuse_qa_verdict")
    explicit.discard("source_pack")
    for name in explicit:
        setattr(merged, name, getattr(current, name))
    merged.source_pack = pack.pack_id
    merged._explicit_fields = tuple(sorted(set(merged.explicit_fields()) | explicit))
    return merged


def _merge_research(current: ResearchPolicy, matched: list[RulePack]) -> ResearchPolicy:
    """Use matched packs' research defaults as base; keep `_explicit_fields` strictly to spec-explicit keys."""
    research_packs = [item for item in matched if item.research]
    if not research_packs:
        return current
    primary_pack = research_packs[0]
    base: dict[str, Any] = {}
    # matched is sorted highest-priority first; overlay reversed so higher-priority packs win.
    for pack in reversed(research_packs):
        for key, val in pack.research.items():
            if key in ("_explicit_fields", "source_pack"):
                continue
            if val is None or val == "":
                continue
            base[key] = val
    base["source_pack"] = primary_pack.pack_id
    base["_explicit_fields"] = []
    merged = ResearchPolicy.from_dict(base)

    explicit = set(current.explicit_fields())
    if not current.source_pack:
        default = ResearchPolicy()
        for name in default.to_dict():
            if name in ("_explicit_fields", "source_pack"):
                continue
            if getattr(current, name) != getattr(default, name):
                explicit.add(name)
    explicit.discard("source_pack")
    explicit.discard("_explicit_fields")

    for name in explicit:
        if hasattr(merged, name):
            setattr(merged, name, getattr(current, name))
    merged.source_pack = primary_pack.pack_id
    merged._explicit_fields = tuple(sorted(explicit))
    return merged


def resolve_repo_delivery(
    repo_path: str | Path,
    *,
    home: Path | None = None,
    repo_hint: str | Path | None = None,
) -> tuple[str, dict[str, Any]]:
    _, matched = match_rule_packs(repo_path, home=home, repo_hint=repo_hint)
    pack = next((item for item in matched if item.delivery), None)
    return (pack.pack_id, dict(pack.delivery)) if pack else ("", {})


def _run_check(
    argv: list[str],
    context: dict[str, Any],
    result: RuleStageResult,
    label: str,
    *,
    timeout_secs: int | float | None = None,
) -> dict[str, Any]:
    timeout = (
        _resolve_check_timeout(produce=bool(context.get("produce", False)))
        if timeout_secs is None
        else timeout_secs
    )
    env = dict(os.environ, HFLOW_HOME=context["home"])
    for field_name in (
        "pack_id", "stage", "repo_root", "work_dir", "target_sha", "base_sha",
        "apply", "produce", "artifact_dir", "scratch_dir", "result_file",
    ):
        value = context[field_name]
        env[f"HFLOW_RULE_{field_name.upper()}"] = str(int(value)) if isinstance(value, bool) else value
    try:
        with subprocess.Popen(
            argv, cwd=context["work_dir"], env=env, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8",
            errors="replace", start_new_session=True,
        ) as proc:
            try:
                stdout, stderr = proc.communicate(json.dumps(context) + "\n", timeout=timeout)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                raise
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        result.passed = False
        result.defects.append(f"{label}: {exc}")
        return {"error": str(exc)}
    if proc.returncode:
        result.passed = False
        output = stderr.strip() or stdout.strip()
        message = f"{label} exited with code {proc.returncode}"
        result.defects.append(f"{message}: {output[-1000:]}" if output else message)
    return {"returncode": proc.returncode, "stdout": stdout, "stderr": stderr}


def _read_hook_result(
    result: RuleStageResult, result_file: Path, output: str, *, ran_commands: bool,
) -> None:
    path = _rule_file(result_file.parent, result_file)
    if path is not None:
        raw = json.loads(path.read_text(encoding="utf-8"))
    elif output.lstrip().startswith("{"):
        raw = json.loads(output)
    else:
        result.summary = output.strip()[-1000:]
        return

    if not isinstance(raw, dict):
        raise ValueError("Check result must contain an object")
    status = _typed(raw, "status", "pass")
    if status not in _HOOK_STATUSES:
        raise ValueError(f"Unknown check result status: {status}")
    passed = _typed(raw, "passed", status not in _FAILED_STATUSES) and status not in _FAILED_STATUSES
    summary = _typed(raw, "summary", "")
    defects = _strings(raw, "defects")
    warnings = _strings(raw, "warnings")
    artifacts = _strings(raw, "artifacts")
    details = _typed(raw, "details", {})

    result.passed = result.passed and passed
    result.status = "pass" if ran_commands and status == "skip" else status
    result.summary = summary
    result.defects.extend(defects)
    result.warnings.extend(warnings)
    result.artifacts.extend(artifacts)
    result.details = {**details, **result.details}


def _evaluate_pack(
    pack: RulePack, context: dict[str, Any], *, home: Path, run_key: str,
) -> RuleStageResult:
    stage = context["stage"]
    settings = pack.stages.get(stage, {})
    commands = settings.get("commands", [])
    use_script = pack.check_script and not settings.get("skip_script", False)
    result = RuleStageResult(pack_id=pack.pack_id, stage=stage)
    if not commands and not use_script:
        result.status, result.summary = "skip", "No checks configured for this stage."
        return result

    try:
        evidence = home / "rule-evidence" / pack.pack_id / run_key / stage
        _contained_path(home, evidence).mkdir(parents=True, exist_ok=True)
        context = dict(context, pack_id=pack.pack_id, artifact_dir=str(evidence))
        timeout_secs = _resolve_check_timeout(pack, produce=bool(context.get("produce", False)))
        with tempfile.TemporaryDirectory(prefix="hflow-rule-") as tmp:
            result_dir = Path(tmp).resolve()
            scratch_dir = result_dir / "scratch"
            scratch_dir.mkdir(parents=True, exist_ok=True)
            context = dict(context, scratch_dir=str(scratch_dir))
            command_logs = []
            for index, command in enumerate(commands, 1):
                local = dict(context, result_file=str(result_dir / f"command-{index}.json"))
                checked = _run_check(
                    ["/bin/sh", "-c", command], local, result, f"Command {index} ({command})",
                    timeout_secs=timeout_secs,
                )
                command_logs.append({"command": command, **checked})
            if command_logs:
                result.details["commands"] = command_logs
            if use_script:
                script = _rule_file(home / "rules", Path(pack.check_script))
                if script is None:
                    raise ValueError(f"Missing check script: {pack.check_script}")
                _check_script(script)
                interpreter = sys.executable if script.suffix == ".py" else "/bin/sh"
                result_file = result_dir / "result.json"
                local = dict(context, result_file=str(result_file))
                checked = _run_check(
                    [interpreter, str(script)], local, result, "Check script",
                    timeout_secs=timeout_secs,
                )
                result.details["script"] = checked
                if "returncode" in checked:
                    _read_hook_result(result, result_file, checked["stdout"], ran_commands=bool(commands))
    except (OSError, RuntimeError, ValueError) as exc:
        result.passed = False
        result.defects.append(str(exc))

    if not result.passed:
        reasons = dict.fromkeys([result.summary, *result.defects, *result.warnings])
        explanation = "; ".join(filter(None, reasons)) or "Check did not pass."
        if stage == "closeout" and not context["apply"]:
            result.status, result.passed = "pending_gate", True
            result.summary = f"Pending gate: {explanation}"
            result.warnings.append(result.summary)
        else:
            result.status = "blocked"
            result.summary = f"Gate blocked: {explanation}"
    elif not result.summary:
        result.summary = "Checks completed."
    return result


def evaluate_repo_rules(
    repo_path: str | Path,
    *,
    stage: str = "verify",
    work_dir: str | Path | None = None,
    target_sha: str = "",
    base_sha: str = "",
    apply: bool = True,
    produce: bool = False,
    home: Path | None = None,
    run_id: str = "",
    repo_hint: str | Path | None = None,
    shard_scoped: bool = False,
) -> RuleEvaluationReport:
    if stage not in VALID_RULE_STAGES:
        raise ValueError(f"Unknown rule stage: {stage!r}")
    ident, matched = match_rule_packs(repo_path, home=home, repo_hint=repo_hint)
    report = RuleEvaluationReport(repo=ident, stage=stage, matched_packs=[p.pack_id for p in matched])
    shard_briefing = stage == "briefing" and shard_scoped
    if not matched:
        if shard_briefing:
            _apply_shard_scope(report)
        return report

    base = rules_dir(home).parent
    run_key = _component(run_id or target_sha or "local", "rule evidence key")
    context = {
        "home": str(base), "run_id": run_id, "stage": stage, "repo": ident.to_dict(),
        "repo_root": ident.canonical_root,
        "work_dir": str(Path(work_dir).expanduser().resolve()) if work_dir is not None else ident.input_path,
        "target_sha": target_sha, "base_sha": base_sha, "apply": apply, "produce": produce,
    }
    report.merged_constraints = list(dict.fromkeys(item for pack in matched for item in pack.constraints))
    report.merged_criteria = list(dict.fromkeys(item for pack in matched for item in pack.acceptance_criteria))
    report.extra_verify_commands = list(dict.fromkeys(cmd for pack in matched for cmd in pack.extra_verify_commands))
    report.default_verify_command = _default_verify(matched)
    report.min_risk_tier = _min_risk(matched)
    report.briefing_blocks = [f"## {pack.title}\n\n{pack.briefing_markdown}" for pack in matched if pack.briefing_markdown]
    report.results = [_evaluate_pack(pack, context, home=base, run_key=run_key) for pack in matched]

    failed = [result for result in report.results if not result.passed]
    pending = [result for result in report.results if result.status == "pending_gate"]
    report.passed, report.blocked = not failed, bool(failed)
    if failed or pending:
        report.status = "blocked" if failed else "pending_gate"
        report.summary = "; ".join(f"{result.pack_id}: {result.summary}" for result in [*failed, *pending])
    else:
        report.status = "warn" if any(r.warnings or r.status == "warn" for r in report.results) else "pass"
        report.summary = f"Evaluated {len(matched)} rule pack(s) for {stage}."
    if shard_briefing:
        _apply_shard_scope(report)
    return report


_EXAMPLE_SCRIPT = """#!/usr/bin/env python3
import json
import sys
from pathlib import Path

context = json.load(sys.stdin)
result = {"status": "pass", "passed": True, "summary": "Example check completed."}
Path(context["result_file"]).write_text(json.dumps(result), encoding="utf-8")
"""


def _write_rule_file(path: Path, content: str, mode: int) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        staged = Path(stream.name)
        try:
            stream.write(content.encode("utf-8"))
            os.fchmod(stream.fileno(), mode)
            stream.close()
            staged.replace(path)
        finally:
            staged.unlink(missing_ok=True)


def init_rule_pack(
    pack_id: str,
    *,
    repo_path: str | Path | None = None,
    title: str = "",
    home: Path | None = None,
    force: bool = False,
) -> dict[str, Any]:
    root = _rules_root(home)
    target = root / _component(pack_id, "pack ID")
    if target.is_symlink():
        raise ValueError(f"Pack directory must not be a symlink: {target}")
    if (root / f"{pack_id}.rule.json").exists():
        raise FileExistsError(f"Single-file rule pack already exists: {pack_id}")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    target.mkdir(mode=0o700, exist_ok=force)
    name = title or pack_id
    names = resolve_repo_identity(repo_path).repo_names if repo_path is not None else (pack_id,)
    config = {
        "pack_id": pack_id, "title": name, "enabled": True, "priority": 100,
        "match": {"repo_names": list(names)}, "constraints": [], "acceptance_criteria": [], "stages": {},
        "ui_verify": {"mode": "auto"},
    }
    files = (
        ("RULES.md", f"# {name}\n\nDescribe repository-specific instructions here.\n", 0o600),
        ("check.py", _EXAMPLE_SCRIPT, 0o700),
        ("rule.json", json.dumps(config, ensure_ascii=False, indent=2) + "\n", 0o600),
    )
    for filename, _, _ in files:
        _contained_path(root, target / filename)
    for filename, content, mode in files:
        _write_rule_file(target / filename, content, mode)
    return {"ok": True, "pack_id": pack_id, "path": str(target)}


def init_delivery_rule(
    pack_id: str,
    *,
    repo_path: str | Path | None = None,
    target: str = "pr_auto_merge",
    autonomy: str = "judge",
    target_branch: str = "",
    ship_mode: str = "shell",
    ship_steps: tuple[str, ...] | list[str] = (),
    ship_instructions: str = "",
    post_ship_verify: tuple[str, ...] | list[str] = (),
    rollback_command: str = "",
    forbid_patterns: tuple[str, ...] | list[str] = (),
    title: str = "",
    home: Path | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Create or non-destructively update the `delivery` section of a repository rule pack."""
    updates: dict[str, Any] = {"target": target, "autonomy": autonomy, "ship_mode": ship_mode}
    for key, value in (
        ("target_branch", target_branch.strip()), ("ship_steps", list(ship_steps)),
        ("ship_instructions", ship_instructions.strip()), ("post_ship_verify", list(post_ship_verify)),
        ("rollback_command", rollback_command.strip()), ("forbid_patterns", list(forbid_patterns)),
    ):
        if value:
            updates[key] = value
    _parse_pack_delivery({"delivery": updates})

    root = _rules_root(home)
    target_dir = root / _component(pack_id, "pack ID")
    config = target_dir / "rule.json"
    flat = root / f"{pack_id}.rule.json"
    existed = _rule_file(root, config) is not None or _rule_file(root, flat) is not None
    if not existed:
        init_rule_pack(pack_id, repo_path=repo_path, title=title, home=home, force=force)
    path = flat if not config.exists() and flat.exists() else config
    path = _rule_file(root, path)
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("rule.json must contain an object")
    current = _parse_pack_delivery(raw)
    merged = {key: current[key] for key in current.get("_explicit_fields", ())}
    merged.update(updates)
    for key in _DELIVERY_KEYS:
        raw.pop(key, None)
    raw["delivery"] = merged
    delivery = _parse_pack_delivery(raw)
    _write_rule_file(path, json.dumps(raw, ensure_ascii=False, indent=2) + "\n", 0o600)
    return {
        "ok": True, "pack_id": pack_id, "path": str(path.parent if path == config else path),
        "updated": existed, "delivery": delivery,
    }
