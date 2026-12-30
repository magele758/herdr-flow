"""Post-unit-test UI task detection, stdlib recording harness, and artifact/gate orchestration.

The hflow process stays stdlib-only. Playwright and ffmpeg run as child process
groups (`start_new_session` + `killpg`). This module never imports Playwright and
never shells out to the external `timeout` binary.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

from .contracts import (
    AuditVerdict,
    ExecutionSpec,
    UI_TELEMETRY_SUMMARY_TYPE,
    UiVerifyGateResult,
    UiVerifyPolicy,
    VerifyResult,
    compute_pool_config,
    new_id,
    ui_verify_config,
)
from . import desktop_e2e, koto_driver, skydive_driver, ui_review


_MAX_MEDIA_BYTES = 50 * 1024 * 1024
_MAX_PUBLISH_BYTES = 100 * 1024 * 1024
_PROBE_TTL_SECS = 300.0
_PROBE_TIMEOUT_SECS = 8.0
_FFPROBE_TIMEOUT_SECS = 15.0
_FFMPEG_TIMEOUT_SECS = 30.0
_KILL_GRACE_SECS = 2.0
_OUTPUT_TAIL_LIMIT = 4000
_TEXT_LIMIT = 500
_SELECTOR_LIMIT = 500
_FILL_LIMIT = 4000
_KEYFRAME_TARGET = 12
_CONTACT_SHEET_CAP = 6

_READONLY_ROLES = frozenset({"auditor", "readonly"})
_STRONG_SUFFIXES = frozenset({
    ".tsx", ".jsx", ".vue", ".svelte", ".html", ".htm", ".css", ".scss", ".less",
})
_WEAK_SUFFIXES = frozenset({".js", ".ts", ".mjs", ".cjs"})
_DIR_WEAK_SUFFIXES = _WEAK_SUFFIXES | frozenset({".py", ".json"})
_UI_DIR_SEGMENTS = frozenset({
    "components", "pages", "views", "styles", "static", "public",
    "frontend", "web", "ui", "templates",
})
_STRONG_NAMES = frozenset({"viz_web.py", "config_ui.py", "index.html"})
_DOC_SUFFIXES = frozenset({".md", ".txt"})
_STORY_RE = re.compile(r"\.stories\.(tsx|jsx|vue|svelte|ts|js)$", re.IGNORECASE)
_SPEC_UI_RE = re.compile(r"\.(spec|test)\.(tsx|jsx)$", re.IGNORECASE)
_WEB_CONFIG_PREFIXES = (
    "next.config.",
    "vite.config.",
    "svelte.config.",
    "nuxt.config.",
    "astro.config.",
)
_WEB_DEPS = frozenset({
    "react", "react-dom", "next", "vue", "nuxt", "svelte", "@sveltejs/kit",
    "solid-js", "preact", "@angular/core", "vite", "astro", "tailwindcss",
    "@playwright/test", "playwright",
})
_STRONG_TERMS = (
    "ui", "ux", "frontend", "front-end", "css", "html", "react", "vue", "svelte",
    "tailwind", "playwright", "storybook", "screenshot",
)
_STRONG_ZH = ("界面", "前端", "页面", "样式", "可视化", "组件")
_WEAK_TERMS = ("button", "modal", "layout", "theme", "sidebar", "dashboard", "landing")
_WEAK_ZH = ("按钮", "弹窗", "布局", "主题")
_NEG_PREFIX_RE = re.compile(r"^(docs|chore|ci|refactor)(?:\b|[:/])", re.IGNORECASE)
_NEG_WORD_RE = re.compile(r"(?<![A-Za-z0-9])(readme|changelog|typo)(?![A-Za-z0-9])", re.IGNORECASE)
_ALLOWED_OPS = frozenset({"goto", "click", "fill", "wait", "assert_text", "screenshot"})
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_FORBIDDEN_SCHEMES = frozenset({"javascript", "file", "data", "vbscript"})
_BEARER_RE = re.compile(r"Bearer\s+[A-Za-z0-9._\-+/=]+", re.IGNORECASE)
_SECRET_KV_RE = re.compile(
    r"""(?i)\b(xsec_token|access[_-]?token|accessToken|auth[_-]?token|authToken|refresh[_-]?token|refreshToken|id[_-]?token|idToken|session[_-]?token|sessionToken|api[_-]?key|apiKey|client[_-]?secret|clientSecret|private[_-]?key|privateKey|token|key|secret|password|passwd)\s*[:=]\s*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s"',;&]+)"""
)
_JSON_SECRET_KV_RE = re.compile(
    r"""(?i)(["'])(xsec_token|access[_-]?token|accessToken|auth[_-]?token|authToken|refresh[_-]?token|refreshToken|id[_-]?token|idToken|session[_-]?token|sessionToken|api[_-]?key|apiKey|client[_-]?secret|clientSecret|private[_-]?key|privateKey|token|secret|password|passwd|authorization|cookie|set-cookie)\1(\s*:\s*)("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')"""
)
_SENSITIVE_OBJ_KEYS = frozenset({
    "authorization",
    "cookie",
    "cookies",
    "setcookie",
    "headers",
    "requestheaders",
    "responseheaders",
    "token",
    "accesstoken",
    "authtoken",
    "refreshtoken",
    "idtoken",
    "sessiontoken",
    "xsectoken",
    "apikey",
    "secret",
    "clientsecret",
    "privatekey",
    "password",
    "passwd",
})
_HOME_RE = re.compile(r"(?:/Users|/home)/[^\s\"']+")
_READY_RE = re.compile(br"HFLOW_UI_READY\s+(\S+)")

_PROBE_CACHE: dict[tuple[Any, ...], tuple[float, bool, str]] = {}
_FP_CACHE: dict[tuple[Any, ...], bool] = {}


@dataclass
class UiTaskDecision:
    should_run: bool = False
    status: str = "not_run"  # not_run | run
    reason: str = "non_ui"
    matched_files: list[str] = field(default_factory=list)
    matched_signals: list[str] = field(default_factory=list)
    is_ui_task: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class UiCaptureResult:
    status: str = "not_run"  # not_run | skipped_unavailable | captured | capture_error
    reason: str = ""
    mode_used: str = ""  # mode_a | mode_b | none
    runner_used: str = ""  # node | python | custom | none
    video_path: str = ""
    video_alt_paths: list[str] = field(default_factory=list)
    keyframe_paths: list[str] = field(default_factory=list)
    contact_sheet_path: str = ""
    telemetry_path: str = ""
    telemetry: dict[str, Any] = field(default_factory=dict)
    duration_ms: int = 0
    partial: bool = False
    postprocess_status: str = "not_run"
    postprocess_reason: str = ""
    output_tail: str = ""
    output_dir: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class UiVerifyRunResult:
    status: str = "not_run"  # not_run | skipped_unavailable | pass | fail | inconclusive | capture_error
    decision: str = "not_run"  # not_run | pass | fail | inconclusive
    blocked: bool = False
    reason: str = ""
    summary: str = ""
    subject_sha: str = ""
    manifest_id: str = ""
    verdict_id: str = ""
    attempt_id: str = ""
    task_decision: dict[str, Any] = field(default_factory=dict)
    capture: dict[str, Any] = field(default_factory=dict)
    review: dict[str, Any] = field(default_factory=dict)
    p0_count: int = 0
    p1_count: int = 0
    blocking_p0: list[dict[str, Any]] = field(default_factory=list)
    advisory_p1: list[dict[str, Any]] = field(default_factory=list)
    error_fingerprint: str = ""

    @property
    def passed(self) -> bool:
        return self.decision == "pass" and not self.blocked

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def redact_text(text: str, *, limit: int = _OUTPUT_TAIL_LIMIT) -> str:
    """Redact bearer tokens, secret assignments, JSON credentials, and home-directory paths."""
    if not text:
        return ""
    out = _BEARER_RE.sub("Bearer <REDACTED>", text)
    out = _JSON_SECRET_KV_RE.sub(
        lambda m: f"{m.group(1)}{m.group(2)}{m.group(1)}{m.group(3)}{m.group(4)[0]}<REDACTED>{m.group(4)[0]}",
        out,
    )
    out = _SECRET_KV_RE.sub(lambda match: f"{match.group(1)}=<REDACTED>", out)
    home = str(Path.home())
    if home and home not in ("/", "") and home in out:
        out = out.replace(home, "~")
    out = _HOME_RE.sub("~", out)
    if limit > 0 and len(out) > limit:
        out = out[:limit]
    return out


def _redact_obj(value: Any, depth: int = 0) -> Any:
    if depth > 6:
        return None
    if isinstance(value, str):
        return redact_text(value, limit=_TEXT_LIMIT)
    if isinstance(value, bool) or value is None or isinstance(value, (int, float)):
        return value
    if isinstance(value, list):
        return [_redact_obj(item, depth + 1) for item in value[:50]]
    if isinstance(value, dict):
        redacted: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 50:
                break
            norm_key = re.sub(r"[^a-z0-9]", "", str(key).lower())
            if norm_key in _SENSITIVE_OBJ_KEYS:
                continue
            redacted[str(key)[:80]] = _redact_obj(item, depth + 1)
        return redacted
    return redact_text(str(value), limit=_TEXT_LIMIT)


def _decision(should_run: bool, reason: str, *, files: list[str] | None = None, signals: list[str] | None = None) -> UiTaskDecision:
    return UiTaskDecision(
        should_run=should_run,
        status="run" if should_run else "not_run",
        reason=reason,
        matched_files=list(files or []),
        matched_signals=list(signals or []),
        is_ui_task=should_run,
    )


def _env_mode() -> str | None:
    raw = os.environ.get("HFLOW_UI_VERIFY")
    if raw is None or not str(raw).strip():
        return None
    norm = str(raw).strip().lower()
    if norm in ("0", "false", "no", "off"):
        return "off"
    if norm in ("1", "true", "yes", "always"):
        return "always"
    if norm == "auto":
        return "auto"
    return None


def _coerce_spec(spec: ExecutionSpec | UiVerifyPolicy | dict[str, Any]) -> tuple[UiVerifyPolicy, str, str, list[str], bool]:
    if isinstance(spec, ExecutionSpec):
        return spec.ui_verify, spec.title or "", spec.description or "", list(spec.paths or []), bool(spec.dry_run)
    if isinstance(spec, UiVerifyPolicy):
        return spec, "", "", [], False
    if isinstance(spec, dict):
        spec_keys = {"title", "description", "paths", "dry_run", "dryRun", "task_id", "ui_verify", "uiVerify", "formation"}
        if spec_keys.intersection(spec):
            raw_paths = spec.get("paths") or []
            paths = [str(item) for item in raw_paths] if isinstance(raw_paths, list) else []
            policy = UiVerifyPolicy.from_dict(spec.get("uiVerify", spec.get("ui_verify")))
            return (
                policy,
                str(spec.get("title") or ""),
                str(spec.get("description") or ""),
                paths,
                bool(spec.get("dry_run", spec.get("dryRun", False))),
            )
        return UiVerifyPolicy.from_dict(spec), "", "", [], False
    return UiVerifyPolicy(), "", "", [], False


def _posix_path(path: str) -> str:
    return str(path or "").replace("\\", "/").strip()


def _suffix(name: str) -> str:
    dot = name.rfind(".")
    if dot <= 0:
        return ""
    return name[dot:].lower()


def _file_signal(path: str) -> tuple[str, str]:
    """Return ``(strong|weak|'', signal_label)`` for one repo-relative path."""
    norm = _posix_path(path).lstrip("./")
    if not norm or norm.endswith("/"):
        return "", ""
    parts = [part for part in norm.split("/") if part and part != "."]
    if not parts:
        return "", ""
    name = parts[-1]
    lower = name.lower()
    suffix = _suffix(lower)
    if _STORY_RE.search(lower):
        return "strong", "stories"
    if _SPEC_UI_RE.search(lower):
        return "strong", f"suffix:{suffix or lower}"
    if name in _STRONG_NAMES or lower in _STRONG_NAMES:
        return "strong", f"name:{lower}"
    if suffix in _STRONG_SUFFIXES:
        return "strong", f"suffix:{suffix}"
    if "mods" in parts and suffix not in _DOC_SUFFIXES:
        return "strong", "mods"
    if suffix in _WEAK_SUFFIXES:
        return "weak", f"weak-suffix:{suffix}"
    lower_parts = [part.lower() for part in parts[:-1]]
    if any(part in _UI_DIR_SEGMENTS for part in lower_parts) and suffix in _DIR_WEAK_SUFFIXES:
        return "weak", f"dir:{next(part for part in lower_parts if part in _UI_DIR_SEGMENTS)}"
    return "", ""


def _is_concrete_file(path: str, work_dir: str) -> bool:
    norm = _posix_path(path).strip()
    if norm in ("", ".", "./"):
        return False
    if norm.endswith("/"):
        return False
    candidate = Path(norm)
    if not candidate.is_absolute():
        candidate = Path(work_dir) / norm
    try:
        if candidate.is_dir():
            return False
        if candidate.is_file():
            return True
    except OSError:
        return False
    name = _posix_path(norm).rstrip("/").rsplit("/", 1)[-1]
    return bool(_suffix(name.lower()))


def _term_present(text: str, term: str) -> bool:
    pattern = re.compile(rf"(?<![A-Za-z0-9]){re.escape(term)}(?![A-Za-z0-9])", re.IGNORECASE)
    return pattern.search(text) is not None


def _text_signals(title: str, description: str) -> tuple[bool, bool, bool, list[str]]:
    blob = f"{title}\n{description}"
    signals: list[str] = []
    strong = False
    for term in _STRONG_TERMS:
        if _term_present(blob, term):
            strong = True
            signals.append(f"text:{term.lower()}")
            break
    if not strong:
        for term in _STRONG_ZH:
            if term in blob:
                strong = True
                signals.append(f"text:{term}")
                break
    weak = False
    for term in _WEAK_TERMS:
        if _term_present(blob, term):
            weak = True
            signals.append(f"text-weak:{term.lower()}")
            break
    if not weak:
        for term in _WEAK_ZH:
            if term in blob:
                weak = True
                signals.append(f"text-weak:{term}")
                break
    negative = bool(_NEG_PREFIX_RE.match(title.strip())) or bool(_NEG_WORD_RE.search(blob)) or ("文档" in blob)
    if negative:
        signals.append("text-negative")
    return strong, weak, negative, signals


def _web_fingerprint(work_dir: str) -> bool:
    root = Path(work_dir)
    pkg = root / "package.json"
    try:
        if pkg.is_file():
            stat = pkg.stat()
            key: tuple[Any, ...] = (str(root), int(stat.st_mtime_ns), int(stat.st_size))
        else:
            key = (str(root), 0, 0)
    except OSError:
        return False
    cached = _FP_CACHE.get(key)
    if cached is not None:
        return cached
    hit = False
    if pkg.is_file():
        try:
            data = json.loads(pkg.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeError):
            data = {}
        if isinstance(data, dict):
            names: set[str] = set()
            for field_name in ("dependencies", "devDependencies"):
                block = data.get(field_name)
                if isinstance(block, dict):
                    names.update(str(name) for name in block)
            hit = bool(names & _WEB_DEPS)
    if not hit:
        try:
            for child in root.iterdir():
                name = child.name
                if name == "angular.json" or any(name.startswith(prefix) for prefix in _WEB_CONFIG_PREFIXES):
                    hit = True
                    break
        except OSError:
            hit = False
    _FP_CACHE[key] = hit
    return hit


def _weak_confirmed(work_dir: str, weak_text: bool, negative: bool) -> tuple[bool, list[str]]:
    if negative:
        return False, []
    if weak_text:
        return True, []
    if _web_fingerprint(work_dir):
        return True, ["fingerprint"]
    return False, []


def _nul_split(blob: bytes | str | None) -> list[str]:
    if not blob:
        return []
    if isinstance(blob, str):
        raw_parts = blob.split("\0")
    else:
        raw_parts = blob.split(b"\0")
        return [part.decode("utf-8", "surrogateescape") for part in raw_parts if part]
    return [part for part in raw_parts if part]


def _default_git_name_only(work_dir: str, base_sha: str) -> list[str] | None:
    ref = base_sha.strip() or "HEAD"
    try:
        diff = subprocess.run(
            ["git", "-C", work_dir, "diff", "--name-only", "-z", "--diff-filter=ACMRTUXB", ref],
            stdin=subprocess.DEVNULL,
            check=False,
            capture_output=True,
            timeout=20,
        )
        others = subprocess.run(
            ["git", "-C", work_dir, "ls-files", "--others", "--exclude-standard", "-z"],
            stdin=subprocess.DEVNULL,
            check=False,
            capture_output=True,
            timeout=20,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if diff.returncode != 0:
        return None
    names = _nul_split(diff.stdout)
    if others.returncode == 0:
        names.extend(_nul_split(others.stdout))
    seen: set[str] = set()
    ordered: list[str] = []
    for name in names:
        if name not in seen:
            seen.add(name)
            ordered.append(name)
    return ordered


def _load_changed_files(
    work_dir: str,
    base_sha: str,
    git_name_only: Callable[[str, str], list[str] | None] | None,
    changed_files: list[str] | None,
) -> list[str] | None:
    if changed_files is not None:
        return [str(item) for item in changed_files]
    if git_name_only is not None:
        try:
            loaded = git_name_only(work_dir, base_sha)
        except Exception:
            return None
        if loaded is None:
            return None
        return [str(item) for item in loaded]
    return _default_git_name_only(work_dir, base_sha)


def _partition_signals(paths: list[str]) -> tuple[list[str], list[str], list[str]]:
    strong: list[str] = []
    weak: list[str] = []
    labels: list[str] = []
    for path in paths:
        kind, label = _file_signal(path)
        if kind == "strong":
            strong.append(path)
            if label:
                labels.append(label)
        elif kind == "weak":
            weak.append(path)
            if label:
                labels.append(label)
    return strong, weak, labels


def _scenario_actions(policy: UiVerifyPolicy) -> list[Any]:
    scenario = policy.scenario if isinstance(policy.scenario, dict) else {}
    actions = scenario.get("actions")
    if isinstance(actions, list):
        return actions
    return []


def classify_ui_task(
    spec: ExecutionSpec | UiVerifyPolicy | dict[str, Any],
    *,
    work_dir: str = ".",
    base_sha: str = "",
    role: str = "",
    git_name_only: Callable[[str, str], list[str] | None] | None = None,
    changed_files: list[str] | None = None,
    user_cfg: dict[str, Any] | None = None,
) -> UiTaskDecision:
    """In auto mode, prefer explicit targets and changed files over task wording."""
    policy, title, description, paths, dry_run = _coerce_spec(spec)
    env_mode = _env_mode()
    role_norm = (role or "").strip().lower()

    if env_mode == "off" or (env_mode is None and policy.mode == "off"):
        return _decision(False, "disabled")
    if dry_run or role_norm in _READONLY_ROLES:
        return _decision(False, "readonly")
    if policy.enabled is False and env_mode != "always":
        return _decision(False, "explicit_off")

    mode = "auto"
    if env_mode == "always" or policy.enabled is True or policy.mode == "always":
        mode = "always"
    elif env_mode == "auto":
        mode = "auto"
    else:
        cfg = user_cfg if isinstance(user_cfg, dict) else ui_verify_config()
        cfg_mode = str(cfg.get("mode", "auto") or "auto").strip().lower()
        if cfg_mode == "off":
            return _decision(False, "disabled")
        if cfg_mode == "always":
            mode = "always"

    if mode == "always":
        return _decision(True, "mode_always", signals=["mode:always"])

    strong_text, weak_text, negative, text_labels = _text_signals(title, description)
    if (
        policy.base_url.strip() or policy.record_command.strip() or policy.video_path.strip()
        or policy.driver in ("skydive", "koto") or _scenario_actions(policy)
    ):
        return _decision(True, "explicit", signals=["explicit", *text_labels])

    strong_paths, weak_paths, file_labels = _partition_signals(paths)
    if strong_paths:
        return _decision(True, "path_strong", files=strong_paths, signals=[*file_labels, *text_labels])

    concrete = bool(paths) and all(_is_concrete_file(path, work_dir) for path in paths)
    # Keep the no-git fast path for concrete paths that need no text fallback.
    changed = None
    if strong_text or not concrete or changed_files is not None or git_name_only is not None:
        changed = _load_changed_files(work_dir, base_sha, git_name_only, changed_files)
    diff_strong, diff_weak, diff_labels = _partition_signals(changed or [])
    if changed and not diff_strong and not diff_weak:
        return _decision(False, "non_ui_diff", files=changed, signals=text_labels)
    if not changed and strong_text:
        return _decision(True, "text_strong", signals=text_labels)

    if concrete and not strong_text:
        if weak_paths:
            confirmed, extra = _weak_confirmed(work_dir, weak_text, negative)
            if confirmed:
                return _decision(
                    True,
                    "path_weak_confirmed",
                    files=weak_paths,
                    signals=[*file_labels, *text_labels, *extra],
                )
        return _decision(False, "paths_non_ui", files=list(paths), signals=[*file_labels, *text_labels])

    if changed is None:
        return _decision(False, "diff_unavailable", signals=text_labels)
    if diff_strong:
        return _decision(True, "diff_strong", files=diff_strong, signals=[*diff_labels, *text_labels])
    if diff_weak:
        confirmed, extra = _weak_confirmed(work_dir, strong_text or weak_text, negative)
        if confirmed:
            return _decision(
                True,
                "diff_weak_confirmed",
                files=diff_weak,
                signals=[*diff_labels, *text_labels, *extra],
            )
    return _decision(False, "non_ui", files=list(changed), signals=[*diff_labels, *text_labels])


def _shutdown_group(proc: subprocess.Popen[Any] | None, *, force: bool) -> None:
    if proc is None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError, TypeError, ValueError):
        pass
    try:
        proc.wait(timeout=_KILL_GRACE_SECS)
    except subprocess.TimeoutExpired:
        force = True
    except Exception:
        pass
    if force:
        try:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError, TypeError, ValueError):
            pass
        try:
            proc.wait(timeout=_KILL_GRACE_SECS)
        except Exception:
            pass


def _spawn(argv: list[str], *, cwd: str, env: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        argv,
        cwd=cwd or None,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )


def _run_group(
    argv: list[str],
    *,
    cwd: str,
    env: dict[str, str],
    timeout: float,
) -> tuple[int, bytes, bool]:
    proc = _spawn(argv, cwd=cwd, env=env)
    timed_out = False
    data = b""
    try:
        try:
            data, _ = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            data = exc.output or b""
        code = proc.returncode
        if timed_out and code is None:
            code = 124
        if code is None:
            code = 1
        return int(code), data, timed_out
    finally:
        _shutdown_group(proc, force=timed_out)


def _child_env(base: dict[str, str] | None, **updates: str) -> dict[str, str]:
    env = dict(os.environ)
    if base:
        env.update({str(key): str(value) for key, value in base.items()})
    for key, value in updates.items():
        if value is not None:
            env[str(key)] = str(value)
    return env


def _prepare_output_dir(output_dir: str | Path) -> Path:
    if output_dir:
        path = Path(output_dir)
        path.mkdir(parents=True, exist_ok=True)
    else:
        path = Path(tempfile.mkdtemp(prefix="hflow-ui-"))
    os.chmod(path, 0o700)
    return path


def _write_private(path: Path, content: str) -> None:
    if path.is_symlink() or desktop_e2e.has_symlink_component(path):
        raise OSError(f"Refusing to write through symlink path: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, 0o600)
    try:
        os.write(fd, content.encode("utf-8"))
        if hasattr(os, "fchmod"):
            os.fchmod(fd, 0o600)
    finally:
        os.close(fd)


def _loopback_url(url: str) -> bool:
    parts = urllib.parse.urlparse((url or "").strip())
    if parts.scheme.lower() not in ("http", "https"):
        return False
    host = (parts.hostname or "").strip().lower()
    return host in _LOOPBACK_HOSTS


def _forbidden_url(url: str) -> bool:
    parts = urllib.parse.urlparse((url or "").strip())
    return parts.scheme.lower() in _FORBIDDEN_SCHEMES


def _target_allowed(url: str, base_url: str, *, allow_remote: bool) -> bool:
    text = (url or "").strip()
    if not text or _forbidden_url(text):
        return False
    parsed = urllib.parse.urlparse(text)
    if not parsed.scheme:
        if _forbidden_url(base_url):
            return False
        if not base_url:
            return False
        return bool(allow_remote or _loopback_url(base_url))
    if _forbidden_url(text):
        return False
    if allow_remote:
        return parsed.scheme.lower() in ("http", "https")
    return _loopback_url(text)


def _safe_frame_name(name: str, fallback: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]", "", name or "")
    return cleaned or fallback


def _selector_ok(selector: str) -> bool:
    if not isinstance(selector, str):
        return False
    if not selector.strip() or "\n" in selector or "\r" in selector:
        return False
    return len(selector) <= _SELECTOR_LIMIT


def _normalize_actions(policy: UiVerifyPolicy, base_url: str) -> tuple[list[dict[str, Any]] | None, str]:
    raw = _scenario_actions(policy)
    if not base_url and not policy.dev_server_command.strip():
        return None, "no_base_url"
    if policy.base_url.strip():
        if _forbidden_url(policy.base_url) or not _target_allowed(policy.base_url, policy.base_url, allow_remote=policy.allow_remote):
            return None, "bad_scenario"
    if not raw:
        if not base_url:
            return [], ""
        return [
            {"op": "goto", "url": "/"},
            {"op": "screenshot", "name": "01-initial"},
            {"op": "wait", "until": "networkidle"},
            {"op": "screenshot", "name": "02-settled"},
        ], ""
    actions: list[dict[str, Any]] = []
    for index, item in enumerate(raw, start=1):
        if not isinstance(item, dict):
            return None, "bad_scenario"
        op = str(item.get("op") or item.get("action") or item.get("type") or "").strip()
        if op not in _ALLOWED_OPS:
            return None, "bad_scenario"
        action: dict[str, Any] = {"op": op}
        if op == "goto":
            target = str(item.get("url") or item.get("path") or "").strip()
            if not _target_allowed(target, base_url or policy.base_url, allow_remote=policy.allow_remote):
                return None, "bad_scenario"
            action["url"] = target
        elif op in ("click", "assert_text", "fill", "wait"):
            selector = item.get("selector")
            if op != "wait" or selector:
                if selector is not None and not _selector_ok(str(selector)):
                    return None, "bad_scenario"
                if op != "wait" and not _selector_ok(str(selector or "")):
                    return None, "bad_scenario"
                if selector:
                    action["selector"] = str(selector)
            if op == "fill":
                text = str(item.get("text") if item.get("text") is not None else item.get("value") or "")
                if len(text) > _FILL_LIMIT:
                    return None, "bad_scenario"
                action["text"] = text
            if op == "assert_text":
                action["text"] = str(item.get("text") or "")
            if op == "wait":
                until = str(item.get("until") or item.get("state") or "").strip()
                if until:
                    action["until"] = until
                if item.get("ms") is not None:
                    try:
                        action["ms"] = max(0, min(10_000, int(item.get("ms"))))
                    except (TypeError, ValueError):
                        return None, "bad_scenario"
                if not action.get("selector") and not action.get("until") and "ms" not in action:
                    return None, "bad_scenario"
        elif op == "screenshot":
            action["name"] = _safe_frame_name(str(item.get("name") or f"{index:02d}-frame"), f"{index:02d}-frame")
        timeout_ms = item.get("timeoutMs", item.get("timeout_ms"))
        if timeout_ms is not None:
            try:
                action["timeoutMs"] = max(1, min(10_000, int(timeout_ms)))
            except (TypeError, ValueError):
                return None, "bad_scenario"
        actions.append(action)
    return actions, ""


class _LoopbackRedirect(urllib.request.HTTPRedirectHandler):
    def __init__(self, *, allow_remote: bool) -> None:
        super().__init__()
        self.allow_remote = allow_remote

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        if _forbidden_url(newurl) or (not self.allow_remote and not _loopback_url(newurl)):
            raise urllib.error.URLError("redirect left loopback")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _http_ready(url: str, *, allow_remote: bool, timeout: float = 2.0) -> bool:
    if not url or _forbidden_url(url):
        return False
    if not allow_remote and not _loopback_url(url):
        return False
    budget = float(timeout)
    if budget <= 0.0:
        return False
    deadline = time.monotonic() + budget
    # A workstation proxy must never handle loopback traffic. For remote
    # targets urllib's default handler honors the environment and NO_PROXY.
    proxy = urllib.request.ProxyHandler({}) if _loopback_url(url) else urllib.request.ProxyHandler()
    opener = urllib.request.build_opener(proxy, _LoopbackRedirect(allow_remote=allow_remote))
    result_box: list[bool] = [False]

    def _probe() -> None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        try:
            with opener.open(url, timeout=remaining) as response:
                final = response.geturl()
                if not allow_remote and not _loopback_url(final):
                    return
                status = getattr(response, "status", None)
                if status is None:
                    status = response.getcode()
                result_box[0] = 200 <= int(status) < 400
        except Exception:
            return

    # Bound total wall-clock latency (including DNS resolution, multi-homed connect
    # retries, and redirect chains) strictly to `budget` seconds without inflating small timeouts.
    worker = threading.Thread(target=_probe, daemon=True)
    worker.start()
    wait_secs = deadline - time.monotonic()
    if wait_secs > 0:
        worker.join(timeout=wait_secs)
    return result_box[0] if not worker.is_alive() else False


def _read_some(stream: Any) -> bytes:
    if stream is None:
        return b""
    fd: Any = None
    try:
        fd = stream.fileno()
    except (AttributeError, OSError, ValueError, TypeError):
        fd = None
    if isinstance(fd, int):
        try:
            os.set_blocking(fd, False)
            chunk = os.read(fd, 8192)
        except BlockingIOError:
            return b""
        except OSError:
            return b""
        return chunk if isinstance(chunk, (bytes, bytearray)) else b""
    try:
        data = stream.read(8192)
    except Exception:
        return b""
    return data if isinstance(data, (bytes, bytearray)) else b""


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _cache_get(key: tuple[Any, ...]) -> tuple[bool, str] | None:
    found = _PROBE_CACHE.get(key)
    if not found:
        return None
    stored_at, ok, detail = found
    if time.monotonic() - stored_at > _PROBE_TTL_SECS:
        _PROBE_CACHE.pop(key, None)
        return None
    return ok, detail


def _cache_put(key: tuple[Any, ...], ok: bool, detail: str) -> None:
    _PROBE_CACHE[key] = (time.monotonic(), ok, detail)


def _has_playwright(node_modules: Path) -> bool:
    return (node_modules / "playwright").is_dir() or (node_modules / "playwright-core").is_dir()


def _package_version(node_modules: Path) -> str:
    for name in ("playwright", "playwright-core"):
        meta = node_modules / name / "package.json"
        try:
            data = json.loads(meta.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeError):
            continue
        if isinstance(data, dict) and data.get("version"):
            return str(data["version"])
    return "unknown"


def _node_candidates(work_dir: str) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    seen: set[str] = set()

    def add(label: str, raw: str) -> None:
        path = Path(raw).expanduser()
        if path.name in ("playwright", "playwright-core"):
            path = path.parent
        try:
            resolved = str(path.resolve())
        except OSError:
            resolved = str(path)
        if resolved in seen or not _has_playwright(Path(resolved)):
            return
        seen.add(resolved)
        found.append((label, resolved))

    root = Path(work_dir)
    add("repo", str(root / "node_modules"))
    env_path = os.environ.get("HFLOW_PLAYWRIGHT_NODE_MODULES", "").strip()
    if env_path:
        add("env", env_path)
    try:
        current = root.resolve()
    except OSError:
        current = root
    while True:
        parent = current.parent
        if parent == current:
            break
        add("parent_walk", str(parent / "node_modules"))
        if any(label == "parent_walk" for label, _path in found):
            break
        current = parent
    return found


_NODE_PROBE = r"""
const fs = require("fs");
let playwright;
try { playwright = require("playwright"); }
catch (err) { playwright = require("playwright-core"); }
(async () => {
  const browser = await playwright.chromium.launch({ headless: true });
  await browser.close();
})().catch((err) => {
  console.error(String(err && err.stack || err));
  process.exit(1);
});
"""

_PY_PROBE = r"""
import sys
try:
    from playwright.async_api import async_playwright
except Exception as exc:
    print(exc, file=sys.stderr)
    raise SystemExit(1)
import asyncio

async def _main():
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(headless=True)
        await browser.close()

try:
    asyncio.run(_main())
except Exception as exc:
    print(exc, file=sys.stderr)
    raise SystemExit(1)
"""

_NODE_HARNESS = r"""
"use strict";
const fs = require("fs");
const path = require("path");
let playwright;
try { playwright = require("playwright"); }
catch (err) { playwright = require("playwright-core"); }

function redact(text) {
  return String(text || "")
    .replace(/Bearer\s+[A-Za-z0-9._\-+/=]+/gi, "Bearer <REDACTED>")
    .replace(/\b(token|key|secret|password)\s*=\s*\S+/gi, "$1=<REDACTED>")
    .replace(/\/(?:Users|home)\/[^\s]+/g, "~")
    .slice(0, 500);
}

(async () => {
  const spec = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
  const outDir = spec.outputDir;
  const frames = path.join(outDir, "keyframes");
  fs.mkdirSync(frames, { recursive: true });
  const telemetry = { console_errors: [], pageerrors: [], http_errors: [] };
  const push = (bucket, item) => {
    if (telemetry[bucket].length < 50) telemetry[bucket].push(item);
  };
  let code = 0;
  let autoShots = 0;
  let browser;
  let context;
  try {
    browser = await playwright.chromium.launch({ headless: true });
    context = await browser.newContext({
      viewport: { width: 1280, height: 720 },
      recordVideo: { dir: outDir, size: { width: 1280, height: 720 } },
    });
    const page = await context.newPage();
    if (!spec.allowRemote) {
      await context.route("**/*", (route) => {
        const rawUrl = route.request().url();
        if (/^https?:/i.test(rawUrl)) {
          try {
            const host = new URL(rawUrl).hostname.toLowerCase();
            if (host !== "127.0.0.1" && host !== "localhost" && host !== "::1" && host !== "[::1]") {
              return route.abort("blockedbyclient");
            }
          } catch (_e) {
            return route.abort("blockedbyclient");
          }
        }
        return route.continue();
      });
    }
    page.on("console", (msg) => {
      if (msg.type() === "error") push("console_errors", { text: redact(msg.text()) });
    });
    page.on("pageerror", (err) => push("pageerrors", { text: redact(err && err.message) }));
    page.on("response", (res) => {
      if (res.status() >= 400) push("http_errors", { status: res.status(), url: redact(res.url()) });
    });
    const snapAuto = async (op) => {
      if (!spec.autoActionScreenshots) return;
      if (op !== "goto" && op !== "click" && op !== "fill") return;
      if (autoShots >= 12) return;
      autoShots += 1;
      const name = "act-" + String(autoShots).padStart(2, "0") + "-" + op;
      await page.screenshot({ path: path.join(frames, name + ".png") });
    };
    for (const action of spec.actions || []) {
      const timeout = action.timeoutMs || 10000;
      if (action.op === "goto") {
        const target = /^https?:\/\//i.test(action.url) ? action.url : new URL(action.url, spec.baseUrl).toString();
        await page.goto(target, { waitUntil: "domcontentloaded", timeout });
        await snapAuto("goto");
      } else if (action.op === "click") {
        await page.click(action.selector, { timeout });
        await snapAuto("click");
      } else if (action.op === "fill") {
        await page.fill(action.selector, action.text || "", { timeout });
        await snapAuto("fill");
      } else if (action.op === "wait") {
        if (action.until === "networkidle") await page.waitForLoadState("networkidle", { timeout });
        else if (typeof action.ms === "number") await page.waitForTimeout(Math.min(action.ms, 10000));
        else if (action.selector) await page.waitForSelector(action.selector, { state: action.until || "visible", timeout });
      } else if (action.op === "assert_text") {
        const got = await page.textContent(action.selector, { timeout });
        if (String(got || "").indexOf(action.text || "") === -1) { code = 2; break; }
      } else if (action.op === "screenshot") {
        const name = String(action.name || "frame").replace(/[^A-Za-z0-9_-]/g, "") || "frame";
        await page.screenshot({ path: path.join(frames, name + ".png") });
      }
    }
  } catch (err) {
    push("pageerrors", { text: redact(err && err.message) });
    code = code || 3;
  } finally {
    if (context) {
      try { await context.close(); } catch (_closeErr) {}
    }
    if (browser) {
      try { await browser.close(); } catch (_closeErr) {}
    }
  }
  const videos = fs.readdirSync(outDir).filter((name) => name.endsWith(".webm") || name.endsWith(".mp4"));
  if (videos.length && !fs.existsSync(path.join(outDir, "recording.webm")) && !fs.existsSync(path.join(outDir, "recording.mp4"))) {
    const first = videos[0];
    const ext = path.extname(first) === ".mp4" ? ".mp4" : ".webm";
    fs.renameSync(path.join(outDir, first), path.join(outDir, "recording" + ext));
  }
  fs.writeFileSync(path.join(outDir, "telemetry.json"), JSON.stringify(telemetry));
  process.exit(code);
})().catch((err) => {
  console.error(redact(err && err.stack || err));
  process.exit(1);
});
"""

_PY_HARNESS = r"""
import json, re, sys
from pathlib import Path

def redact(text):
    out = re.sub(r"Bearer\s+[A-Za-z0-9._\-+/=]+", "Bearer <REDACTED>", str(text or ""), flags=re.I)
    out = re.sub(r"(?i)\b(token|key|secret|password)\s*=\s*\S+", r"\1=<REDACTED>", out)
    out = re.sub(r"/(?:Users|home)/[^\s]+", "~", out)
    return out[:500]

spec = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
out = Path(spec["outputDir"])
frames = out / "keyframes"
frames.mkdir(parents=True, exist_ok=True)
telemetry = {"console_errors": [], "pageerrors": [], "http_errors": []}

def push(bucket, item):
    if len(telemetry[bucket]) < 50:
        telemetry[bucket].append(item)

from playwright.sync_api import sync_playwright

code = 0
auto_shots = {"n": 0}
with sync_playwright() as playwright:
    browser = None
    context = None
    try:
        browser = playwright.chromium.launch(headless=True)
        context = browser.new_context(viewport={"width": 1280, "height": 720}, record_video_dir=str(out), record_video_size={"width": 1280, "height": 720})
        page = context.new_page()
        if not spec.get("allowRemote"):
            from urllib.parse import urlsplit as _urlsplit
            def _guard_route(route):
                raw_url = route.request.url
                if raw_url.lower().startswith(("http://", "https://")):
                    host = (_urlsplit(raw_url).hostname or "").lower()
                    if host not in ("127.0.0.1", "localhost", "::1"):
                        route.abort("blockedbyclient")
                        return
                route.continue_()
            context.route("**/*", _guard_route)
        page.on("console", lambda msg: push("console_errors", {"text": redact(msg.text)}) if msg.type == "error" else None)
        page.on("pageerror", lambda err: push("pageerrors", {"text": redact(getattr(err, "message", err))}))
        page.on("response", lambda res: push("http_errors", {"status": res.status, "url": redact(res.url)}) if res.status >= 400 else None)
        def snap_auto(op):
            if not spec.get("autoActionScreenshots"):
                return
            if op not in ("goto", "click", "fill"):
                return
            if auto_shots["n"] >= 12:
                return
            auto_shots["n"] += 1
            page.screenshot(path=str(frames / f"act-{auto_shots['n']:02d}-{op}.png"))
        for action in spec.get("actions") or []:
            timeout = int(action.get("timeoutMs") or 10000)
            op = action.get("op")
            if op == "goto":
                target = action["url"]
                if not target.startswith("http"):
                    from urllib.parse import urljoin
                    target = urljoin(spec["baseUrl"], target)
                page.goto(target, wait_until="domcontentloaded", timeout=timeout)
                snap_auto("goto")
            elif op == "click":
                page.click(action["selector"], timeout=timeout)
                snap_auto("click")
            elif op == "fill":
                page.fill(action["selector"], action.get("text") or "", timeout=timeout)
                snap_auto("fill")
            elif op == "wait":
                if action.get("until") == "networkidle":
                    page.wait_for_load_state("networkidle", timeout=timeout)
                elif "ms" in action:
                    page.wait_for_timeout(min(int(action["ms"]), 10000))
                elif action.get("selector"):
                    page.wait_for_selector(action["selector"], state=action.get("until") or "visible", timeout=timeout)
            elif op == "assert_text":
                got = page.text_content(action["selector"], timeout=timeout) or ""
                if (action.get("text") or "") not in got:
                    code = 2
                    break
            elif op == "screenshot":
                name = re.sub(r"[^A-Za-z0-9_-]", "", action.get("name") or "frame") or "frame"
                page.screenshot(path=str(frames / f"{name}.png"))
    except Exception as exc:
        push("pageerrors", {"text": redact(exc)})
        code = code or 3
    finally:
        if context is not None:
            try:
                context.close()
            except Exception:
                pass
        if browser is not None:
            try:
                browser.close()
            except Exception:
                pass

videos = [p for p in out.iterdir() if p.suffix in (".webm", ".mp4")]
if videos and not (out / "recording.webm").exists() and not (out / "recording.mp4").exists():
    dest = out / ("recording.mp4" if videos[0].suffix == ".mp4" else "recording.webm")
    videos[0].rename(dest)
(out / "telemetry.json").write_text(json.dumps(telemetry), encoding="utf-8")
raise SystemExit(code)
"""


def _probe_failure_reason(detail: str) -> str:
    text = detail.lower()
    if "executable doesn't exist" in text or "playwright install" in text or "no module named" in text or "cannot find module" in text:
        return "browser_unavailable"
    return "browser_unavailable"


def _probe_runners(work_dir: str, policy: UiVerifyPolicy) -> tuple[str, str, str]:
    """Return ``(runner, resolved_from, error_tail)``. runner is empty when none launch."""
    want = policy.runner if policy.runner in ("auto", "node", "python") else "auto"
    details: list[str] = []
    if want in ("auto", "node"):
        node = shutil.which("node")
        if node:
            for label, modules in _node_candidates(work_dir):
                version = _package_version(Path(modules))
                key = ("node", node, modules, version)
                cached = _cache_get(key)
                if cached is None:
                    probe_dir = Path(tempfile.mkdtemp(prefix="hflow-ui-probe-"))
                    try:
                        script = probe_dir / "probe.cjs"
                        _write_private(script, _NODE_PROBE)
                        code, output, timed_out = _run_group(
                            [node, str(script)],
                            cwd=work_dir,
                            env=_child_env(None, NODE_PATH=modules),
                            timeout=_PROBE_TIMEOUT_SECS,
                        )
                        detail = redact_text(output.decode("utf-8", "replace"))
                        ok = code == 0 and not timed_out
                        _cache_put(key, ok, detail)
                    finally:
                        shutil.rmtree(probe_dir, ignore_errors=True)
                else:
                    ok, detail = cached
                if ok:
                    return "node", label, ""
                if detail:
                    details.append(detail)
        elif want == "node":
            details.append("node missing")
    if want in ("auto", "python"):
        python = sys.executable or shutil.which("python3") or "python3"
        key = ("python", python)
        cached = _cache_get(key)
        if cached is None:
            probe_dir = Path(tempfile.mkdtemp(prefix="hflow-ui-probe-"))
            try:
                script = probe_dir / "probe.py"
                _write_private(script, _PY_PROBE)
                code, output, timed_out = _run_group(
                    [python, str(script)],
                    cwd=work_dir,
                    env=_child_env(None),
                    timeout=_PROBE_TIMEOUT_SECS,
                )
                detail = redact_text(output.decode("utf-8", "replace"))
                ok = code == 0 and not timed_out
                _cache_put(key, ok, detail)
            finally:
                shutil.rmtree(probe_dir, ignore_errors=True)
        else:
            ok, detail = cached
        if ok:
            return "python", "python", ""
        if detail:
            details.append(detail)
    tail = redact_text("\n".join(details))
    return "", "", tail or _probe_failure_reason("\n".join(details))


def _file_is_unsafe(path: Path) -> str:
    try:
        if path.is_symlink():
            return "symlink"
        if not path.is_file():
            return "missing"
        if path.stat().st_size > _MAX_MEDIA_BYTES:
            return "oversize"
    except OSError:
        return "missing"
    return ""


def _iter_videos(out: Path) -> list[Path]:
    preferred = [out / "recording.mp4", out / "recording.webm", out / "review.mp4"]
    found: list[Path] = []
    seen: set[Path] = set()
    for path in preferred:
        if path.exists() or path.is_symlink():
            found.append(path)
            seen.add(path)
    extras: list[Path] = []
    try:
        children = list(out.iterdir())
    except OSError:
        children = []
    for path in children:
        if path in seen:
            continue
        if path.suffix.lower() in (".mp4", ".webm"):
            extras.append(path)
    extras.sort(key=lambda item: item.name)
    return found + extras


def _iter_pngs(out: Path) -> list[Path]:
    found: list[Path] = []
    frames = out / "keyframes"
    try:
        if frames.is_dir() and not frames.is_symlink():
            found.extend(sorted(path for path in frames.iterdir() if path.suffix.lower() == ".png"))
    except OSError:
        pass
    try:
        found.extend(sorted(
            path for path in out.iterdir()
            if path.suffix.lower() == ".png" and path.name != "contact-sheet.png"
        ))
    except OSError:
        pass
    unique: list[Path] = []
    seen: set[str] = set()
    for path in found:
        key = str(path)
        if key not in seen:
            seen.add(key)
            unique.append(path)
    return unique


def _load_telemetry(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return {}
    if not isinstance(data, dict):
        return {}
    redacted = _redact_obj(data)
    return redacted if isinstance(redacted, dict) else {}


def _apply_collection(result: UiCaptureResult, out: Path, *, exit_code: int, timed_out: bool, output: bytes) -> UiCaptureResult:
    unsafe = False
    videos: list[str] = []
    for path in _iter_videos(out):
        problem = _file_is_unsafe(path)
        if problem:
            unsafe = True
            result.partial = True
            continue
        videos.append(str(path))
    frames: list[str] = []
    for path in _iter_pngs(out):
        problem = _file_is_unsafe(path)
        if problem:
            unsafe = True
            result.partial = True
            continue
        frames.append(str(path))
    telemetry_path = out / "telemetry.json"
    if telemetry_path.exists() and not telemetry_path.is_symlink():
        result.telemetry_path = str(telemetry_path)
        result.telemetry = _load_telemetry(telemetry_path)
    result.output_tail = redact_text(output.decode("utf-8", "replace"))
    if videos:
        result.video_path = videos[0]
        result.video_alt_paths = videos[1:]
    result.keyframe_paths = frames
    has_media = bool(videos or frames)
    if timed_out:
        result.status = "capture_error"
        result.reason = "timeout"
        result.partial = result.partial or has_media
        return result
    if exit_code == 127:
        result.status = "skipped_unavailable"
        result.reason = "record_command_missing"
        return result
    if exit_code == 2:
        result.status = "capture_error"
        result.reason = "assertion_failed"
        result.partial = has_media
        return result
    if exit_code == 3:
        result.status = "capture_error"
        result.reason = "page_crash"
        result.partial = has_media
        return result
    if exit_code != 0:
        result.status = "capture_error"
        result.reason = "command_failed"
        result.partial = has_media
        return result
    if unsafe and not has_media:
        result.status = "capture_error"
        result.reason = "unsafe_output"
        return result
    if not has_media:
        result.status = "capture_error"
        result.reason = "no_media"
        return result
    result.status = "captured"
    result.reason = ""
    return result


def _tool_path(name: str) -> str:
    found = shutil.which(name)
    return found or ""


def _spread_frames(items: list[str], limit: int) -> list[str]:
    """Keep a spread of ``items``, including the last frame when the list is cut."""
    if limit <= 0 or not items:
        return []
    if len(items) <= limit:
        return list(items)
    if limit == 1:
        return [items[-1]]
    return _evenly_spaced(items, limit)


def _cap_keyframes(paths: list[str], limit: int) -> list[str]:
    """Keep at most ``limit`` frames.

    Action shots and sampled ``kf-`` frames share the budget. Each series keeps
    its first and last frame plus an even spread, so a long action list cannot
    drop every earlier video sample or the final action shot.
    """
    if limit <= 0 or not paths:
        return []
    if len(paths) <= limit:
        return list(paths)
    actions = [path for path in paths if not Path(path).name.startswith("kf-")]
    sampled = [path for path in paths if Path(path).name.startswith("kf-")]
    if not actions or not sampled:
        return _spread_frames(sampled or actions, limit)
    action_budget = max(1, int(round(limit * len(actions) / (len(actions) + len(sampled)))))
    action_budget = min(len(actions), action_budget, limit - 1)
    sample_budget = min(len(sampled), limit - action_budget)
    if sample_budget < 1:
        sample_budget = 1
        action_budget = min(len(actions), limit - 1)
    picked = _spread_frames(actions, action_budget) + _spread_frames(sampled, sample_budget)
    order = {path: index for index, path in enumerate(paths)}
    picked.sort(key=lambda path: order.get(path, 0))
    return picked


def _with_output_dir(result: UiCaptureResult, out: Path) -> UiCaptureResult:
    result.output_dir = str(out)
    return result


def _evenly_spaced(items: list[str], limit: int) -> list[str]:
    """Pick up to ``limit`` items, including both ends when the list is longer."""
    if limit <= 0 or not items:
        return []
    if len(items) <= limit:
        return list(items)
    if limit == 1:
        return [items[0]]
    last = len(items) - 1
    chosen: list[str] = []
    seen: set[int] = set()
    for step in range(limit):
        index = int(round(step * last / (limit - 1)))
        if index in seen:
            continue
        seen.add(index)
        chosen.append(items[index])
    if len(chosen) < limit:
        for index, item in enumerate(items):
            if index in seen:
                continue
            seen.add(index)
            chosen.append(item)
            if len(chosen) >= limit:
                break
    return chosen


def _contact_sheet_graph(count: int) -> str:
    """Build a filter that tiles ``count`` stills. Counts above 4 use ``tile`` with an exact frame count."""
    if count == 2:
        return "[0][1]hstack=inputs=2"
    if count == 3:
        return "[0][1]hstack=inputs=2[top];[top][2]vstack=inputs=2"
    if count == 4:
        return "[0][1]hstack=inputs=2[top];[2][3]hstack=inputs=2[bot];[top][bot]vstack=inputs=2"
    columns = 3
    rows = 2
    scaled: list[str] = []
    labels: list[str] = []
    for index in range(count):
        scaled.append(
            f"[{index}:v]scale=640:360:force_original_aspect_ratio=decrease,"
            f"pad=640:360:(ow-iw)/2:(oh-ih)/2,setsar=1[p{index}]"
        )
        labels.append(f"[p{index}]")
    joined = ";".join(scaled)
    return (
        f"{joined};{''.join(labels)}concat=n={count}:v=1:a=0,"
        f"tile={columns}x{rows}:nb_frames={count}"
    )


def _postprocess(result: UiCaptureResult, out: Path, policy: UiVerifyPolicy, *, cwd: str, env: dict[str, str]) -> None:
    if not result.video_path:
        return
    ffmpeg = _tool_path("ffmpeg")
    ffprobe = _tool_path("ffprobe")
    if not ffmpeg or not ffprobe:
        result.postprocess_status = "skipped_unavailable"
        result.postprocess_reason = "ffmpeg_missing"
        return
    source = Path(result.video_path)
    code, output, timed_out = _run_group(
        [ffprobe, "-v", "error", "-print_format", "json", "-show_format", "-show_streams", str(source)],
        cwd=cwd,
        env=env,
        timeout=_FFPROBE_TIMEOUT_SECS,
    )
    duration_s = 0.0
    if code == 0 and not timed_out:
        try:
            payload = json.loads(output.decode("utf-8", "replace") or "{}")
            duration_s = float((payload.get("format") or {}).get("duration") or 0.0)
        except (json.JSONDecodeError, TypeError, ValueError):
            duration_s = 0.0
    if duration_s > 0:
        result.duration_ms = int(duration_s * 1000)
    review_mp4 = out / "review.mp4"
    limit = max(5, min(300, int(policy.max_duration_secs or 20)))
    transcode = [
        ffmpeg, "-y", "-i", str(source), "-t", str(limit),
        "-vf", "scale=-2:720:force_original_aspect_ratio=decrease",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "28",
        "-pix_fmt", "yuv420p", "-an", "-movflags", "+faststart",
        str(review_mp4),
    ]
    code, _output, timed_out = _run_group(transcode, cwd=cwd, env=env, timeout=_FFMPEG_TIMEOUT_SECS)
    if code != 0 or timed_out or not review_mp4.is_file() or review_mp4.is_symlink():
        result.postprocess_status = "capture_error"
        result.postprocess_reason = "transcode_failed"
    else:
        if result.video_path != str(review_mp4):
            result.video_alt_paths = [result.video_path, *result.video_alt_paths]
            result.video_path = str(review_mp4)
        if duration_s > float(limit) + 0.05 and isinstance(result.telemetry, dict):
            result.telemetry["video_trimmed"] = True
        result.postprocess_status = "captured"
        result.postprocess_reason = ""
    # Action screenshots are taken before later waits settle. Always sample the
    # video as well. When the combined set is capped, keep a spread of both
    # series, including the last action shot and the last sampled frame.
    frames = out / "keyframes"
    frames.mkdir(parents=True, exist_ok=True)
    os.chmod(frames, 0o700)
    span = duration_s if duration_s > 0 else float(limit)
    fps = max(_KEYFRAME_TARGET / span, 0.01)
    pattern = str(frames / "kf-%02d.png")
    _run_group(
        [ffmpeg, "-y", "-i", str(source), "-vf", f"fps={fps:.4f},scale=1280:-2", "-frames:v", str(_KEYFRAME_TARGET), pattern],
        cwd=cwd,
        env=env,
        timeout=_FFMPEG_TIMEOUT_SECS,
    )
    fresh = [str(path) for path in _iter_pngs(out) if not _file_is_unsafe(path)]
    if fresh:
        result.keyframe_paths = _cap_keyframes(fresh, _KEYFRAME_TARGET)
    pngs = [path for path in result.keyframe_paths if Path(path).is_file() and not Path(path).is_symlink()]
    if len(pngs) >= 2:
        selected = _evenly_spaced(pngs, _CONTACT_SHEET_CAP)
        sheet = out / "contact-sheet.png"
        inputs: list[str] = []
        for path in selected:
            inputs.extend(["-i", path])
        graph = _contact_sheet_graph(len(selected))
        code, _output, timed_out = _run_group(
            [ffmpeg, "-y", *inputs, "-filter_complex", graph, str(sheet)],
            cwd=cwd,
            env=env,
            timeout=_FFMPEG_TIMEOUT_SECS,
        )
        if code == 0 and not timed_out and sheet.is_file() and not sheet.is_symlink():
            result.contact_sheet_path = str(sheet)


def _wait_for_server(proc: subprocess.Popen[bytes], base_url: str, policy: UiVerifyPolicy) -> tuple[bool, str, bytes]:
    deadline = time.monotonic() + max(1, int(policy.ready_timeout_secs or 30))
    buf = b""
    announced = ""
    while True:
        if proc.poll() is not None:
            return False, f"dev_server_exited({proc.returncode})", buf + _read_some(proc.stdout)
        chunk = _read_some(proc.stdout)
        buf += chunk
        if chunk:
            match = _READY_RE.search(buf)
            if match:
                candidate = match.group(1).decode("utf-8", "replace").strip()
                if _forbidden_url(candidate) or (not policy.allow_remote and not _loopback_url(candidate)):
                    return False, "bad_scenario", buf
                announced = candidate
                return True, candidate, buf
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, "server_not_ready", buf
        probe_target = announced or base_url
        probe_timeout = min(0.5, remaining)
        ready = bool(probe_target) and _http_ready(
            probe_target, allow_remote=policy.allow_remote, timeout=probe_timeout,
        )
        if proc.poll() is not None:
            return False, f"dev_server_exited({proc.returncode})", buf + _read_some(proc.stdout)
        if ready:
            return True, probe_target, buf
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, "server_not_ready", buf
        time.sleep(min(0.25, remaining))


def _capture_internal_error(exc: Exception, out: Path, *, mode_used: str, runner_used: str) -> UiCaptureResult:
    return _with_output_dir(UiCaptureResult(
        status="capture_error",
        reason="internal_error",
        mode_used=mode_used,
        runner_used=runner_used,
        output_tail=redact_text(f"{type(exc).__name__}: {exc}"),
    ), out)


def _capture_mode_a(policy: UiVerifyPolicy, *, work_dir: str, output_dir: str | Path, env: dict[str, str] | None) -> UiCaptureResult:
    out = _prepare_output_dir(output_dir)
    try:
        child_env = _child_env(env, HFLOW_UI_VERIFY_DIR=str(out))
        result = _with_output_dir(UiCaptureResult(mode_used="mode_a", runner_used="custom"), out)
        timeout = max(5, min(1800, int(policy.record_timeout_secs or 180)))
        code, output, timed_out = _run_group(
            ["/bin/sh", "-c", policy.record_command],
            cwd=work_dir,
            env=child_env,
            timeout=timeout,
        )
        _apply_collection(result, out, exit_code=code, timed_out=timed_out, output=output)
        if result.video_path:
            _postprocess(result, out, policy, cwd=work_dir, env=child_env)
        return result
    except Exception as exc:
        return _capture_internal_error(exc, out, mode_used="mode_a", runner_used="custom")


def _capture_mode_b(
    policy: UiVerifyPolicy,
    *,
    work_dir: str,
    output_dir: str | Path,
    env: dict[str, str] | None,
    probe_url_fn: Callable[[str, float], bool] | None = None,
) -> UiCaptureResult:
    base_url = policy.base_url.strip()
    actions, problem = _normalize_actions(policy, base_url)
    if problem == "bad_scenario":
        return UiCaptureResult(status="capture_error", reason="bad_scenario", mode_used="mode_b")
    if problem == "no_base_url" or actions is None:
        return UiCaptureResult(status="skipped_unavailable", reason="no_base_url", mode_used="mode_b")
    if not policy.dev_server_command.strip():
        try:
            if probe_url_fn is None:
                ready = _http_ready(base_url, allow_remote=policy.allow_remote, timeout=2.5)
            else:
                ready = probe_url_fn(base_url, 2.5)
        except OSError:
            ready = False
        if not ready:
            return UiCaptureResult(
                status="skipped_unavailable", reason="target_unreachable: HTTP probe failed", mode_used="mode_b",
            )

    runner, resolved_from, probe_tail = _probe_runners(work_dir, policy)
    if not runner:
        return UiCaptureResult(
            status="skipped_unavailable",
            reason="browser_unavailable",
            mode_used="mode_b",
            output_tail=probe_tail,
        )

    out = _prepare_output_dir(output_dir)
    child_env = _child_env(env, HFLOW_UI_VERIFY_DIR=str(out))
    server: subprocess.Popen[bytes] | None = None
    server_buf = b""
    try:
        if policy.dev_server_command.strip():
            port = _free_port()
            if not base_url:
                base_url = f"http://127.0.0.1:{port}"
            child_env["PORT"] = str(port)
            server = _spawn(
                ["/bin/sh", "-c", policy.dev_server_command],
                cwd=work_dir,
                env=dict(child_env),
            )
            ready, detail, server_buf = _wait_for_server(server, base_url, policy)
            if not ready:
                return _with_output_dir(UiCaptureResult(
                    status="capture_error",
                    reason=detail or "server_not_ready",
                    mode_used="mode_b",
                    runner_used=runner,
                    output_tail=redact_text(server_buf.decode("utf-8", "replace")),
                ), out)
            if detail.startswith("http://") or detail.startswith("https://"):
                base_url = detail

        if not actions:
            actions = [
                {"op": "goto", "url": "/"},
                {"op": "screenshot", "name": "01-initial"},
                {"op": "wait", "until": "networkidle"},
                {"op": "screenshot", "name": "02-settled"},
            ]
        payload = {
            "outputDir": str(out),
            "baseUrl": base_url,
            "allowRemote": bool(policy.allow_remote),
            "autoActionScreenshots": bool(policy.auto_action_screenshots),
            "actions": actions,
        }
        scenario_path = out / "scenario.json"
        _write_private(scenario_path, json.dumps(payload, ensure_ascii=False))
        if runner == "node":
            script = out / "scenario.cjs"
            _write_private(script, _NODE_HARNESS)
            node = shutil.which("node") or "node"
            modules = ""
            for _label, candidate in _node_candidates(work_dir):
                if _label == resolved_from or not modules:
                    modules = candidate
                    if _label == resolved_from:
                        break
            argv = [node, str(script), str(scenario_path)]
            if modules:
                child_env["NODE_PATH"] = modules
        else:
            script = out / "scenario.py"
            _write_private(script, _PY_HARNESS)
            python = sys.executable or "python3"
            argv = [python, str(script), str(scenario_path)]
        timeout = max(5, min(600, int(policy.scenario_timeout_secs or 90)))
        try:
            code, output, timed_out = _run_group(argv, cwd=work_dir, env=child_env, timeout=timeout)
        finally:
            for temp_file in (scenario_path, script):
                try:
                    temp_file.unlink(missing_ok=True)
                except OSError:
                    pass
        result = _with_output_dir(UiCaptureResult(mode_used="mode_b", runner_used=runner), out)
        combined = server_buf + b"\n" + output
        _apply_collection(result, out, exit_code=code, timed_out=timed_out, output=combined)
        result.output_dir = str(out)
        result.telemetry["resolved_from"] = resolved_from
        result.telemetry["remote"] = bool(policy.allow_remote)
        if result.video_path:
            _postprocess(result, out, policy, cwd=work_dir, env=child_env)
        return result
    except Exception as exc:
        return _capture_internal_error(exc, out, mode_used="mode_b", runner_used=runner)
    finally:
        _shutdown_group(server, force=False)



def _resolve_ui_capture_host(policy: UiVerifyPolicy) -> str:
    requested = str(policy.capture_host or "").strip()
    if requested:
        if requested.lower() == "local":
            return "local"
        if requested.lower() != "auto":
            return requested
    pool_cfg = compute_pool_config()
    ui_host = str(pool_cfg.get("ui_host", "") or "").strip()
    if pool_cfg.get("enabled") and ui_host and ui_host.lower() != "local":
        return ui_host
    return "local"


def _worktree_is_dirty(work_dir: str) -> bool:
    try:
        result = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=normal"],
            cwd=work_dir,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            check=False,
        )
    except OSError:
        return True
    return result.returncode != 0 or bool(result.stdout.strip())


def _capture_remote(
    policy: UiVerifyPolicy,
    *,
    work_dir: str,
    output_dir: str | Path,
    subject_sha: str,
    preferred_host: str,
    env: dict[str, str] | None,
    compute_pool: Any = None,
) -> UiCaptureResult | None:
    if policy.video_path.strip():
        return None
    from .compute_pool import ComputePool, remote_checkout_ignores_dirty_edits

    try:
        if remote_checkout_ignores_dirty_edits(work_dir, subject_sha) or (
            not subject_sha and _worktree_is_dirty(work_dir)
        ):
            return None
    except Exception:
        return None
    if compute_pool is None:
        compute_pool = ComputePool()
    out = _prepare_output_dir(output_dir)
    response = compute_pool.run_remote_ui_capture(
        policy,
        work_dir=work_dir,
        output_dir=out,
        subject_sha=subject_sha,
        preferred_host=preferred_host,
        env=env,
    )
    if not isinstance(response, dict):
        return None
    if response.get("ok"):
        video = str(response.get("video_path") or "")
        frames = [str(path) for path in response.get("keyframe_paths", []) if path]
        valid_video = bool(
            video and Path(video).is_file() and not Path(video).is_symlink()
            and _is_under(Path(video).resolve(), out.resolve())
        )
        valid_frames = [
            path for path in frames
            if Path(path).is_file() and not Path(path).is_symlink()
            and _is_under(Path(path).resolve(), out.resolve())
        ]
        if not valid_video and not valid_frames:
            return None
        telemetry = response.get("telemetry")
        result = _with_output_dir(UiCaptureResult(
            status="captured",
            mode_used="remote",
            runner_used="remote",
            video_path=video if valid_video else "",
            keyframe_paths=valid_frames,
            telemetry=dict(telemetry) if isinstance(telemetry, dict) else {},
            output_tail=redact_text(str(response.get("output_tail") or "")),
        ), out)
        result.telemetry["capture_host"] = str(response.get("host") or preferred_host)
        result.telemetry["remote"] = True
        if valid_video:
            _postprocess(result, out, policy, cwd=work_dir, env=_child_env(env, HFLOW_UI_VERIFY_DIR=str(out)))
        return result
    pool_cfg = compute_pool_config()
    reason = str(response.get("reason") or "")
    failure_domain = str(response.get("failure_domain") or "")
    if pool_cfg.get("fallback_local", True) and (
        failure_domain == "remote_env_error"
        or reason in {
            "remote_env_error",
            "workspace_sync_failed",
            "record_command_missing",
            "no_capable_node",
            "no_eligible_compute_node",
        }
        or reason.startswith("remote_env_error:")
    ):
        return None
    return _with_output_dir(UiCaptureResult(
        status="capture_error",
        reason=reason or "remote_capture_failed",
        mode_used="remote",
        runner_used="remote",
        output_tail=redact_text(str(response.get("output_tail") or "")),
    ), out)


def merge_ui_verify_policy(
    policy: UiVerifyPolicy,
    machine_config: dict[str, Any] | None = None,
) -> UiVerifyPolicy:
    """Apply a machine-level capture host only when the policy did not specify one."""
    if policy.capture_host.strip() or "capture_host" in policy.explicit_fields():
        return policy
    config = machine_config if isinstance(machine_config, dict) else {}
    pool = config.get("compute_pool") if isinstance(config.get("compute_pool"), dict) else config
    host = str(pool.get("ui_host", pool.get("uiHost", "")) or "").strip()
    if pool.get("enabled") and host and host.lower() != "local":
        merged = replace(policy, capture_host=host)
        return merged.carry_explicit_fields(policy.explicit_fields())
    return policy


def _capture_existing_video(
    policy: UiVerifyPolicy,
    *,
    work_dir: str,
    output_dir: str | Path,
    env: dict[str, str] | None,
) -> UiCaptureResult:
    raw_video = Path(policy.video_path.strip()).expanduser()
    src = raw_video if raw_video.is_absolute() else (Path(work_dir).expanduser() / raw_video)
    if src.is_symlink():
        return UiCaptureResult(status="capture_error", reason="unsafe_output", mode_used="existing_video", runner_used="existing")
    if not src.exists():
        return UiCaptureResult(status="capture_error", reason="missing_video", mode_used="existing_video", runner_used="existing")
    suffix = src.suffix.lower()
    if suffix not in (".mp4", ".webm"):
        return UiCaptureResult(status="capture_error", reason="unsupported_video", mode_used="existing_video", runner_used="existing")
    if _file_is_unsafe(src):
        return UiCaptureResult(status="capture_error", reason="unsafe_output", mode_used="existing_video", runner_used="existing")

    out = _prepare_output_dir(output_dir)
    try:
        dest = out / f"recording{suffix}"
        shutil.copyfile(src, dest)
        result = _with_output_dir(UiCaptureResult(
            status="captured",
            mode_used="existing_video",
            runner_used="existing",
            video_path=str(dest),
        ), out)
        if policy.telemetry_path.strip():
            raw_tel = Path(policy.telemetry_path.strip()).expanduser()
            tel_src = raw_tel if raw_tel.is_absolute() else (Path(work_dir).expanduser() / raw_tel)
            if tel_src.is_symlink() or not tel_src.is_file():
                return _with_output_dir(UiCaptureResult(
                    status="capture_error", reason="unsafe_output",
                    mode_used="existing_video", runner_used="existing",
                ), out)
            telemetry = _load_telemetry(tel_src)
            tel_dest = out / "telemetry.json"
            _write_private(tel_dest, json.dumps(telemetry, ensure_ascii=False))
            result.telemetry_path = str(tel_dest)
            result.telemetry = telemetry
        child_env = dict(os.environ if env is None else env)
        _postprocess(result, out, policy, cwd=work_dir, env=child_env)
        return result
    except Exception as exc:
        return _capture_internal_error(exc, out, mode_used="existing_video", runner_used="existing")


def _skydive_prompt(policy: UiVerifyPolicy, work_dir: str) -> tuple[str, str]:
    """Return (prompt, error_reason); the prompt file overrides inline text."""
    raw = (policy.skydive_prompt_file or "").strip()
    if not raw:
        return (policy.skydive_prompt or "").strip(), ""
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = Path(work_dir).expanduser() / path
    try:
        if desktop_e2e.has_symlink_component(path) or not path.is_file() or path.stat().st_size > 256 * 1024:
            return "", "missing_skydive_prompt_file"
        return path.read_text(encoding="utf-8", errors="replace").strip(), ""
    except OSError:
        return "", "missing_skydive_prompt_file"


def _capture_skydive(
    policy: UiVerifyPolicy,
    *,
    work_dir: str,
    output_dir: str | Path,
    env: dict[str, str] | None = None,
) -> UiCaptureResult:
    out = _prepare_output_dir(output_dir)
    try:
        result = _with_output_dir(UiCaptureResult(mode_used="skydive", runner_used="skydive"), out)
        prompt, problem = _skydive_prompt(policy, work_dir)
        if problem:
            result.status, result.reason = "capture_error", problem
            return result
        raw = skydive_driver.run_skydive_capture(
            output_dir=out,
            prompt=prompt,
            context=(policy.context or "").strip(),
            criteria=_configured_criteria(policy),
            timeout_secs=int(policy.skydive_timeout_secs or 360),
            server_log_paths=list(policy.server_log_paths or []),
            server_log_command=policy.server_log_command or "",
            work_dir=work_dir,
        )
        raw_status = str(raw.get("status") or "capture_error")
        report = raw.get("report") if isinstance(raw.get("report"), dict) else {}
        logs = raw.get("server_logs") if isinstance(raw.get("server_logs"), list) else []
        result.duration_ms = int(raw.get("duration_ms") or 0)
        result.telemetry = {
            "driver": "skydive",
            "skydive_status": raw_status,
            "skydive_report": report,
            "server_logs": logs,
        }
        for key in ("report_path", "prompt_path"):
            value = str(raw.get(key) or "")
            if value:
                result.telemetry[f"skydive_{key}"] = value
        raw_frames = raw.get("keyframe_paths", [])
        frames = [
            str(path) for path in _iter_pngs(out) if not _file_is_unsafe(path)
        ] or [str(p) for p in raw_frames if Path(p).is_file() and not Path(p).is_symlink()]
        result.keyframe_paths = _cap_keyframes(frames, _KEYFRAME_TARGET)
        displays = raw.get("keyframe_displays")
        if isinstance(displays, list) and len(displays) == len(raw_frames):
            # Match by path so rediscovery and sampling preserve each frame's display.
            displays_by_frame = dict(zip(map(str, raw_frames), displays))
            result.telemetry["skydive_keyframe_displays"] = [
                displays_by_frame.get(path) for path in result.keyframe_paths
            ]
        telemetry_path = out / "telemetry.json"
        _write_private(telemetry_path, json.dumps(result.telemetry, ensure_ascii=False))
        result.telemetry_path = str(telemetry_path)
        result.output_tail = redact_text(str(raw.get("reason") or ""))
        if raw_status == "skipped_unavailable":
            result.status, result.reason = "skipped_unavailable", redact_text(str(raw.get("reason") or "skydive_unavailable"), limit=200)
        elif raw_status == "timeout":
            result.status, result.reason = "capture_error", "timeout"
            result.partial = bool(result.keyframe_paths)
        elif raw_status == "capture_error":
            result.status, result.reason = "capture_error", redact_text(str(raw.get("reason") or "skydive_failed"), limit=200)
            result.partial = bool(result.keyframe_paths)
        elif not result.keyframe_paths:
            result.status, result.reason = "capture_error", "no_media"
        else:
            result.status = "captured"
        return result
    except Exception as exc:
        return _capture_internal_error(exc, out, mode_used="skydive", runner_used="skydive")


def _koto_prompt(policy: UiVerifyPolicy, work_dir: str) -> tuple[str, str]:
    """Return (prompt, error_reason); the prompt file overrides inline text."""
    raw = (policy.koto_prompt_file or "").strip()
    if not raw:
        return (policy.koto_prompt or "").strip(), ""
    path = Path(raw).expanduser()
    base = None
    if not path.is_absolute():
        base = Path(work_dir).expanduser()
        path = base / path
    try:
        if desktop_e2e.has_symlink_component(path, base=base) or not path.is_file() or path.stat().st_size > 256 * 1024:
            return "", "missing_koto_prompt_file"
        return path.read_text(encoding="utf-8", errors="replace").strip(), ""
    except OSError:
        return "", "missing_koto_prompt_file"


def _koto_optional_telemetry(raw: dict[str, Any]) -> dict[str, Any]:
    extras: dict[str, Any] = {}
    mapping = (
        ("report_path", "koto_report_path"),
        ("prompt_path", "koto_prompt_path"),
        ("koto_url", "koto_url"),
        ("confirm_policy", "koto_confirm_policy"),
        ("confirm_blocked", "koto_confirm_blocked"),
        ("koto_logs", "koto_logs"),
        ("koto_telemetry", "koto_telemetry"),
        ("koto_snapshot", "koto_snapshot"),
    )
    for src, dest in mapping:
        value = raw.get(src)
        if value in (None, "", [], {}, False):
            continue
        extras[dest] = value
    return extras


def _capture_koto(
    policy: UiVerifyPolicy,
    *,
    work_dir: str,
    output_dir: str | Path,
    env: dict[str, str] | None = None,
) -> UiCaptureResult:
    if output_dir and desktop_e2e.has_symlink_component(Path(output_dir)):
        return UiCaptureResult(
            status="capture_error",
            reason="unsafe_output: symlink path rejected",
            mode_used="koto",
            runner_used="koto",
            output_dir=str(output_dir),
        )
    out = _prepare_output_dir(output_dir)
    try:
        result = _with_output_dir(UiCaptureResult(mode_used="koto", runner_used="koto"), out)
        prompt, problem = _koto_prompt(policy, work_dir)
        if problem:
            result.status, result.reason = "capture_error", problem
            return result
        raw = koto_driver.run_koto_capture(
            output_dir=out,
            prompt=prompt,
            context=(policy.context or "").strip(),
            criteria=_configured_criteria(policy),
            koto_url=(policy.koto_url or "").strip(),
            target_app=(policy.koto_target_app or "").strip(),
            max_turns=policy.koto_max_turns,
            timeout_secs=int(policy.koto_timeout_secs or 360),
            confirm_policy=policy.koto_confirm_policy or "fail_closed",
            server_log_paths=list(policy.server_log_paths or []),
            server_log_command=policy.server_log_command or "",
            work_dir=work_dir,
        )
        raw_status = str(raw.get("status") or "capture_error")
        raw_reason = str(raw.get("reason") or "")
        result.duration_ms = int(raw.get("duration_ms") or 0)
        if (
            (raw_status == "capture_error" and ("unsafe_output" in raw_reason.lower() or "symlink" in raw_reason.lower()))
            or desktop_e2e.has_symlink_component(out)
        ):
            result.output_tail = redact_text(raw_reason)
            result.status = "capture_error"
            result.reason = redact_text(raw_reason or "unsafe_output: symlink path rejected", limit=200)
            return result
        report = raw.get("report") if isinstance(raw.get("report"), dict) else {}
        logs = raw.get("server_logs") if isinstance(raw.get("server_logs"), list) else []
        result.telemetry = {
            "driver": "koto",
            "koto_status": raw_status,
            "agent_status": raw_status,
            "agent_report": report,
            "server_logs": logs,
        }
        result.telemetry.update(_koto_optional_telemetry(raw if isinstance(raw, dict) else {}))
        raw_frames = raw.get("keyframe_paths", [])
        frames = [
            str(path)
            for path in _iter_pngs(out)
            if not _file_is_unsafe(path) and not desktop_e2e.has_symlink_component(path, base=out)
        ] or [
            str(p)
            for p in raw_frames
            if Path(p).is_file()
            and not _file_is_unsafe(Path(p))
            and not desktop_e2e.has_symlink_component(Path(p), base=out)
        ]
        result.keyframe_paths = _cap_keyframes(frames, _KEYFRAME_TARGET)
        displays = raw.get("keyframe_displays")
        if isinstance(displays, list) and len(displays) == len(raw_frames):
            displays_by_frame = dict(zip(map(str, raw_frames), displays))
            result.telemetry["koto_keyframe_displays"] = [
                displays_by_frame.get(path) for path in result.keyframe_paths
            ]
        telemetry_path = out / "telemetry.json"
        if desktop_e2e.has_symlink_component(telemetry_path, base=out):
            result.status = "capture_error"
            result.reason = "unsafe_output: symlink path rejected"
            return result
        try:
            _write_private(telemetry_path, json.dumps(_redact_obj(result.telemetry), ensure_ascii=False))
            result.telemetry_path = str(telemetry_path)
        except OSError as exc:
            # Preserve in-memory telemetry (especially koto_confirm_blocked) even if writing fails.
            result.output_tail = redact_text(f"{raw_reason} telemetry_write_failed: {exc}".strip())
            result.status = "capture_error"
            result.reason = "telemetry_write_failed"
            result.partial = bool(result.keyframe_paths)
            return result
        result.output_tail = redact_text(raw_reason)
        if raw_status == "skipped_unavailable":
            result.status, result.reason = "skipped_unavailable", redact_text(raw_reason or "koto_unavailable", limit=200)
        elif raw_status == "timeout":
            result.status, result.reason = "capture_error", "timeout"
            result.partial = bool(result.keyframe_paths)
        elif raw_status == "capture_error":
            result.status, result.reason = "capture_error", redact_text(raw_reason or "koto_failed", limit=200)
            result.partial = bool(result.keyframe_paths)
        elif not result.keyframe_paths:
            result.status, result.reason = "capture_error", "no_media"
        else:
            result.status = "captured"
        return result
    except Exception as exc:
        err_result = _capture_internal_error(exc, out, mode_used="koto", runner_used="koto")
        if "result" in locals() and isinstance(result.telemetry, dict) and result.telemetry:
            err_result.telemetry = dict(result.telemetry)
        return err_result


def capture_ui(
    policy: UiVerifyPolicy,
    decision: UiTaskDecision | None = None,
    *,
    work_dir: str = ".",
    output_dir: str | Path = "",
    subject_sha: str = "",
    env: dict[str, str] | None = None,
    compute_pool: Any = None,
    probe_url_fn: Callable[[str, float], bool] | None = None,
) -> UiCaptureResult:
    """Capture UI media; a local URL probe takes (url, timeout_seconds) and returns readiness."""
    try:
        if decision is not None and not decision.should_run:
            return UiCaptureResult(status="not_run", reason=decision.reason or "non_ui", mode_used="none")
        if decision is None and (policy.mode == "off" or policy.enabled is False) and _env_mode() != "always":
            reason = "explicit_off" if policy.enabled is False and policy.mode != "off" else "disabled"
            return UiCaptureResult(status="not_run", reason=reason, mode_used="none")
        if output_dir and desktop_e2e.has_symlink_component(Path(output_dir)):
            return UiCaptureResult(
                status="capture_error",
                reason="unsafe_output: symlink path rejected",
                mode_used=policy.driver or "none",
                runner_used=policy.driver or "none",
                output_dir=str(output_dir),
            )
        if policy.video_path.strip():
            result = _capture_existing_video(policy, work_dir=work_dir, output_dir=output_dir, env=env)
        elif policy.driver == "skydive":
            # Skydive drives the local macOS desktop; never route it to a remote host.
            result = _capture_skydive(policy, work_dir=work_dir, output_dir=output_dir, env=env)
        elif policy.driver == "koto":
            # Koto drives the local desktop via loopback; never route it to a remote host.
            result = _capture_koto(policy, work_dir=work_dir, output_dir=output_dir, env=env)
        else:
            if not policy.record_command.strip():
                _actions, problem = _normalize_actions(policy, policy.base_url.strip())
                if problem:
                    status = "skipped_unavailable" if problem == "no_base_url" else "capture_error"
                    result = UiCaptureResult(status=status, reason=problem, mode_used="mode_b")
                    if subject_sha and isinstance(result.telemetry, dict):
                        result.telemetry.setdefault("subject_sha", subject_sha)
                    return result
            host = _resolve_ui_capture_host(policy)
            remote = None
            if host.lower() != "local":
                remote = _capture_remote(
                    policy,
                    work_dir=work_dir,
                    output_dir=output_dir,
                    subject_sha=subject_sha,
                    preferred_host=host,
                    env=env,
                    compute_pool=compute_pool,
                )
            if remote is not None:
                result = remote
            elif policy.record_command.strip():
                result = _capture_mode_a(policy, work_dir=work_dir, output_dir=output_dir, env=env)
            else:
                result = _capture_mode_b(
                    policy, work_dir=work_dir, output_dir=output_dir, env=env, probe_url_fn=probe_url_fn,
                )
        if subject_sha and isinstance(result.telemetry, dict):
            result.telemetry.setdefault("subject_sha", subject_sha)
        return result
    except Exception as exc:
        return UiCaptureResult(
            status="capture_error",
            reason="internal_error",
            output_tail=redact_text(f"{type(exc).__name__}: {exc}"),
        )


def _count_http_5xx(telemetry: dict[str, Any]) -> int:
    rows = telemetry.get("http_errors") or telemetry.get("failed_requests") or []
    count = 0
    if not isinstance(rows, list):
        return 0
    for row in rows:
        status = row.get("status") if isinstance(row, dict) else None
        try:
            if int(status) >= 500:
                count += 1
        except (TypeError, ValueError):
            continue
    return count


def _server_log_error_count(telemetry: dict[str, Any]) -> int:
    logs = telemetry.get("server_logs")
    errors = 0
    for row in logs if isinstance(logs, list) else []:
        try:
            errors += int(row.get("error_count") or 0) if isinstance(row, dict) else 0
        except (TypeError, ValueError):
            pass
    return errors


def _skydive_summary(telemetry: dict[str, Any]) -> dict[str, Any]:
    driver = telemetry.get("driver")
    if driver == "skydive":
        return {
            "driver": "skydive",
            "skydive_status": str(telemetry.get("skydive_status") or ""),
            "server_log_errors": _server_log_error_count(telemetry),
        }
    if driver == "koto":
        summary: dict[str, Any] = {
            "driver": "koto",
            "koto_status": str(telemetry.get("koto_status") or ""),
            "agent_status": str(telemetry.get("agent_status") or ""),
            "server_log_errors": _server_log_error_count(telemetry),
        }
        if telemetry.get("koto_confirm_blocked") is True:
            summary["koto_confirm_blocked"] = True
        return summary
    return {}


def _koto_report_failed(telemetry: dict[str, Any]) -> bool:
    statuses = [
        str(telemetry.get("koto_status") or "").lower(),
        str(telemetry.get("agent_status") or "").lower(),
    ]
    report = telemetry.get("agent_report")
    if isinstance(report, dict):
        statuses.append(str(report.get("overall") or "").lower())
        statuses.append(str(report.get("status") or "").lower())
    return any(status in ("fail", "blocked") for status in statuses)


def _telemetry_summary(capture: UiCaptureResult, *, video_dropped: str = "") -> dict[str, Any]:
    telemetry = capture.telemetry if isinstance(capture.telemetry, dict) else {}
    console_errors = telemetry.get("console_errors") or []
    pageerrors = telemetry.get("pageerrors") or []
    http_errors = telemetry.get("http_errors") or []
    return {
        "type": UI_TELEMETRY_SUMMARY_TYPE,
        "severity": "info",
        "duration_ms": capture.duration_ms,
        "console_errors": len(console_errors) if isinstance(console_errors, list) else 0,
        "page_errors": len(pageerrors) if isinstance(pageerrors, list) else 0,
        "failed_requests": len(http_errors) if isinstance(http_errors, list) else 0,
        "http_5xx": _count_http_5xx(telemetry),
        "frames": len(capture.keyframe_paths),
        "video_dropped": video_dropped,
        "partial": capture.partial,
        "remote": bool(telemetry.get("remote")),
        **_skydive_summary(telemetry),
    }


def _regular_file(path: str) -> Path | None:
    if not path:
        return None
    candidate = Path(path)
    try:
        if candidate.is_symlink() or not candidate.is_file():
            return None
    except OSError:
        return None
    return candidate


def _promote_telemetry(capture: UiCaptureResult, policy: UiVerifyPolicy) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not policy.fail_fast_on_telemetry:
        return [], []
    telemetry = capture.telemetry if isinstance(capture.telemetry, dict) else {}
    blocking: list[dict[str, Any]] = []
    pageerrors = telemetry.get("pageerrors") or []
    if isinstance(pageerrors, list) and pageerrors:
        blocking.append({
            "severity": "P0",
            "category": "telemetry_pageerror",
            "summary": "page error during capture",
            "source": "telemetry",
        })
    if _count_http_5xx(telemetry):
        blocking.append({
            "severity": "P0",
            "category": "telemetry_http_5xx",
            "summary": "HTTP 5xx during capture",
            "source": "telemetry",
        })
    console_errors = telemetry.get("console_errors") or []
    if isinstance(console_errors, list) and console_errors:
        blocking.append({
            "severity": "P0",
            "category": "telemetry_console_error",
            "summary": "console error during capture",
            "source": "telemetry",
        })
    advisory: list[dict[str, Any]] = []
    if telemetry.get("driver") == "skydive":
        if str(telemetry.get("skydive_status") or "").lower() in ("fail", "blocked"):
            blocking.append({
                "severity": "P0",
                "category": "skydive_report_failed",
                "summary": "Skydive reported FAIL/BLOCKED",
                "source": "skydive_report",
            })
        if _skydive_summary(telemetry).get("server_log_errors"):
            advisory.append({
                "severity": "P1",
                "category": "server_log_error",
                "summary": "server log errors during Skydive capture",
                "source": "server_logs",
            })
    elif telemetry.get("driver") == "koto":
        if telemetry.get("koto_confirm_blocked") is True:
            blocking.append({
                "severity": "P0",
                "category": "koto_confirm_blocked",
                "summary": "Koto fail-closed policy blocked a confirmation prompt",
                "source": "agent_report",
            })
        elif _koto_report_failed(telemetry):
            blocking.append({
                "severity": "P0",
                "category": "koto_report_failed",
                "summary": "Koto reported FAIL/BLOCKED",
                "source": "agent_report",
            })
        if _skydive_summary(telemetry).get("server_log_errors"):
            advisory.append({
                "severity": "P1",
                "category": "server_log_error",
                "summary": "server log errors during Koto capture",
                "source": "server_logs",
            })
    return blocking, advisory


def _configured_criteria(policy: UiVerifyPolicy) -> list[str]:
    labels: list[str] = []
    seen: set[str] = set()
    for item in policy.acceptance_criteria or []:
        if not isinstance(item, str):
            continue
        text = item.strip()
        key = text.casefold()
        if text and key not in seen:
            seen.add(key)
            labels.append(text)
    return labels


def _skip_review_result(capture: UiCaptureResult, policy: UiVerifyPolicy) -> ui_review.VlmReviewResult:
    """Telemetry-only review. Required criteria stay unmet until a reviewer checks them."""
    blocking, advisory = _promote_telemetry(capture, policy)
    criteria = _configured_criteria(policy)
    if criteria:
        rows: list[dict[str, Any]] = []
        for label in criteria:
            safe_label = ui_review._redact_text(redact_text(label, limit=400), max_chars=400)
            rows.append({
                "criterion": safe_label,
                "status": "unverified",
                "evidence": "",
                "timestamp_sec": 0,
            })
            blocking.append({
                "severity": "P0",
                "timestamp_sec": 0,
                "category": "requirement_not_met",
                "summary": ui_review._redact_text(
                    redact_text(f"Acceptance criterion was not checked: {safe_label}", limit=240),
                    max_chars=240,
                ),
                "evidence": ui_review._redact_text(
                    redact_text(
                        f"Review was skipped, so configured acceptance criterion was not evaluated: {safe_label}.",
                        limit=400,
                    ),
                    max_chars=400,
                ),
                "suggested_fix": "Run visual review so each configured acceptance criterion is checked.",
                "confidence": 1.0,
            })
        return ui_review.VlmReviewResult(
            decision="fail",
            summary="acceptance criteria were not reviewed",
            blocking_p0=blocking,
            advisory_p1=advisory,
            criteria_results=rows,
        )
    if blocking:
        return ui_review.VlmReviewResult(
            decision="fail",
            summary="telemetry fail-fast",
            blocking_p0=blocking,
            advisory_p1=advisory,
        )
    return ui_review.VlmReviewResult(decision="pass", summary="capture completed")


def publish_ui_verify_bundle(
    memory: Any,
    *,
    run_id: str,
    task_id: str,
    attempt_id: str,
    base_sha: str,
    subject_sha: str,
    capture: UiCaptureResult,
    review: ui_review.VlmReviewResult,
    scratch_dir: Path | None = None,
    reviewer_label: str = "",
    review_mode: str = "",
    keep_raw_alt_video: bool = False,
) -> dict[str, Any]:
    """Publish one artifact manifest and one ``ui_visual`` verdict."""
    scratch = Path(scratch_dir) if scratch_dir else None
    created_scratch = False
    if scratch is not None and desktop_e2e.has_symlink_component(scratch):
        scratch = None
    if scratch is None:
        anchor = _regular_file(capture.telemetry_path) or _regular_file(capture.video_path)
        if anchor is not None and not desktop_e2e.has_symlink_component(anchor.parent):
            scratch = anchor.parent
        else:
            scratch = Path(tempfile.mkdtemp(prefix="hflow-ui-pub-"))
            created_scratch = True
    try:
        return _publish_ui_verify_into(
            memory,
            run_id=run_id,
            task_id=task_id,
            attempt_id=attempt_id,
            base_sha=base_sha,
            subject_sha=subject_sha,
            capture=capture,
            review=review,
            scratch=scratch,
            reviewer_label=reviewer_label,
            review_mode=review_mode,
            keep_raw_alt_video=keep_raw_alt_video,
        )
    finally:
        if created_scratch:
            shutil.rmtree(scratch, ignore_errors=True)


def _publish_ui_verify_into(
    memory: Any,
    *,
    run_id: str,
    task_id: str,
    attempt_id: str,
    base_sha: str,
    subject_sha: str,
    capture: UiCaptureResult,
    review: ui_review.VlmReviewResult,
    scratch: Path,
    reviewer_label: str = "",
    review_mode: str = "",
    keep_raw_alt_video: bool = False,
) -> dict[str, Any]:
    scratch.mkdir(parents=True, exist_ok=True)
    mode = (review_mode or "").strip().lower()
    video_dropped = ""
    files: list[tuple[str, Path]] = []
    video = _regular_file(capture.video_path)
    primary_published = False
    primary_oversized = False
    if video is not None and mode != "keyframes":
        size = video.stat().st_size
        if size > _MAX_PUBLISH_BYTES:
            primary_oversized = True
        else:
            files.append(("ui_video", video))
            primary_published = True
    # A full transcoded review.mp4 already stands in for the raw .webm. Still
    # publish usable alt videos when explicitly requested, when no primary video
    # was published (missing or oversized), or when review.mp4 was trimmed.
    video_trimmed = bool((capture.telemetry or {}).get("video_trimmed"))
    publish_alts = mode != "keyframes" and (keep_raw_alt_video or not primary_published or video_trimmed)
    alt_published = False
    alt_oversized = False
    if publish_alts:
        for alt in capture.video_alt_paths:
            alt_path = _regular_file(alt)
            if alt_path is None:
                continue
            if alt_path.stat().st_size > _MAX_PUBLISH_BYTES:
                alt_oversized = True
                continue
            files.append(("ui_video", alt_path))
            alt_published = True
    if not primary_published and not alt_published and (primary_oversized or alt_oversized):
        video_dropped = "size"
    elif video_trimmed and not alt_published and alt_oversized:
        video_dropped = "size"
    else:
        video_dropped = ""
    for frame in capture.keyframe_paths:
        frame_path = _regular_file(frame)
        if frame_path is not None and frame_path.stat().st_size <= _MAX_PUBLISH_BYTES:
            files.append(("ui_keyframe", frame_path))
    sheet = _regular_file(capture.contact_sheet_path)
    if sheet is not None and sheet.stat().st_size <= _MAX_PUBLISH_BYTES:
        files.append(("ui_keyframe", sheet))
    telemetry_path = scratch / "telemetry.json"
    _write_private(telemetry_path, json.dumps(_redact_obj(capture.telemetry or {}), ensure_ascii=False))
    files.append(("ui_telemetry", telemetry_path))

    decision = review.decision if review.decision in ("pass", "fail", "inconclusive") else "inconclusive"
    if video_dropped and mode != "keyframes" and decision == "pass":
        decision = "inconclusive"
    p0 = [dict(item) for item in review.blocking_p0]
    p1 = [dict(item) for item in review.advisory_p1]
    for index, item in enumerate(p0, start=1):
        item.setdefault("severity", "P0")
        item.setdefault("id", f"p0-{index}")
    for index, item in enumerate(p1, start=1):
        item.setdefault("severity", "P1")
        item.setdefault("id", f"p1-{index}")
    summary_finding = _telemetry_summary(capture, video_dropped=video_dropped)
    criteria_finding = None
    if review.criteria_results:
        criteria_finding = {
            "type": "ui_criteria",
            "severity": "info",
            "criteria_results": [dict(item) for item in review.criteria_results],
        }
    review_path = scratch / "review.json"
    review_body = review.to_dict()
    review_body["verdict"]["decision"] = decision
    _write_private(review_path, json.dumps(review_body, ensure_ascii=False))
    result_path = scratch / "result.json"
    result_body = {
        "schema_version": 1,
        "status": capture.status,
        "reason": capture.reason,
        "mode_used": capture.mode_used,
        "runner_used": capture.runner_used,
        "decision": decision,
        "subject_sha": subject_sha,
        "duration_ms": capture.duration_ms,
        "partial": capture.partial,
        "postprocess_status": capture.postprocess_status,
        "postprocess_reason": capture.postprocess_reason,
        "video_dropped": video_dropped,
        "remote": bool((capture.telemetry or {}).get("remote")),
        "p0_count": len(p0),
        "p1_count": len(p1),
    }
    _write_private(result_path, json.dumps(result_body, ensure_ascii=False))
    files.append(("ui_review", review_path))
    files.append(("ui_result", result_path))

    try:
        manifest = memory.publish_artifact(
            run_id, task_id, attempt_id,
            base_sha=base_sha, subject_sha=subject_sha, files=files,
        )
    except Exception:
        if not any(kind == "ui_video" for kind, _path in files):
            raise
        video_dropped = video_dropped or "size"
        files = [item for item in files if item[0] != "ui_video"]
        summary_finding["video_dropped"] = video_dropped
        if decision == "pass" and mode != "keyframes":
            decision = "inconclusive"
        result_body["decision"] = decision
        result_body["video_dropped"] = video_dropped
        _write_private(result_path, json.dumps(result_body, ensure_ascii=False))
        manifest = memory.publish_artifact(
            run_id, task_id, attempt_id,
            base_sha=base_sha, subject_sha=subject_sha, files=files,
        )
    manifest_id = getattr(manifest, "manifest_id", "") or ""
    hard_errors = summary_finding["page_errors"] == 0 and summary_finding["http_5xx"] == 0
    verdict = AuditVerdict(
        passed=decision == "pass",
        verify_passed=bool(hard_errors),
        auditor_runner=reviewer_label or "ui_verify",
        summary=f"UI visual: P0×{len(p0)} P1×{len(p1)} {review.summary}".strip(),
        kind="ui_visual",
        decision=decision,
        run_id=run_id,
        task_id=task_id,
        attempt_id=attempt_id,
        subject_sha=subject_sha,
        evidence_refs=[f"artifact:{manifest_id}"] if manifest_id else [],
        findings=[summary_finding, *p0, *p1, *([criteria_finding] if criteria_finding else [])],
        error_fingerprint=review.error_fingerprint or "",
    )
    submitted = memory.submit_verdict(verdict)
    if isinstance(submitted, tuple) and len(submitted) >= 2 and isinstance(submitted[1], AuditVerdict):
        verdict = submitted[1]
    return {"manifest_id": manifest_id, "verdict_id": verdict.verdict_id, "verdict": verdict}


def _should_block(
    policy: UiVerifyPolicy,
    decision: str,
    p0: int,
    p1: int,
    capture_status: str,
    *,
    force_block: bool = False,
) -> bool:
    if decision == "not_run" or capture_status == "not_run":
        return False
    if force_block:
        return True
    if policy.on_fail == "warn":
        return False
    hit = False
    if decision == "fail":
        if policy.block_on == "never":
            hit = False
        elif policy.block_on == "p1":
            hit = p0 > 0 or p1 > 0
        else:
            hit = p0 > 0
    elif decision == "pass":
        hit = policy.block_on == "p1" and p1 > 0
    elif decision == "inconclusive" or capture_status in ("capture_error", "skipped_unavailable"):
        if policy.on_inconclusive == "block":
            hit = True
        elif policy.block_on == "never":
            hit = False
        elif policy.required:
            hit = True
        else:
            hit = False
    if not hit:
        return False
    return bool(policy.required or policy.on_fail in ("block", "once"))


def _task_context(spec: ExecutionSpec | UiVerifyPolicy) -> tuple[str, str]:
    if isinstance(spec, ExecutionSpec):
        parts = [spec.title, spec.description, spec.ui_verify.context]
        return "\n".join(p.strip() for p in parts if isinstance(p, str) and p.strip()), spec.risk_tier or "medium"
    if isinstance(spec, UiVerifyPolicy):
        return (spec.context or "").strip(), "medium"
    return "", "medium"


def _temp_roots() -> list[Path]:
    roots: list[Path] = []
    seen: set[str] = set()
    for raw in (tempfile.gettempdir(), "/tmp"):
        try:
            resolved = Path(raw).resolve()
        except OSError:
            continue
        key = str(resolved)
        if key in seen or not resolved.is_dir():
            continue
        seen.add(key)
        roots.append(resolved)
    return roots


def _is_under(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return path != root


def _is_auto_capture_temp(path: Path) -> bool:
    """True for mkdtemp dirs named ``hflow-ui-<token>`` and not probe/publish/test prefixes."""
    prefix = "hflow-ui-"
    name = path.name
    if not name.startswith(prefix):
        return False
    rest = name[len(prefix):]
    return bool(rest) and "-" not in rest


def _infer_capture_temp(capture: UiCaptureResult) -> Path | None:
    raw_paths = [
        capture.video_path,
        capture.telemetry_path,
        capture.contact_sheet_path,
        *list(capture.keyframe_paths or []),
        *list(capture.video_alt_paths or []),
    ]
    for raw in raw_paths:
        if not raw:
            continue
        current = Path(raw)
        if current.suffix:
            current = current.parent
        for parent in (current, *current.parents):
            if _is_auto_capture_temp(parent):
                return parent
            if parent == parent.parent:
                break
    return None


def _cleanup_raw_capture(
    capture: UiCaptureResult,
    output_dir: str | Path,
    run_dir: str | Path | None,
) -> None:
    """Remove a raw capture dir under ``run_dir/ui-verify/`` or an auto ``hflow-ui-*`` temp dir."""
    candidates: list[Path] = []
    recorded = str(getattr(capture, "output_dir", "") or "")
    if recorded:
        candidates.append(Path(recorded))
    if output_dir:
        candidates.append(Path(output_dir))
    if not candidates:
        inferred = _infer_capture_temp(capture)
        if inferred is not None:
            candidates.append(inferred)
    run_root: Path | None = None
    if run_dir:
        try:
            run_root = (Path(run_dir).resolve() / "ui-verify")
        except OSError:
            run_root = None
    temp_roots = _temp_roots()
    for candidate in candidates:
        try:
            if candidate.is_symlink() or not candidate.exists() or not candidate.is_dir():
                continue
            resolved = candidate.resolve()
        except OSError:
            continue
        if resolved.is_symlink():
            continue
        allowed = bool(run_root is not None and _is_under(resolved, run_root))
        if not allowed and _is_auto_capture_temp(resolved):
            allowed = any(_is_under(resolved, root) for root in temp_roots)
        if allowed:
            shutil.rmtree(resolved, ignore_errors=True)


def run_ui_verification(
    spec_or_policy: ExecutionSpec | UiVerifyPolicy,
    *,
    work_dir: str = ".",
    run_dir: str | Path | None = None,
    base_sha: str = "",
    subject_sha: str = "",
    role: str = "",
    memory: Any = None,
    ledger: Any = None,
    run_id: str = "",
    task_id: str = "",
    attempt_id: str = "",
    resources: Any = None,
    git_name_only: Callable[[str, str], list[str] | None] | None = None,
    changed_files: list[str] | None = None,
    skip_review: bool = False,
    compute_pool: Any = None,
    probe_url_fn: Callable[[str, float], bool] | None = None,
) -> UiVerifyRunResult:
    """Classify, capture, review, and optionally publish without letting capture errors escape."""
    cfg = ui_verify_config()
    policy = _coerce_spec(spec_or_policy)[0]
    policy = merge_ui_verify_policy(policy, {"compute_pool": compute_pool_config()})
    defaults = UiVerifyPolicy()
    explicit = policy.explicit_fields()
    updates: dict[str, Any] = {}
    if not policy.reviewer and cfg.get("reviewer"):
        updates["reviewer"] = str(cfg["reviewer"])
    if (
        "review_mode" not in explicit
        and policy.review_mode == defaults.review_mode
        and cfg.get("review_mode")
        and cfg["review_mode"] != defaults.review_mode
    ):
        updates["review_mode"] = str(cfg["review_mode"])
    if (
        "max_duration_secs" not in explicit
        and policy.max_duration_secs == defaults.max_duration_secs
        and cfg.get("max_duration_secs") != defaults.max_duration_secs
    ):
        updates["max_duration_secs"] = int(cfg["max_duration_secs"])
    if (
        "block_on" not in explicit
        and policy.block_on == defaults.block_on
        and cfg.get("block_on")
        and cfg["block_on"] != defaults.block_on
    ):
        updates["block_on"] = str(cfg["block_on"])
    if "dual_review" not in explicit and policy.dual_review == defaults.dual_review and "dual_review" in cfg:
        cfg_dual = bool(cfg.get("dual_review"))
        if cfg_dual != defaults.dual_review:
            updates["dual_review"] = cfg_dual
    if (
        "cleanup_raw_capture" not in explicit
        and policy.cleanup_raw_capture == defaults.cleanup_raw_capture
        and "cleanup_raw_capture" in cfg
    ):
        cfg_cleanup = bool(cfg.get("cleanup_raw_capture"))
        if cfg_cleanup != defaults.cleanup_raw_capture:
            updates["cleanup_raw_capture"] = cfg_cleanup
    if isinstance(spec_or_policy, ExecutionSpec) and not policy.acceptance_criteria and spec_or_policy.criteria:
        policy.acceptance_criteria = list(spec_or_policy.criteria)
        spec_or_policy.ui_verify.acceptance_criteria = list(policy.acceptance_criteria)
    if updates:
        policy = replace(policy, **updates).carry_explicit_fields(explicit)
        if isinstance(spec_or_policy, ExecutionSpec):
            spec_or_policy = replace(spec_or_policy, ui_verify=policy)
        elif isinstance(spec_or_policy, UiVerifyPolicy):
            spec_or_policy = policy
    task = classify_ui_task(
        spec_or_policy,
        work_dir=work_dir,
        base_sha=base_sha,
        role=role,
        git_name_only=git_name_only,
        changed_files=changed_files,
        user_cfg=cfg,
    )
    if not task.should_run:
        return UiVerifyRunResult(
            status="not_run",
            decision="not_run",
            blocked=False,
            reason=task.reason,
            subject_sha=subject_sha,
            attempt_id=attempt_id,
            task_decision=task.to_dict(),
        )
    output_dir: Path | str = ""
    active_lock: Path | None = None
    unsafe_output_dir = False
    if run_dir:
        candidate_output = Path(run_dir) / "ui-verify" / new_id("uiv")
        output_dir = candidate_output
        if desktop_e2e.has_symlink_component(candidate_output):
            unsafe_output_dir = True
        else:
            try:
                output_dir.mkdir(parents=True, exist_ok=True)
                os.chmod(output_dir, 0o700)
                active_lock = output_dir / ".active.pid"
                _write_private(active_lock, f"{os.getpid()}\n")
            except OSError:
                active_lock = None
    try:
        if unsafe_output_dir:
            capture = UiCaptureResult(
                status="capture_error",
                reason="unsafe_output: symlink path rejected",
                mode_used=policy.driver or "none",
                runner_used=policy.driver or "none",
                output_dir=str(output_dir),
            )
        else:
            try:
                capture = capture_ui(
                    policy,
                    task,
                    work_dir=work_dir,
                    output_dir=output_dir,
                    subject_sha=subject_sha,
                    compute_pool=compute_pool,
                    probe_url_fn=probe_url_fn,
                )
            except Exception as exc:
                capture = UiCaptureResult(status="capture_error", reason="internal_error", output_tail=redact_text(str(exc)))

        review = ui_review.VlmReviewResult(decision="inconclusive", summary="")
        if capture.status == "captured" and not skip_review:
            context, risk = _task_context(spec_or_policy)
            try:
                review = ui_review.run_vlm_review(
                    video_path=capture.video_path or None,
                    keyframe_paths=list(capture.keyframe_paths),
                    telemetry=dict(capture.telemetry),
                    policy=policy,
                    task_context=context,
                    risk_tier=risk,
                    video_duration_secs=max(0.0, capture.duration_ms / 1000.0),
                    resources=resources,
                )
            except Exception as exc:
                review = ui_review.VlmReviewResult(
                    decision="inconclusive",
                    summary=redact_text(str(exc), limit=300),
                )
        elif capture.status == "captured" and skip_review:
            review = _skip_review_result(capture, policy)
        elif capture.status == "capture_error":
            review = ui_review.VlmReviewResult(decision="inconclusive", summary=capture.reason or "capture_error")
        elif capture.status == "skipped_unavailable":
            review = ui_review.VlmReviewResult(decision="inconclusive", summary=capture.reason or "skipped_unavailable")

        # Hard fail-closed floor: a Koto run blocked for confirmation must NEVER pass the UI gate.
        tel = capture.telemetry if isinstance(capture.telemetry, dict) else {}
        koto_confirm_blocked = tel.get("driver") == "koto" and tel.get("koto_confirm_blocked") is True
        if koto_confirm_blocked:
            if not any(
                isinstance(item, dict) and str(item.get("category") or "") == "koto_confirm_blocked"
                for item in review.blocking_p0
            ):
                report_obj = tel.get("agent_report") if isinstance(tel.get("agent_report"), dict) else {}
                review.blocking_p0.append({
                    "severity": "P0",
                    "timestamp_sec": 0,
                    "category": "koto_confirm_blocked",
                    "summary": "Koto fail-closed policy blocked a confirmation prompt",
                    "evidence": redact_text(
                        str(report_obj.get("summary") or capture.output_tail or "pendingConfirm denied fail-closed"),
                        limit=400,
                    ),
                    "suggested_fix": "Avoid triggering interactive confirmation prompts during automated verification.",
                    "confidence": 1.0,
                    "source": "agent_report",
                })
            review.decision = "fail"
            if not review.summary or review.summary.lower().startswith("pass"):
                review.summary = "Koto fail-closed policy blocked a confirmation prompt"
            review.error_fingerprint = ui_review.compute_ui_error_fingerprint(review.blocking_p0)

        decision = review.decision if review.decision in ("pass", "fail", "inconclusive") else "inconclusive"
        if capture.status == "not_run":
            status = "not_run"
            decision = "not_run"
        elif capture.status == "skipped_unavailable":
            status = "skipped_unavailable"
            decision = "inconclusive"
        elif capture.status == "capture_error":
            status = "capture_error"
            decision = "inconclusive" if decision == "pass" else decision
        elif capture.status == "captured":
            status = decision if decision in ("pass", "fail", "inconclusive") else "inconclusive"
        else:
            status = capture.status or "capture_error"
        p0 = len(review.blocking_p0)
        p1 = len(review.advisory_p1)
        blocked = _should_block(policy, decision, p0, p1, capture.status, force_block=koto_confirm_blocked)
        manifest_id = ""
        verdict_id = ""
        summary = review.summary or capture.reason or task.reason
        unsafe_capture = (
            unsafe_output_dir
            or "unsafe_output" in (capture.reason or "").lower()
            or (bool(output_dir) and desktop_e2e.has_symlink_component(Path(output_dir)))
        )
        if memory is not None and run_id and capture.status in ("captured", "capture_error"):
            try:
                published = publish_ui_verify_bundle(
                    memory,
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    base_sha=base_sha,
                    subject_sha=subject_sha,
                    capture=capture,
                    review=review,
                    scratch_dir=None if unsafe_capture else (Path(output_dir) if output_dir else None),
                    reviewer_label=policy.reviewer,
                    review_mode=policy.review_mode,
                    keep_raw_alt_video=bool(policy.keep_raw_alt_video),
                )
                manifest_id = str(published.get("manifest_id") or "")
                verdict_id = str(published.get("verdict_id") or "")
                verdict = published.get("verdict")
                if isinstance(verdict, AuditVerdict) and verdict.decision in ("pass", "fail", "inconclusive"):
                    decision = verdict.decision
                    if capture.status == "captured":
                        status = decision
            except Exception as exc:
                summary = redact_text(f"{summary} publish_failed: {exc}".strip(), limit=300)
                if koto_confirm_blocked and hasattr(memory, "submit_verdict"):
                    # Ensure closeout never falls back to a prior same-SHA PASS if artifact I/O fails.
                    try:
                        fallback_verdict = AuditVerdict(
                            passed=False,
                            verify_passed=True,
                            auditor_runner=policy.reviewer or "ui_verify",
                            summary=f"UI visual: P0×{len(review.blocking_p0)} {summary}".strip(),
                            kind="ui_visual",
                            decision="fail",
                            run_id=run_id,
                            task_id=task_id,
                            attempt_id=attempt_id,
                            subject_sha=subject_sha,
                            findings=[_telemetry_summary(capture), *[dict(item) for item in review.blocking_p0]],
                            error_fingerprint=review.error_fingerprint or "",
                        )
                        submitted = memory.submit_verdict(fallback_verdict)
                        if isinstance(submitted, tuple) and len(submitted) >= 2 and isinstance(submitted[1], AuditVerdict):
                            fallback_verdict = submitted[1]
                        verdict_id = str(fallback_verdict.verdict_id or "")
                    except Exception:
                        pass
    finally:
        if active_lock is not None:
            try:
                active_lock.unlink(missing_ok=True)
            except OSError:
                pass
    if policy.cleanup_raw_capture:
        _cleanup_raw_capture(capture, output_dir, run_dir)
    if ledger is not None and policy.required and run_id and task_id and attempt_id and hasattr(ledger, "save_verify_result"):
        try:
            if capture.status == "captured" and decision == "pass":
                verify_status = "pass"
            elif capture.status in ("not_run", "skipped_unavailable"):
                verify_status = "not_run"
            elif capture.reason == "timeout":
                verify_status = "timeout"
            else:
                verify_status = "error"
            ledger.save_verify_result(run_id, task_id, attempt_id, VerifyResult(
                check_id="ui_verify",
                command=policy.record_command or policy.base_url or (policy.driver if policy.driver in ("skydive", "koto") else "ui_verify"),
                subject_sha=subject_sha,
                status=verify_status,
                output_tail=capture.output_tail,
            ))
        except Exception:
            pass
    return UiVerifyRunResult(
        status=status,
        decision=decision,
        blocked=blocked,
        reason=capture.reason or task.reason,
        summary=summary,
        subject_sha=subject_sha,
        manifest_id=manifest_id,
        verdict_id=verdict_id,
        attempt_id=attempt_id,
        task_decision=task.to_dict(),
        capture=capture.to_dict(),
        review=review.to_dict(),
        p0_count=p0,
        p1_count=p1,
        blocking_p0=list(review.blocking_p0),
        advisory_p1=list(review.advisory_p1),
        error_fingerprint=review.error_fingerprint,
    )


def _flatten_ui_cfg(cfg: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(cfg, dict):
        return {}
    if any(key in cfg for key in ("mode", "block_on", "review_mode", "reviewer", "max_duration_secs")):
        return cfg
    inner = cfg.get("ui_verify", cfg.get("uiVerify"))
    if isinstance(inner, dict):
        return inner
    return {}


def _gate_mode(policy: UiVerifyPolicy | None, cfg: dict[str, Any] | None) -> tuple[str, dict[str, Any], UiVerifyPolicy]:
    if cfg is None:
        flat = ui_verify_config()
    else:
        flat = _flatten_ui_cfg(cfg)
    pol = policy or UiVerifyPolicy(
        mode=str(flat.get("mode", "auto") or "auto"),
        block_on=str(flat.get("block_on", flat.get("blockOn", "p0")) or "p0"),
        review_mode=str(flat.get("review_mode", flat.get("reviewMode", "auto")) or "auto"),
        reviewer=str(flat.get("reviewer", "") or ""),
        max_duration_secs=int(flat.get("max_duration_secs", flat.get("maxDurationSecs", 20)) or 20),
    )
    if policy is None:
        mode = pol.effective_mode(flat)
        return mode, flat, pol
    return policy.effective_mode(flat), flat, policy


def _list_ui_verdicts(ledger: Any, run_id: str) -> list[AuditVerdict]:
    if ledger is None or not hasattr(ledger, "list_verdicts"):
        return []
    try:
        rows = ledger.list_verdicts(run_id, kind="ui_visual")
    except TypeError:
        rows = ledger.list_verdicts(run_id)
    verdicts = [row for row in rows if isinstance(row, AuditVerdict) and row.kind == "ui_visual" and row.run_id == run_id]
    return verdicts


def _finding_counts(verdict: AuditVerdict) -> tuple[int, int]:
    p0 = 0
    p1 = 0
    for finding in verdict.findings or []:
        if not isinstance(finding, dict):
            continue
        if finding.get("type") == UI_TELEMETRY_SUMMARY_TYPE:
            continue
        severity = str(finding.get("severity", "")).upper()
        if severity == "P0":
            p0 += 1
        elif severity == "P1":
            p1 += 1
    return p0, p1


def _paths_hit_ui(changed_paths: list[str] | None) -> bool:
    if not changed_paths:
        return False
    for path in changed_paths:
        kind, _label = _file_signal(str(path))
        if kind == "strong":
            return True
    return False


def _manifest_video(ledger: Any, run_id: str, verdict: AuditVerdict) -> tuple[str, Any]:
    manifest_id = ""
    for ref in verdict.evidence_refs or []:
        if isinstance(ref, str) and ref.startswith("artifact:"):
            manifest_id = ref.split(":", 1)[1]
            break
    if not manifest_id or ledger is None or not hasattr(ledger, "list_manifests"):
        return manifest_id, None
    try:
        manifests = ledger.list_manifests(run_id)
    except Exception:
        return manifest_id, None
    for manifest in manifests:
        if getattr(manifest, "manifest_id", "") != manifest_id:
            continue
        for entry in getattr(manifest, "entries", []) or []:
            if getattr(entry, "kind", "") == "ui_video":
                return manifest_id, entry
    return manifest_id, None


def _telemetry_from_verdict(verdict: AuditVerdict) -> dict[str, Any]:
    for finding in verdict.findings or []:
        if isinstance(finding, dict) and finding.get("type") == UI_TELEMETRY_SUMMARY_TYPE:
            return dict(finding)
    return {}


def _verdict_criteria(verdict: AuditVerdict) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for finding in verdict.findings or []:
        if not isinstance(finding, dict) or finding.get("type") != "ui_criteria":
            continue
        raw = finding.get("criteria_results")
        if isinstance(raw, list):
            rows.extend(item for item in raw if isinstance(item, dict))
    return rows


def _verdict_has_koto_confirm_block(verdict: AuditVerdict) -> bool:
    for finding in verdict.findings or []:
        if not isinstance(finding, dict):
            continue
        if str(finding.get("category") or "") == "koto_confirm_blocked":
            return True
        if finding.get("type") == UI_TELEMETRY_SUMMARY_TYPE and finding.get("koto_confirm_blocked") is True:
            return True
    return False


def _evaluate_existing(
    verdict: AuditVerdict,
    *,
    block_on: str,
    head_sha: str,
    acceptance_criteria: list[str] | None = None,
    on_fail: str = "block",
) -> tuple[str, bool, str]:
    # Precedence: an explicit same-SHA human waiver (`hflow ui-verify waive`)
    # is the sole auditable override for closeout, including koto_confirm_blocked;
    # automatic policy settings (on_fail=warn, block_on=never) never bypass
    # koto_confirm_blocked.
    if verdict.auditor_runner == "human" and verdict.decision == "pass":
        if head_sha and verdict.subject_sha != head_sha:
            return "stale", True, "waived verdict does not match HEAD"
        return "pass", False, "waived"
    if head_sha and verdict.subject_sha != head_sha:
        return "stale", True, "subject_sha does not match HEAD"
    if _verdict_has_koto_confirm_block(verdict):
        return "blocked", True, "Koto fail-closed policy blocked a confirmation prompt"
    p0, p1 = _finding_counts(verdict)
    decision = verdict.decision or ("pass" if verdict.passed else "fail")
    criteria_unmet = bool(acceptance_criteria) and not ui_review.configured_criteria_satisfied(
        _verdict_criteria(verdict), acceptance_criteria,
    )
    # on_fail=warn never blocks, including unmet criteria. block_on=never does
    # not block them either. Both match automatic _should_block.
    if on_fail == "warn":
        if decision == "inconclusive":
            return "inconclusive", False, "inconclusive review is not blocking"
        return "pass", False, ""
    if criteria_unmet and block_on != "never":
        return "blocked", True, "acceptance criteria were not satisfied"
    if decision == "inconclusive":
        if block_on == "never":
            return "inconclusive", False, "inconclusive review is not blocking"
        return "inconclusive", True, "inconclusive review blocks closeout"
    if block_on == "never":
        return "pass", False, ""
    if block_on == "p1":
        blocking = p0 > 0 or p1 > 0 or decision == "fail"
    else:
        blocking = p0 > 0 or (decision == "fail" and p1 == 0)
    if blocking:
        return "blocked", True, "visual findings block closeout"
    return "pass", False, ""


def closeout_gate(
    ledger: Any,
    run_id: str,
    *,
    head_sha: str = "",
    cfg: dict[str, Any] | None = None,
    changed_paths: list[str] | None = None,
    work_dir: str = "",
    policy: UiVerifyPolicy | None = None,
    spec_criteria: list[str] | None = None,
) -> UiVerifyGateResult:
    """Read-only closeout gate check for UI visual verification."""
    del work_dir  # classification of changed_paths is path-based and does not need a checkout
    mode, flat, pol = _gate_mode(policy, cfg)
    defaults = UiVerifyPolicy()
    explicit = pol.explicit_fields() if hasattr(pol, "explicit_fields") else frozenset()
    cfg_block_on = str(flat.get("block_on", flat.get("blockOn", "")) or "").strip().lower()
    if "block_on" not in explicit and pol.block_on == defaults.block_on and cfg_block_on in ("p0", "p1", "never"):
        block_on = cfg_block_on
    else:
        block_on = pol.block_on if pol.block_on in ("p0", "p1", "never") else (cfg_block_on or "p0")
    on_fail = pol.on_fail if pol.on_fail in ("block", "once", "warn") else str(flat.get("on_fail") or "block")
    effective_criteria = _configured_criteria(pol)
    if not effective_criteria and spec_criteria:
        effective_criteria = _configured_criteria(UiVerifyPolicy(acceptance_criteria=list(spec_criteria)))
    verdicts = _list_ui_verdicts(ledger, run_id)
    latest = verdicts[-1] if verdicts else None
    ui_changed = _paths_hit_ui(changed_paths)
    if (mode == "off" and not (latest is not None and _verdict_has_koto_confirm_block(latest))) or (
        mode == "auto" and not ui_changed and latest is None
    ):
        return UiVerifyGateResult(state="off", blocked=False, run_id=run_id, head_sha=head_sha)
    if latest is None:
        required = bool(pol.required) if policy is not None else False
        if mode == "always" or (mode == "auto" and ui_changed and required):
            result = UiVerifyGateResult(
                state="missing",
                blocked=True,
                reason="ui_visual verdict missing",
                run_id=run_id,
                head_sha=head_sha,
                review_mode=pol.review_mode,
                reviewer=pol.reviewer,
            )
            result.one_line = f"UI verify missing for {run_id}".strip()
            return result
        return UiVerifyGateResult(state="off", blocked=False, run_id=run_id, head_sha=head_sha, reason="")

    state, blocked, reason = _evaluate_existing(
        latest,
        block_on=block_on,
        head_sha=head_sha,
        acceptance_criteria=effective_criteria,
        on_fail=on_fail,
    )
    p0, p1 = _finding_counts(latest)
    manifest_id, video = _manifest_video(ledger, run_id, latest)
    video_path = str(getattr(video, "uri", "") or "")
    video_name = Path(video_path).name if video_path else ""
    telemetry = _telemetry_from_verdict(latest)
    result = UiVerifyGateResult(
        state=state,
        blocked=blocked,
        reason=reason,
        run_id=run_id,
        subject_sha=latest.subject_sha,
        head_sha=head_sha,
        verdict_id=latest.verdict_id,
        manifest_id=manifest_id,
        decision=latest.decision,
        reviewer=latest.auditor_runner,
        review_mode=pol.review_mode,
        p0_count=p0,
        p1_count=p1,
        video_path=video_path,
        video_name=video_name,
        video_size_bytes=int(getattr(video, "size_bytes", 0) or 0),
        video_sha256=str(getattr(video, "sha256", "") or ""),
        duration_ms=int(telemetry.get("duration_ms") or 0),
        telemetry=telemetry,
        findings=[dict(item) for item in latest.findings or [] if isinstance(item, dict)],
    )
    result.one_line = f"UI verify {state} P0×{p0} P1×{p1}".strip()
    return result


def waive_ui_verify(
    memory: Any,
    ledger: Any,
    *,
    run_id: str,
    reason: str,
    subject_sha: str = "",
) -> AuditVerdict:
    """Submit a human-waived ui_visual verdict for the target SHA."""
    prior = _list_ui_verdicts(ledger, run_id)
    latest = prior[-1] if prior else None
    findings: list[dict[str, Any]]
    if latest is not None and latest.findings:
        findings = [dict(item) for item in latest.findings if isinstance(item, dict)]
    else:
        findings = [{"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info", "waived": True}]
    if not findings or findings[0].get("type") != UI_TELEMETRY_SUMMARY_TYPE:
        findings.insert(0, {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info", "waived": True})
    evidence: list[str] = []
    sha = subject_sha or (latest.subject_sha if latest is not None else "")
    if latest is not None:
        evidence.append(f"verdict:{latest.verdict_id}")
        for ref in latest.evidence_refs or []:
            if ref not in evidence:
                evidence.append(ref)
    verdict = AuditVerdict(
        passed=True,
        verify_passed=True,
        auditor_runner="human",
        summary=f"waived: {reason}",
        kind="ui_visual",
        decision="pass",
        run_id=run_id,
        task_id=latest.task_id if latest is not None else "",
        attempt_id=latest.attempt_id if latest is not None else "",
        subject_sha=sha,
        evidence_refs=evidence,
        findings=findings,
    )
    if memory is not None and hasattr(memory, "submit_verdict"):
        submitted = memory.submit_verdict(verdict)
        if isinstance(submitted, tuple) and len(submitted) >= 2 and isinstance(submitted[1], AuditVerdict):
            return submitted[1]
    return verdict


def _display_path(path: str) -> str:
    if not path:
        return ""
    home = str(Path.home())
    if home and home not in ("/", "") and path.startswith(home):
        return "~" + path[len(home):]
    redacted = redact_text(path, limit=0)
    return redacted or path


def _fmt_duration(duration_ms: int) -> str:
    total = max(0, int(duration_ms or 0)) // 1000
    return f"{total // 60:02d}:{total % 60:02d}"


def _fmt_size(size: int) -> str:
    if size >= 1024 * 1024:
        return f"{size / (1024 * 1024):.1f} MB"
    if size >= 1024:
        return f"{size / 1024:.1f} KB"
    return f"{size} B"


def _paint(text: str, code: str, enabled: bool) -> str:
    if not enabled:
        return text
    return f"\033[{code}m{text}\033[0m"


def _koto_format_bit(telemetry: dict[str, Any]) -> str:
    if telemetry.get("driver") != "koto":
        return ""
    status = str(telemetry.get("koto_status") or telemetry.get("agent_status") or "").strip()
    return f"koto {status}" if status else "koto"


def format_ui_verify_block(
    gate_or_data: UiVerifyGateResult | dict[str, Any],
    *,
    run_id: str = "",
    color: bool = False,
) -> str:
    """Render a concise UI verify block. ``off`` stays silent."""
    data = gate_or_data.to_dict() if isinstance(gate_or_data, UiVerifyGateResult) else dict(gate_or_data or {})
    state = str(data.get("state") or "off")
    if state == "off":
        return ""
    use_color = bool(color) and not os.environ.get("NO_COLOR")
    rid = run_id or str(data.get("run_id") or "")
    p0 = int(data.get("p0_count") or 0)
    p1 = int(data.get("p1_count") or 0)
    label = state.upper()
    color_code = {"pass": "32", "blocked": "31", "missing": "33", "stale": "33", "inconclusive": "33"}.get(state, "0")
    painted = _paint(label, color_code, use_color)
    mark = {"pass": "✔", "blocked": "✖", "missing": "!", "stale": "!", "inconclusive": "?"}.get(state, "·")
    video_name = str(data.get("video_name") or "")
    if not video_name and data.get("video_path"):
        video_name = Path(str(data.get("video_path"))).name
    duration = _fmt_duration(int(data.get("duration_ms") or 0))
    if state == "pass" and p0 == 0 and p1 == 0:
        video_bit = f"video {video_name} {duration}" if video_name else "video n/a"
        telemetry = data.get("telemetry") if isinstance(data.get("telemetry"), dict) else {}
        clean = not telemetry or (
            int(telemetry.get("console_errors") or 0) == 0
            and int(telemetry.get("page_errors") or telemetry.get("pageerrors") or 0) == 0
            and int(telemetry.get("http_5xx") or 0) == 0
        )
        health = "telemetry clean" if clean else "telemetry noted"
        show = f"hflow ui-verify show --run {rid}" if rid else "hflow ui-verify show"
        p1_paint = _paint(f"P1×{p1}", "33", use_color and bool(p1))
        koto_bit = _koto_format_bit(telemetry)
        detail = f"{video_bit} · {health}"
        if koto_bit:
            detail += f" · {koto_bit}"
        return f"UI VERIFY  {mark} {_paint('PASS', '32', use_color)}  P0×{p0} {p1_paint}  {detail} · {show}"

    subject = str(data.get("subject_sha") or "")
    head = str(data.get("head_sha") or "")
    sha_bit = ""
    if subject:
        short = subject[:7]
        if head and subject == head:
            sha_bit = f"subject {short} = HEAD"
        elif head:
            sha_bit = f"subject {short} ≠ HEAD"
        else:
            sha_bit = f"subject {short}"
    reviewer = str(data.get("reviewer") or "")
    review_mode = str(data.get("review_mode") or "")
    meta = " · ".join(bit for bit in (reviewer, review_mode) if bit)
    header = f"UI VERIFY  {mark} {painted}  P0×{p0}  P1×{p1}"
    if sha_bit:
        header += f"   {sha_bit}"
    if meta:
        header += f"   {meta}"
    lines = [header]
    video_path = _display_path(str(data.get("video_path") or ""))
    if video_name or video_path:
        size = _fmt_size(int(data.get("video_size_bytes") or 0))
        digest = str(data.get("video_sha256") or "")
        digest_bit = f" · sha256 {digest[:6]}" if digest else ""
        shown = video_path or video_name
        lines.append(f"  video      {shown}   {duration} · {size}{digest_bit}")
    if rid:
        lines.append(f"  preview    hflow ui --run {rid}  →  hflow ui-verify show --run {rid}")
    telemetry = data.get("telemetry") if isinstance(data.get("telemetry"), dict) else {}
    if telemetry:
        console_errors = telemetry.get("console_errors", 0)
        page_errors = telemetry.get("page_errors", telemetry.get("pageerrors", 0))
        failed = telemetry.get("failed_requests", 0)
        http_5xx = telemetry.get("http_5xx", 0)
        telemetry_line = (
            f"  telemetry  console.error {console_errors} · pageerror {page_errors} · http {failed} · 5xx {http_5xx}"
        )
        koto_bit = _koto_format_bit(telemetry)
        if koto_bit:
            telemetry_line += f" · {koto_bit}"
        lines.append(telemetry_line)
    for finding in data.get("findings") or []:
        if not isinstance(finding, dict) or finding.get("type") == UI_TELEMETRY_SUMMARY_TYPE:
            continue
        severity = str(finding.get("severity") or "").upper() or "P1"
        summary = str(finding.get("summary") or finding.get("category") or "").strip()
        frame = str(finding.get("frame") or "")
        stamp = ""
        if finding.get("t_ms") is not None:
            try:
                stamp = f" @{float(finding['t_ms']) / 1000:.1f}s"
            except (TypeError, ValueError):
                stamp = ""
        prefix = " ".join(bit for bit in (severity, frame) if bit)
        lines.append(f"  {prefix}{stamp}  {summary}".rstrip())
    if rid and state in ("blocked", "missing", "stale", "inconclusive"):
        lines.append(
            f"  next       hflow ui-verify --run {rid} ; hflow ui-verify waive --run {rid} --reason \"…\""
        )
    elif state == "missing":
        lines.append("  next       hflow ui-verify")
    return "\n".join(lines)
