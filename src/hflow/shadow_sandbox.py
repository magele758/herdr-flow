"""macOS shadow-home sandbox for safe, non-mutating CLI capability & model probes.

Isolates HOME, XDG_*, TMPDIR, and CLI-specific config env vars under
$HFLOW_HOME/sandbox/<probe_id>/, injects anti-autoupdate env flags, optionally
wraps execution with macOS sandbox-exec, and verifies zero writes to host CLI homes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import inspect
import os
from pathlib import Path
import re
import secrets
import shutil
import stat
import subprocess
import sys
from typing import Any, Mapping, Sequence

from . import executor_manifest

_HOST_CLI_HOME_DIRNAMES: dict[str, str] = {
    "codex": ".codex",
    "grok": ".grok",
    "cursor-agent": ".cursor",
    "agy": ".gemini",
    "claude": ".claude",
    "omp": ".omp",
}

_SANDBOX_EXEC_SELFTEST_PROFILE = "(version 1)(allow default)"
# High defaults so conventional nested CLI homes are fully scanned.
# Truncation is still recorded and never treated as host_untouched.
_SNAPSHOT_MAX_DEPTH = 32
_SNAPSHOT_MAX_ENTRIES = 500000
_PROTECTED_CLI_HOME_MARKERS = tuple(_HOST_CLI_HOME_DIRNAMES.values())
_PROTECTED_CLI_NAMES = tuple(_HOST_CLI_HOME_DIRNAMES.keys())


@dataclass(frozen=True)
class ShadowProbeResult:
    ok: bool
    cli: str
    model_id: str = ""
    sandbox_mode: str = "shadow"
    probe_root: str = ""
    returncode: int | None = None
    assistant_text: str = ""
    host_untouched: bool = True
    sandbox_exec_used: bool = False
    reason: str = ""
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "cli": self.cli,
            "model_id": self.model_id,
            "sandbox_mode": self.sandbox_mode,
            "probe_root": self.probe_root,
            "returncode": self.returncode,
            "assistant_text": self.assistant_text,
            "host_untouched": self.host_untouched,
            "sandbox_exec_used": self.sandbox_exec_used,
            "reason": self.reason,
            "details": dict(self.details),
        }


def _env_nonblank_path(src_env: Mapping[str, str], var: str) -> str:
    """Return raw env path without stripping legal leading/trailing spaces; empty/blank -> ''."""
    raw = src_env.get(var)
    if raw is None:
        return ""
    val = str(raw)
    return val if val.strip() else ""


def _env_cli_home_path(src_env: Mapping[str, str], var: str) -> str:
    """Return raw CLI home env path verbatim (never strips spaces); unset/empty -> ''."""
    raw = src_env.get(var)
    if raw is None:
        return ""
    val = str(raw)
    return val if val != "" else ""


def _call_with_optional_kwargs(fn: Any, *args: Any, **kwargs: Any) -> Any:
    target = getattr(fn, "side_effect", None)
    sig_target = target if callable(target) else fn
    try:
        sig = inspect.signature(sig_target)
        params = sig.parameters
        accepts_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        filtered = kwargs if accepts_varkw else {k: v for k, v in kwargs.items() if k in params}
    except (TypeError, ValueError):
        filtered = kwargs
    return fn(*args, **filtered)


def sandbox_base_dir(hflow_home: Path | None = None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser() / "sandbox"
    env_home = _env_nonblank_path(os.environ, "HFLOW_HOME")
    base = Path(env_home).expanduser() if env_home else (Path.home() / ".herdr" / "hflow")
    return base / "sandbox"


def is_sandbox_exec_available() -> bool:
    if sys.platform != "darwin":
        return False
    exe = shutil.which("sandbox-exec")
    if not exe:
        return False
    try:
        proc = subprocess.run(
            [exe, "-p", _SANDBOX_EXEC_SELFTEST_PROFILE, "/usr/bin/true"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def _ensure_probe_layout(probe_root: Path) -> dict[str, Path]:
    root = Path(probe_root)
    layout = {
        "root": root,
        "tmp": root / "tmp",
        "xdg_config": root / "xdg" / "config",
        "xdg_data": root / "xdg" / "data",
        "xdg_state": root / "xdg" / "state",
        "xdg_cache": root / "xdg" / "cache",
        "cli_home": root / "cli-home",
        "hflow": root / "hflow",
    }
    for path in layout.values():
        path.mkdir(parents=True, exist_ok=True)
    return layout


_CLI_HOME_ENV_VARS: tuple[str, ...] = (
    "CODEX_HOME",
    "CLAUDE_CONFIG_DIR",
    "CURSOR_CONFIG_DIR",
    "GROK_HOME",
    "OMP_HOME",
    "OMP_CODING_AGENT_DIR",
    "GEMINI_HOME",
)
_PROTECTED_SHADOW_ENV_VARS: frozenset[str] = frozenset((
    "HOME",
    "TMPDIR",
    "HFLOW_HOME",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
    "XDG_CONFIG_DIRS",
    "XDG_DATA_DIRS",
    *_CLI_HOME_ENV_VARS,
))


def _is_blocked_shadow_env_entry(key: str, value: str, blocked_keys: set[str] | frozenset[str]) -> bool:
    if not key or "\x00" in key or "\x00" in value:
        return True
    ku = key.upper()
    return ku in blocked_keys or ku.startswith("XDG_")


def build_shadow_env(
    cli: str,
    probe_root: Path,
    *,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, str]:
    env = dict(base_env if base_env is not None else os.environ)
    layout = _ensure_probe_layout(Path(probe_root))
    root_str = str(layout["root"])
    env["HOME"] = root_str
    env["TMPDIR"] = str(layout["tmp"])
    env["XDG_CONFIG_HOME"] = str(layout["xdg_config"])
    env["XDG_DATA_HOME"] = str(layout["xdg_data"])
    env["XDG_STATE_HOME"] = str(layout["xdg_state"])
    env["XDG_CACHE_HOME"] = str(layout["xdg_cache"])
    for xdg_extra in ("XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS"):
        env.pop(xdg_extra, None)
    if hflow_home is not None:
        env["HFLOW_HOME"] = str(Path(hflow_home).expanduser())
    else:
        env["HFLOW_HOME"] = str(layout["hflow"])

    # Never inherit host CLI home overrides pointing outside probe_root.
    resolved_hf = _resolved_hflow_home(hflow_home, base_env=base_env)
    for var in _protected_home_env_vars(hflow_home=resolved_hf):
        env.pop(var, None)
    norm = _canonical_cli(cli)
    spec = executor_manifest.get_isolation_spec(norm or cli, hflow_home=resolved_hf)
    if spec is not None:
        home_env = str(spec.home_env or "").strip()
        blocked_keys = _PROTECTED_SHADOW_ENV_VARS | ({home_env.upper()} if home_env else set())
        for key, value in dict(spec.disable_autoupdate_env or {}).items():
            k = str(key or "").strip()
            v = "" if value is None else str(value)
            if not _is_blocked_shadow_env_entry(k, v, blocked_keys):
                env[k] = v
        if (
            home_env
            and "\x00" not in home_env
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", home_env)
            and home_env.upper() not in {"HOME", "TMPDIR", "HFLOW_HOME"}
            and not home_env.upper().startswith("XDG_")
        ):
            env[home_env] = str(layout["cli_home"])
    if norm == "omp":
        env["OMP_HOME"] = str(layout["root"] / ".omp")
        env.setdefault("OMP_CODING_AGENT_DIR", str(layout["cli_home"]))
    return env


def prepare_omp_shadow_agent_dir(probe_root: Path, *, real_home: Path | None = None) -> Path | None:
    """Copy lightweight OMP agent config/model files into probe_root for read-only discovery."""
    home = Path(real_home).expanduser() if real_home is not None else Path.home()
    src_agent = home / ".omp" / "agent"
    dst_agent = Path(probe_root) / ".omp" / "agent"
    dst_agent.mkdir(parents=True, exist_ok=True)
    if not src_agent.is_dir():
        return dst_agent
    for filename in (
        "models.yml",
        "models.yaml",
        "models.json",
        "config.yml",
        "config.yaml",
        "config.json",
        "agent.db",
    ):
        src = src_agent / filename
        try:
            if src.is_file() and src.stat().st_size <= 50 * 1024 * 1024:
                shutil.copy2(src, dst_agent / filename)
        except OSError:
            continue
    return dst_agent


def build_shadow_discovery_env(
    cli: str,
    probe_root: Path,
    *,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, str]:
    """Build a non-mutating env for read-only CLI model discovery under sandbox-exec."""
    env = dict(base_env if base_env is not None else os.environ)
    layout = _ensure_probe_layout(Path(probe_root))
    env["TMPDIR"] = str(layout["tmp"])
    env["XDG_CACHE_HOME"] = str(layout["xdg_cache"])
    env["XDG_STATE_HOME"] = str(layout["xdg_state"])
    for xdg_extra in ("XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS"):
        env.pop(xdg_extra, None)
    if hflow_home is not None:
        env["HFLOW_HOME"] = str(Path(hflow_home).expanduser())
    norm = _canonical_cli(cli)
    resolved_hf = _resolved_hflow_home(hflow_home, base_env=base_env)
    spec = executor_manifest.get_isolation_spec(norm or cli, hflow_home=resolved_hf)
    if spec is not None:
        home_env = str(spec.home_env or "").strip()
        blocked_keys = _PROTECTED_SHADOW_ENV_VARS | ({home_env.upper()} if home_env else set())
        for key, value in dict(spec.disable_autoupdate_env or {}).items():
            k = str(key or "").strip()
            v = "" if value is None else str(value)
            if not _is_blocked_shadow_env_entry(k, v, blocked_keys):
                env[k] = v
    if norm == "omp":
        dst_agent = prepare_omp_shadow_agent_dir(Path(probe_root))
        for var in _CLI_HOME_ENV_VARS:
            env.pop(var, None)
        env["HOME"] = str(layout["root"])
        env["XDG_CONFIG_HOME"] = str(layout["xdg_config"])
        env["XDG_DATA_HOME"] = str(layout["xdg_data"])
        env["OMP_HOME"] = str(Path(probe_root) / ".omp")
        if dst_agent is not None:
            env["OMP_CODING_AGENT_DIR"] = str(dst_agent)
    return env


def wrap_sandbox_exec_cmd(
    cmd: Sequence[str],
    probe_root: Path,
    *,
    allow_network: bool = False,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> tuple[list[str], bool, str]:
    """Wrap cmd in macOS sandbox-exec enforcing zero writes to host CLI homes."""
    argv = [str(part) for part in cmd]
    if is_sandbox_exec_available():
        exe = shutil.which("sandbox-exec")
        if exe:
            profile = build_sandbox_exec_profile(
                probe_root,
                allow_network=allow_network,
                base_env=base_env,
                hflow_home=hflow_home,
            )
            return [exe, "-p", profile, "--", *argv], True, profile
    return argv, False, ""


def _canonical_cli(cli: str) -> str:
    return executor_manifest.canonical_cli_name(cli)


def _host_cli_home_path(cli: str, real_home: Path) -> Path:
    name = _canonical_cli(cli)
    marker = _HOST_CLI_HOME_DIRNAMES.get(name, f".{name}" if name else ".cli")
    return Path(real_home) / marker


def _empty_meta() -> dict[str, Any]:
    return {
        "exists": False,
        "mtime_ns": None,
        "ino": None,
        "size": None,
        "is_dir": False,
        "is_symlink": False,
        "symlink_target": None,
    }


def _stat_meta(path: Path) -> dict[str, Any]:
    """Record path identity via lstat, plus target file metadata for file symlinks."""
    try:
        st = path.lstat()
    except OSError:
        return _empty_meta()
    is_symlink = stat.S_ISLNK(st.st_mode)
    symlink_target: str | None = None
    target_meta: dict[str, Any] | None = None
    if is_symlink:
        try:
            symlink_target = os.readlink(path)
        except OSError:
            symlink_target = None
        try:
            tst = path.stat()
            if not stat.S_ISDIR(tst.st_mode):
                target_meta = {
                    "exists": True,
                    "mtime_ns": int(getattr(tst, "st_mtime_ns", int(tst.st_mtime * 1_000_000_000))),
                    "ino": int(tst.st_ino),
                    "size": int(tst.st_size),
                }
        except OSError:
            target_meta = {"exists": False}
    meta: dict[str, Any] = {
        "exists": True,
        "mtime_ns": int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1_000_000_000))),
        "ino": int(st.st_ino),
        "size": int(st.st_size),
        "is_dir": bool(stat.S_ISDIR(st.st_mode)),
        "is_symlink": bool(is_symlink),
        "symlink_target": symlink_target,
    }
    if target_meta is not None:
        meta["target_meta"] = target_meta
    return meta


def _resolved_under_home(path: Path, real_home: Path) -> Path | None:
    try:
        resolved = Path(path).resolve()
        home_resolved = Path(real_home).resolve()
        resolved.relative_to(home_resolved)
        return resolved
    except (OSError, ValueError):
        return None


def _dir_identity(path: Path) -> tuple[int, int] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    return (int(st.st_dev), int(st.st_ino))


def _is_dir_follow(path: Path) -> bool:
    try:
        return path.is_dir()
    except OSError:
        return False


def _collect_tree_meta(
    root: Path,
    *,
    real_home: Path,
    max_depth: int | None = None,
    max_entries: int | None = None,
) -> tuple[dict[str, Any], bool]:
    """Walk a directory tree and record metadata only. Never reads file contents."""
    if max_depth is None:
        max_depth = _SNAPSHOT_MAX_DEPTH
    if max_entries is None:
        max_entries = _SNAPSHOT_MAX_ENTRIES
    entries: dict[str, Any] = {}
    count = 0
    truncated = False

    def _mark_truncated() -> None:
        nonlocal truncated
        truncated = True

    def _should_descend(child: Path, meta: Mapping[str, Any]) -> bool:
        if meta.get("is_symlink"):
            if not _is_dir_follow(child):
                return False
            return _resolved_under_home(child, real_home) is not None
        return bool(meta.get("is_dir"))

    def _dir_has_children(path: Path) -> bool:
        try:
            next(path.iterdir())
            return True
        except StopIteration:
            return False
        except OSError:
            return True

    def _walk(current: Path, rel: str, depth: int, stack: set[tuple[int, int]]) -> None:
        nonlocal count
        ident = _dir_identity(current)
        if ident is None:
            _mark_truncated()
            return
        if ident in stack:
            return
        stack.add(ident)
        try:
            if depth > max_depth:
                _mark_truncated()
                return
            if count >= max_entries:
                if _dir_has_children(current):
                    _mark_truncated()
                return
            try:
                children = sorted(current.iterdir(), key=lambda item: item.name)
            except OSError:
                _mark_truncated()
                return
            for child in children:
                if count >= max_entries:
                    _mark_truncated()
                    return
                child_rel = f"{rel}/{child.name}" if rel else child.name
                meta = _stat_meta(child)
                entries[child_rel] = meta
                count += 1
                if not _should_descend(child, meta):
                    continue
                if depth >= max_depth:
                    if _dir_has_children(child):
                        _mark_truncated()
                    continue
                _walk(child, child_rel, depth + 1, stack)
        finally:
            stack.discard(ident)

    root_meta = _stat_meta(root)
    can_walk = False
    if root_meta.get("exists"):
        if root_meta.get("is_symlink"):
            can_walk = _is_dir_follow(root) and _resolved_under_home(root, real_home) is not None
        else:
            can_walk = bool(root_meta.get("is_dir"))
    if can_walk:
        _walk(root, "", 1, set())
    return entries, truncated


_CLI_TO_HOME_ENV_VARS: dict[str, tuple[str, ...]] = {
    "codex": ("CODEX_HOME",),
    "claude": ("CLAUDE_CONFIG_DIR",),
    "cursor-agent": ("CURSOR_CONFIG_DIR",),
    "grok": ("GROK_HOME",),
    "omp": ("OMP_HOME", "OMP_CODING_AGENT_DIR"),
    "agy": ("GEMINI_HOME",),
}


def _protected_home_env_vars(*, hflow_home: Path | None = None) -> list[str]:
    env_vars = list(_CLI_HOME_ENV_VARS)
    try:
        manifests = executor_manifest.load_executor_manifests(hflow_home=hflow_home)
    except Exception:
        manifests = {}
    for manifest in manifests.values():
        he = str(getattr(getattr(manifest, "isolation", None), "home_env", "") or "").strip()
        if he and "\x00" not in he and he.upper() != "HOME" and he not in env_vars:
            env_vars.append(he)
    return env_vars


def _snapshot_env_cli_path(env_var: str, raw_val: str) -> dict[str, Any]:
    if "\x00" in raw_val:
        return {
            "cli": "",
            "env_var": env_var,
            "cli_home": "",
            "cli_home_meta": {"exists": False},
            "entries": {},
            "extra": {},
            "truncated": True,
        }
    env_path = Path(raw_val).expanduser()
    entries, truncated = _collect_tree_meta(env_path, real_home=env_path)
    return {
        "cli": "",
        "env_var": env_var,
        "cli_home": str(env_path),
        "cli_home_meta": _stat_meta(env_path),
        "entries": entries,
        "extra": {},
        "truncated": bool(truncated),
    }


def _snapshot_single_cli_home(
    cli: str,
    home: Path,
    *,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, Any]:
    norm = _canonical_cli(cli)
    cli_home = _host_cli_home_path(cli, home)
    entries, truncated = _collect_tree_meta(cli_home, real_home=home)
    extra: dict[str, Any] = {}
    if norm == "claude":
        extra[".claude.json"] = _stat_meta(home / ".claude.json")
    src_env = os.environ if base_env is None else base_env
    resolved_hf = _resolved_hflow_home(hflow_home, base_env=base_env)
    env_vars = list(_CLI_TO_HOME_ENV_VARS.get(norm, ()))
    try:
        spec = executor_manifest.get_isolation_spec(norm or cli, hflow_home=resolved_hf)
    except Exception:
        spec = None
    if spec is not None and spec.home_env and spec.home_env.upper() != "HOME":
        if spec.home_env not in env_vars:
            env_vars.append(spec.home_env)
    for var in env_vars:
        raw_val = _env_cli_home_path(src_env, var)
        if not raw_val:
            continue
        env_snap = _snapshot_env_cli_path(var, raw_val)
        extra[f"env:{var}"] = env_snap
        if env_snap.get("truncated"):
            truncated = True
    return {
        "cli": norm,
        "cli_home": str(cli_home),
        "cli_home_meta": _stat_meta(cli_home),
        "entries": entries,
        "extra": extra,
        "truncated": bool(truncated),
    }


def _snapshot_all_host_cli_homes_meta(
    home: Path,
    *,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, Any]:
    resolved_hf = _resolved_hflow_home(hflow_home, base_env=base_env)
    homes: dict[str, Any] = {}
    truncated = False
    for name in _PROTECTED_CLI_NAMES:
        snap = _snapshot_single_cli_home(name, home, base_env=base_env, hflow_home=resolved_hf)
        homes[name] = snap
        if snap.get("truncated"):
            truncated = True
    src_env = os.environ if base_env is None else base_env
    for var in _protected_home_env_vars(hflow_home=resolved_hf):
        raw_val = _env_cli_home_path(src_env, var)
        if not raw_val:
            continue
        env_snap = _snapshot_env_cli_path(var, raw_val)
        homes[f"env:{var}"] = env_snap
        if env_snap.get("truncated"):
            truncated = True
    return {
        "cli": "",
        "scope": "all",
        "homes": homes,
        "truncated": bool(truncated),
        "extra": {".claude.json": _stat_meta(home / ".claude.json")},
    }


def snapshot_host_cli_home_meta(
    cli: str | None = None,
    *,
    real_home: Path | None = None,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, Any]:
    """Collect host CLI-home metadata only (existence, mtime_ns, ino, size). Never reads credentials."""
    home = Path(real_home).expanduser() if real_home is not None else Path.home()
    if cli is None or str(cli).strip() == "":
        return _snapshot_all_host_cli_homes_meta(home, base_env=base_env, hflow_home=hflow_home)
    return _snapshot_single_cli_home(cli, home, base_env=base_env, hflow_home=hflow_home)


def snapshot_all_host_cli_homes_meta(
    *,
    real_home: Path | None = None,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, Any]:
    """Snapshot all protected host CLI homes (including env-overridden homes like CODEX_HOME)."""
    return snapshot_host_cli_home_meta(None, real_home=real_home, base_env=base_env, hflow_home=hflow_home)


def _resolved_path(path: Path) -> Path:
    try:
        return Path(path).expanduser().resolve()
    except OSError:
        return Path(path).expanduser()


def _path_is_same_or_inside(target: Path, protected: Path) -> bool:
    """Return True if ``target`` equals or lies beneath ``protected`` (case-insensitive safe on macOS)."""
    if target == protected:
        return True
    try:
        target.relative_to(protected)
        return True
    except ValueError:
        pass
    if protected.exists():
        for cand in (target, *target.parents):
            if cand.exists():
                try:
                    if os.path.samefile(cand, protected):
                        return True
                except OSError:
                    pass
    if sys.platform == "darwin":
        t_parts = tuple(part.lower() for part in target.parts)
        p_parts = tuple(part.lower() for part in protected.parts)
        if p_parts and len(t_parts) >= len(p_parts) and t_parts[:len(p_parts)] == p_parts:
            return True
    return False


def path_inside_protected_cli_home(
    path: Path,
    *,
    real_home: Path | None = None,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> bool:
    """Return True if path is inside a protected host coding-CLI home directory."""
    target = _resolved_path(Path(path))
    home = _resolved_path(Path(real_home) if real_home is not None else Path.home())
    protected_roots: list[Path] = [_resolved_path(home / marker) for marker in _PROTECTED_CLI_HOME_MARKERS]
    src_env = os.environ if base_env is None else base_env
    resolved_hf = _resolved_hflow_home(hflow_home, base_env=base_env)
    for var in _protected_home_env_vars(hflow_home=resolved_hf):
        raw_val = _env_cli_home_path(src_env, var)
        if not raw_val or "\x00" in raw_val:
            continue
        try:
            protected_roots.append(_resolved_path(Path(raw_val)))
        except (OSError, ValueError):
            continue
    return any(_path_is_same_or_inside(target, protected) for protected in protected_roots)


def _resolved_hflow_home(
    hflow_home: Path | None,
    *,
    base_env: Mapping[str, str] | None = None,
) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser()
    src_env = os.environ if base_env is None else base_env
    env_home = _env_nonblank_path(src_env, "HFLOW_HOME")
    if env_home:
        return Path(env_home).expanduser()
    return Path.home() / ".herdr" / "hflow"


def _sbpl_quote(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def build_sandbox_exec_profile(
    probe_root: Path,
    *,
    allow_network: bool = False,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> str:
    root = Path(probe_root).expanduser().resolve()
    real_home = Path.home().expanduser().resolve()
    lines = [
        "(version 1)",
        "(allow default)",
        f'(deny file-write* (subpath "{_sbpl_quote(str(real_home))}"))',
        f'(deny file-write* (literal "{_sbpl_quote(str(real_home))}"))',
    ]
    denied_paths: set[str] = {str(real_home)}
    for marker in _HOST_CLI_HOME_DIRNAMES.values():
        host_cli = real_home / marker
        denied_paths.add(str(host_cli))
        lines.append(f'(deny file-write* (subpath "{_sbpl_quote(str(host_cli))}"))')
    src_env = os.environ if base_env is None else base_env
    resolved_hf = _resolved_hflow_home(hflow_home, base_env=base_env)
    for var in _protected_home_env_vars(hflow_home=resolved_hf):
        raw_val = _env_cli_home_path(src_env, var)
        if not raw_val or "\x00" in raw_val:
            continue
        try:
            ext_path = Path(raw_val).expanduser().resolve()
        except (OSError, ValueError):
            continue
        ext_str = str(ext_path)
        if ext_str in denied_paths:
            continue
        if _path_is_same_or_inside(ext_path, root):
            continue
        denied_paths.add(ext_str)
        lines.append(f'(deny file-write* (subpath "{_sbpl_quote(ext_str)}"))')
        lines.append(f'(deny file-write* (literal "{_sbpl_quote(ext_str)}"))')
    claude_json = real_home / ".claude.json"
    lines.append(f'(deny file-write* (literal "{_sbpl_quote(str(claude_json))}"))')
    lines.append(f'(allow file-write* (subpath "{_sbpl_quote(str(root))}"))')
    lines.append(f'(allow file-write* (literal "{_sbpl_quote(str(root))}"))')
    if not allow_network:
        lines.append("(deny network*)")
    return "\n".join(lines) + "\n"


def _is_all_homes_snapshot(snapshot: Mapping[str, Any]) -> bool:
    return snapshot.get("scope") == "all" or isinstance(snapshot.get("homes"), Mapping)


def _snapshot_truncated(snapshot: Mapping[str, Any] | None) -> bool:
    if not isinstance(snapshot, Mapping):
        return False
    if bool(snapshot.get("truncated")):
        return True
    homes = snapshot.get("homes")
    if isinstance(homes, Mapping):
        for nested in homes.values():
            if isinstance(nested, Mapping) and _snapshot_truncated(nested):
                return True
    extra = snapshot.get("extra")
    if isinstance(extra, Mapping):
        for nested in extra.values():
            if isinstance(nested, Mapping) and _snapshot_truncated(nested):
                return True
    return False


def _host_meta_untouched(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    if _is_all_homes_snapshot(before) or _is_all_homes_snapshot(after):
        return before.get("homes") == after.get("homes") and before.get("extra") == after.get("extra")
    return (
        before.get("cli_home_meta") == after.get("cli_home_meta")
        and before.get("entries") == after.get("entries")
        and before.get("extra") == after.get("extra")
    )


def compare_host_cli_home_meta(before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, Any]:
    """Compare host CLI-home snapshots. Truncation never counts as untouched/verified."""
    truncated = _snapshot_truncated(before) or _snapshot_truncated(after)
    if truncated:
        return {"host_untouched": False, "verified": False, "truncated": True}
    unchanged = _host_meta_untouched(before, after)
    return {
        "host_untouched": bool(unchanged),
        "verified": True,
        "truncated": False,
    }


def host_cli_home_untouched(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    """Compare two host CLI-home snapshots. True only when metadata is unchanged."""
    return bool(compare_host_cli_home_meta(before, after)["host_untouched"])


def _stream_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value or "")


def _extract_assistant(stdout: str, stderr: str, cli: str, *, nonce: str = "") -> tuple[str, bool]:
    from . import selftest

    prompt = f"Reply with exactly the token: {nonce}" if nonce else ""
    return selftest.extract_assistant_smoke_text(stdout, stderr, cli=cli, prompt=prompt)


def _assistant_matches_nonce(assistant_text: str, nonce: str) -> bool:
    stripped = (assistant_text or "").strip()
    if stripped == nonce:
        return True
    lines = [line.strip() for line in (assistant_text or "").splitlines() if line.strip()]
    return len(lines) == 1 and lines[0] == nonce


def _nonce_ok(nonce: str, assistant_text: str, parsed_ok: bool, raw: str) -> tuple[bool, str]:
    if not nonce:
        return True, ""
    if parsed_ok and _assistant_matches_nonce(assistant_text, nonce):
        return True, ""
    if nonce in (raw or "") and not _assistant_matches_nonce(assistant_text, nonce):
        return False, "smoke_echo_only"
    return False, "nonce_missing"


def run_shadow_probe(
    cli: str,
    cmd: Sequence[str],
    *,
    model_id: str = "",
    nonce: str = "",
    timeout_secs: float = 30.0,
    use_sandbox_exec: bool = True,
    allow_network: bool = False,
    hflow_home: Path | None = None,
    base_env: Mapping[str, str] | None = None,
    run_cmd: Any | None = None,
) -> ShadowProbeResult:
    argv = [str(part) for part in cmd]
    probe_id = secrets.token_hex(8)
    resolved_home = _resolved_hflow_home(hflow_home, base_env=base_env)
    probe_root = sandbox_base_dir(resolved_home) / probe_id
    if (
        path_inside_protected_cli_home(resolved_home, base_env=base_env, hflow_home=resolved_home)
        or path_inside_protected_cli_home(sandbox_base_dir(resolved_home), base_env=base_env, hflow_home=resolved_home)
        or path_inside_protected_cli_home(probe_root, base_env=base_env, hflow_home=resolved_home)
    ):
        return ShadowProbeResult(
            ok=False,
            cli=cli,
            model_id=model_id,
            sandbox_mode="shadow",
            probe_root=str(probe_root),
            host_untouched=True,
            sandbox_exec_used=False,
            reason="protected_host_cli_home",
            details={"hflow_home": str(resolved_home), "probe_root": str(probe_root)},
        )
    probe_root.mkdir(parents=True, exist_ok=True)
    details: dict[str, Any] = {}
    try:
        shadow_env = build_shadow_env(cli, probe_root, base_env=base_env, hflow_home=hflow_home)

        sandbox_exec_used = False
        wrapped = list(argv)
        profile = ""
        if use_sandbox_exec:
            wrapped, sandbox_exec_used, profile = _call_with_optional_kwargs(
                wrap_sandbox_exec_cmd,
                argv,
                probe_root,
                allow_network=allow_network,
                base_env=base_env,
                hflow_home=resolved_home,
            )

        kernel_enforced = bool(sandbox_exec_used and (run_cmd is None or run_cmd is subprocess.run))
        snap_kwargs: dict[str, Any] = {"hflow_home": resolved_home}
        if base_env is not None:
            snap_kwargs["base_env"] = base_env
        before: dict[str, Any] = (
            {"scope": "all", "verification": "sandbox_exec_kernel", "truncated": False}
            if kernel_enforced
            else _call_with_optional_kwargs(snapshot_host_cli_home_meta, None, **snap_kwargs)
        )

        runner = run_cmd or subprocess.run
        stdout = ""
        stderr = ""
        returncode: int | None = None
        reason = ""
        probe_error_reason = ""
        probe_error_detail = ""
        try:
            proc = runner(
                wrapped,
                cwd=str(probe_root),
                env=shadow_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=timeout_secs,
                check=False,
            )
            stdout = _stream_text(getattr(proc, "stdout", ""))
            stderr = _stream_text(getattr(proc, "stderr", ""))
            raw_rc = getattr(proc, "returncode", None)
            returncode = int(raw_rc) if raw_rc is not None else None
        except subprocess.TimeoutExpired as exc:
            stdout = _stream_text(getattr(exc, "stdout", ""))
            stderr = _stream_text(getattr(exc, "stderr", ""))
            reason = "timeout"
            probe_error_reason = reason
            probe_error_detail = str(exc)
            returncode = None
        except OSError as exc:
            reason = f"os_error:{exc.__class__.__name__}"
            probe_error_reason = reason
            probe_error_detail = f"{exc.__class__.__name__}: {exc}"
            returncode = None
        except (UnicodeError, ValueError) as exc:
            reason = f"probe_error:{exc.__class__.__name__}"
            probe_error_reason = reason
            probe_error_detail = f"{exc.__class__.__name__}: {exc}"
            returncode = None

        assistant_text = ""
        parsed_ok = False
        if nonce or stdout or stderr:
            assistant_text, parsed_ok = _extract_assistant(stdout, stderr, cli, nonce=nonce)

        if kernel_enforced:
            after = dict(before)
            comparison = {"host_untouched": True, "verified": True, "truncated": False}
        else:
            after = _call_with_optional_kwargs(snapshot_host_cli_home_meta, None, **snap_kwargs)
            comparison = compare_host_cli_home_meta(before, after)
        host_untouched = bool(comparison["host_untouched"])
        raw = f"{stdout}\n{stderr}"
        nonce_pass, nonce_reason = _nonce_ok(nonce, assistant_text, parsed_ok, raw)

        ok = (
            reason == ""
            and returncode == 0
            and host_untouched
            and nonce_pass
        )
        if not host_untouched:
            ok = False
            if comparison.get("truncated") and _host_meta_untouched(before, after):
                reason = "host_cli_home_truncated"
            else:
                reason = "host_cli_home_mutated"
        elif not ok and not reason:
            if not nonce_pass:
                reason = nonce_reason or "nonce_missing"
            elif returncode not in (0, None):
                reason = f"exit_{returncode}"
            else:
                reason = "probe_failed"

        details = {
            "stdout": stdout,
            "stderr": stderr,
            "cmd": list(wrapped),
            "original_cmd": list(argv),
            "parsed_ok": parsed_ok,
            "allow_network": bool(allow_network),
            "sandbox_exec_used": sandbox_exec_used,
            "host_verification": "sandbox_exec_kernel" if kernel_enforced else "tree_snapshot",
            "host_meta_before": before,
            "host_meta_after": after,
        }
        if profile:
            details["sandbox_profile"] = profile
        if probe_error_reason:
            details["probe_error_reason"] = probe_error_reason
        if probe_error_detail:
            details["error"] = probe_error_detail
    finally:
        try:
            shutil.rmtree(probe_root, ignore_errors=True)
        except OSError:
            details["probe_root_cleanup"] = "failed"

    return ShadowProbeResult(
        ok=ok,
        cli=cli,
        model_id=model_id,
        sandbox_mode="shadow",
        probe_root=str(probe_root),
        returncode=returncode,
        assistant_text=assistant_text,
        host_untouched=host_untouched,
        sandbox_exec_used=sandbox_exec_used,
        reason=reason,
        details=details,
    )
