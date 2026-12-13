"""macOS shadow-home sandbox for safe, non-mutating CLI capability & model probes.

Isolates HOME, XDG_*, TMPDIR, and CLI-specific config env vars under
$HFLOW_HOME/sandbox/<probe_id>/, injects anti-autoupdate env flags, optionally
wraps execution with macOS sandbox-exec, and verifies zero writes to host CLI homes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import secrets
import shutil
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
_SNAPSHOT_MAX_DEPTH = 4
_SNAPSHOT_MAX_ENTRIES = 500
_PROTECTED_CLI_HOME_MARKERS = tuple(_HOST_CLI_HOME_DIRNAMES.values())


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


def sandbox_base_dir(hflow_home: Path | None = None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser() / "sandbox"
    env_home = os.environ.get("HFLOW_HOME", "").strip()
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
    if hflow_home is not None:
        env["HFLOW_HOME"] = str(Path(hflow_home).expanduser())
    else:
        env["HFLOW_HOME"] = str(layout["hflow"])

    spec = executor_manifest.get_isolation_spec(cli, hflow_home=hflow_home)
    if spec is not None:
        home_env = str(spec.home_env or "").strip()
        if home_env and home_env != "HOME":
            env[home_env] = str(layout["cli_home"])
        for key, value in dict(spec.disable_autoupdate_env or {}).items():
            if key:
                env[str(key)] = str(value)
    return env


def _canonical_cli(cli: str) -> str:
    return executor_manifest.canonical_cli_name(cli)


def _host_cli_home_path(cli: str, real_home: Path) -> Path:
    name = _canonical_cli(cli)
    marker = _HOST_CLI_HOME_DIRNAMES.get(name, f".{name}" if name else ".cli")
    return Path(real_home) / marker


def _stat_meta(path: Path) -> dict[str, Any]:
    try:
        st = path.stat()
    except OSError:
        return {"exists": False, "mtime_ns": None, "ino": None, "size": None, "is_dir": False}
    return {
        "exists": True,
        "mtime_ns": int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1_000_000_000))),
        "ino": int(st.st_ino),
        "size": int(st.st_size),
        "is_dir": path.is_dir(),
    }


def _collect_tree_meta(
    root: Path,
    *,
    max_depth: int = _SNAPSHOT_MAX_DEPTH,
    max_entries: int = _SNAPSHOT_MAX_ENTRIES,
) -> dict[str, Any]:
    """Walk a directory tree and record metadata only. Never reads file contents."""
    entries: dict[str, Any] = {}
    count = 0

    def _walk(current: Path, rel: str, depth: int) -> None:
        nonlocal count
        if count >= max_entries or depth > max_depth:
            return
        try:
            children = sorted(current.iterdir(), key=lambda item: item.name)
        except OSError:
            return
        for child in children:
            if count >= max_entries:
                return
            child_rel = f"{rel}/{child.name}" if rel else child.name
            entries[child_rel] = _stat_meta(child)
            count += 1
            try:
                is_dir = child.is_dir() and not child.is_symlink()
            except OSError:
                is_dir = False
            if is_dir and depth < max_depth:
                _walk(child, child_rel, depth + 1)

    try:
        if root.is_dir() and not root.is_symlink():
            _walk(root, "", 1)
    except OSError:
        return entries
    return entries


def snapshot_host_cli_home_meta(cli: str, *, real_home: Path | None = None) -> dict[str, Any]:
    """Collect host CLI-home metadata only (existence, mtime_ns, ino, size). Never reads credentials."""
    home = Path(real_home).expanduser() if real_home is not None else Path.home()
    cli_home = _host_cli_home_path(cli, home)
    snapshot: dict[str, Any] = {
        "cli": _canonical_cli(cli),
        "cli_home": str(cli_home),
        "cli_home_meta": _stat_meta(cli_home),
        "entries": {},
        "extra": {},
    }
    if cli_home.is_dir():
        snapshot["entries"] = _collect_tree_meta(cli_home)

    extra_files: list[Path] = []
    if _canonical_cli(cli) == "claude":
        extra_files.append(home / ".claude.json")
    extra: dict[str, Any] = {}
    for path in extra_files:
        extra[path.name] = _stat_meta(path)
    snapshot["extra"] = extra
    return snapshot


def _resolved_path(path: Path) -> Path:
    try:
        return Path(path).expanduser().resolve()
    except OSError:
        return Path(path).expanduser()


def path_inside_protected_cli_home(path: Path, *, real_home: Path | None = None) -> bool:
    """Return True if path is inside a protected host coding-CLI home directory."""
    target = _resolved_path(Path(path))
    home = _resolved_path(Path(real_home) if real_home is not None else Path.home())
    for marker in _PROTECTED_CLI_HOME_MARKERS:
        protected = _resolved_path(home / marker)
        if target == protected:
            return True
        try:
            target.relative_to(protected)
            return True
        except ValueError:
            continue
    return False


def _resolved_hflow_home(hflow_home: Path | None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser()
    env_home = os.environ.get("HFLOW_HOME", "").strip()
    if env_home:
        return Path(env_home).expanduser()
    return Path.home() / ".herdr" / "hflow"


def _sbpl_quote(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def build_sandbox_exec_profile(probe_root: Path, *, allow_network: bool = False) -> str:
    root = Path(probe_root).expanduser().resolve()
    real_home = Path.home().expanduser().resolve()
    lines = [
        "(version 1)",
        "(allow default)",
        f'(deny file-write* (subpath "{_sbpl_quote(str(real_home))}"))',
        f'(deny file-write* (literal "{_sbpl_quote(str(real_home))}"))',
    ]
    for marker in _HOST_CLI_HOME_DIRNAMES.values():
        host_cli = real_home / marker
        lines.append(f'(deny file-write* (subpath "{_sbpl_quote(str(host_cli))}"))')
    claude_json = real_home / ".claude.json"
    lines.append(f'(deny file-write* (literal "{_sbpl_quote(str(claude_json))}"))')
    lines.append(f'(allow file-write* (subpath "{_sbpl_quote(str(root))}"))')
    lines.append(f'(allow file-write* (literal "{_sbpl_quote(str(root))}"))')
    if not allow_network:
        lines.append("(deny network*)")
    return "\n".join(lines) + "\n"


def _host_meta_untouched(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    return (
        before.get("cli_home_meta") == after.get("cli_home_meta")
        and before.get("entries") == after.get("entries")
        and before.get("extra") == after.get("extra")
    )


def host_cli_home_untouched(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    """Compare two host CLI-home snapshots. True only when metadata is unchanged."""
    return _host_meta_untouched(before, after)


def _stream_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value or "")


def _extract_assistant(stdout: str, stderr: str, cli: str) -> tuple[str, bool]:
    from . import selftest

    return selftest.extract_assistant_smoke_text(stdout, stderr, cli=cli)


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
    resolved_home = _resolved_hflow_home(hflow_home)
    probe_root = sandbox_base_dir(hflow_home) / probe_id
    if (
        path_inside_protected_cli_home(resolved_home)
        or path_inside_protected_cli_home(sandbox_base_dir(hflow_home))
        or path_inside_protected_cli_home(probe_root)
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
    before = snapshot_host_cli_home_meta(cli)
    shadow_env = build_shadow_env(cli, probe_root, base_env=base_env, hflow_home=hflow_home)

    sandbox_exec_used = False
    wrapped = list(argv)
    profile = ""
    if use_sandbox_exec and is_sandbox_exec_available():
        exe = shutil.which("sandbox-exec")
        if exe:
            profile = build_sandbox_exec_profile(probe_root, allow_network=allow_network)
            wrapped = [exe, "-p", profile, "--", *argv]
            sandbox_exec_used = True

    runner = run_cmd or subprocess.run
    stdout = ""
    stderr = ""
    returncode: int | None = None
    reason = ""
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
        returncode = None
    except OSError as exc:
        reason = f"os_error:{exc.__class__.__name__}"
        returncode = None

    assistant_text = ""
    parsed_ok = False
    if nonce or stdout or stderr:
        assistant_text, parsed_ok = _extract_assistant(stdout, stderr, cli)

    after = snapshot_host_cli_home_meta(cli)
    host_untouched = _host_meta_untouched(before, after)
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
        "host_meta_before": before,
        "host_meta_after": after,
    }
    if profile:
        details["sandbox_profile"] = profile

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
