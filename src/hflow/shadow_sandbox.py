"""macOS shadow-home sandbox for safe, non-mutating CLI capability & model probes.

Isolates HOME, XDG_*, TMPDIR, and CLI-specific config env vars under
$HFLOW_HOME/sandbox/<probe_id>/, injects anti-autoupdate env flags, optionally
wraps execution with macOS sandbox-exec, and verifies zero writes to host CLI homes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
from typing import Any, Mapping, Sequence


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
    return False


def build_shadow_env(
    cli: str,
    probe_root: Path,
    *,
    base_env: Mapping[str, str] | None = None,
    hflow_home: Path | None = None,
) -> dict[str, str]:
    env = dict(base_env or os.environ)
    root_str = str(probe_root)
    env["HOME"] = root_str
    env["TMPDIR"] = str(probe_root / "tmp")
    env["XDG_CONFIG_HOME"] = str(probe_root / "xdg" / "config")
    env["XDG_DATA_HOME"] = str(probe_root / "xdg" / "data")
    env["XDG_STATE_HOME"] = str(probe_root / "xdg" / "state")
    env["XDG_CACHE_HOME"] = str(probe_root / "xdg" / "cache")
    return env


def snapshot_host_cli_home_meta(cli: str, *, real_home: Path | None = None) -> dict[str, Any]:
    return {}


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
    return ShadowProbeResult(
        ok=False,
        cli=cli,
        model_id=model_id,
        reason="stub",
    )
