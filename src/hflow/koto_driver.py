"""Pure-stdlib Koto local loopback desktop E2E driver (contract stub for Wave 1)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .contracts import DEFAULT_KOTO_URL, ENV_HFLOW_KOTO_URL, KOTO_CONFIRM_POLICIES, normalize_koto_confirm_policy

DEFAULT_LOCK_PATH = Path("/tmp/hflow-koto-desktop.lock")
REPORT_FILENAME = "koto-report.json"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def resolve_koto_url(koto_url: str = "") -> str:
    """Resolve Koto base URL from explicit arg, ``HFLOW_KOTO_URL``, or default loopback."""
    raw = str(koto_url or "").strip() or str(os.environ.get(ENV_HFLOW_KOTO_URL) or "").strip() or DEFAULT_KOTO_URL
    return validate_koto_url(raw)


def validate_koto_url(url: str) -> str:
    """Validate Koto base URL is strictly http(s) on loopback (127.0.0.1, localhost, ::1)."""
    text = str(url or "").strip()
    if not text:
        raise ValueError("Koto URL must not be empty")
    parsed = urlparse(text)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        raise ValueError(f"Koto URL must use http or https (got {scheme or '<empty>'})")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Koto URL must not contain user credentials")
    if parsed.query or parsed.fragment:
        raise ValueError("Koto URL must not contain query or fragment")
    host = (parsed.hostname or "").strip().lower()
    if host not in _LOOPBACK_HOSTS:
        raise ValueError(f"Koto URL must target loopback (127.0.0.1, localhost, ::1); got {host!r}")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid Koto URL port: {exc}") from exc
    if port is not None and not (1 <= port <= 65535):
        raise ValueError(f"Invalid Koto URL port: {port}")
    host_fmt = f"[{host}]" if ":" in host else host
    netloc = f"{host_fmt}:{port}" if port is not None else host_fmt
    base_path = (parsed.path or "").rstrip("/")
    return f"{scheme}://{netloc}{base_path}"


def probe_koto_service(
    koto_url: str = "",
    *,
    timeout_secs: float = 5.0,
) -> dict[str, Any]:
    """Probe local Koto health and computer-use status endpoints (implemented in Wave 1)."""
    url = resolve_koto_url(koto_url)
    return {"available": False, "url": url, "reason": "not_implemented", "health": {}, "status": {}}


def is_koto_available(koto_url: str = "", *, timeout_secs: float = 5.0) -> tuple[bool, str]:
    """Return ``(available, reason_or_url)`` for local Koto computer-use service."""
    res = probe_koto_service(koto_url, timeout_secs=timeout_secs)
    return bool(res.get("available")), str(res.get("reason") or res.get("url") or "")


def build_koto_prompt(
    *,
    base_prompt: str,
    context: str = "",
    criteria: list[str] | None = None,
    target_app: str = "",
    report_url: str = "",
    report_file: str = "",
    server_log_hint: str = "",
    confirm_policy: str = "fail_closed",
) -> str:
    """Build structured Koto desktop verification prompt with JSON report protocol."""
    del context, criteria, target_app, report_url, report_file, server_log_hint, confirm_policy
    return str(base_prompt or "Perform the requested desktop verification.") + "\n"


def run_koto_capture(
    *,
    output_dir: Path,
    prompt: str = "",
    context: str = "",
    criteria: list[str] | None = None,
    koto_url: str = "",
    target_app: str = "",
    max_turns: int | None = None,
    timeout_secs: int = 360,
    confirm_policy: str = "fail_closed",
    mode: str = "",
    frame_interval_secs: float = 10.0,
    poll_interval_secs: float = 1.5,
    server_log_paths: list[str] | None = None,
    server_log_command: str = "",
    work_dir: str = ".",
    lock_path: Path | None = None,
    _ops: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run local Koto computer-use desktop verification and collect evidence."""
    del (
        output_dir, prompt, context, criteria, koto_url, target_app, max_turns,
        timeout_secs, mode, frame_interval_secs, poll_interval_secs,
        server_log_paths, server_log_command, work_dir, lock_path, _ops,
    )
    policy = normalize_koto_confirm_policy(confirm_policy)
    return {
        "status": "skipped_unavailable",
        "reason": f"Koto driver stub (confirm_policy={policy})",
        "report": {},
        "report_path": "",
        "keyframe_paths": [],
        "keyframe_displays": [],
        "server_logs": [],
        "koto_logs": [],
        "koto_telemetry": {},
        "koto_snapshot": {},
        "koto_url": DEFAULT_KOTO_URL,
        "confirm_policy": policy,
        "confirm_blocked": False,
        "duration_ms": 0,
        "prompt_path": "",
    }


__all__ = [
    "DEFAULT_KOTO_URL",
    "DEFAULT_LOCK_PATH",
    "ENV_HFLOW_KOTO_URL",
    "KOTO_CONFIRM_POLICIES",
    "REPORT_FILENAME",
    "build_koto_prompt",
    "is_koto_available",
    "probe_koto_service",
    "resolve_koto_url",
    "run_koto_capture",
    "validate_koto_url",
]
