"""Optional cross-platform completion sound notification (default: cow-mooing).

Pure Python 3.10+ standard library only. Fire-and-forget: playback errors are
swallowed and never fail the parent hflow command.
"""

from __future__ import annotations

import base64
import errno
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import time
import zlib
from contextlib import contextmanager
from importlib import import_module
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping

from . import contracts

BUILTIN_SOUND_ASSETS: dict[str, str] = {
    "cow-mooing": "assets/cow-mooing.wav",
}
SUCCESS_TERMINAL_STATUSES: frozenset[str] = frozenset({"completed", "delivered", "awaiting_closeout"})
FAILURE_TERMINAL_STATUSES: frozenset[str] = frozenset({"failed", "error", "aborted", "cancelled"})
MANUAL_TRIGGER = "manual"
TRIGGER_SUCCESS_STATUSES: dict[str, frozenset[str]] = {
    "deliver": frozenset({"delivered"}),
    "closeout": frozenset({"completed"}),
    "run": frozenset({"completed", "delivered", "awaiting_closeout"}),
    "audit": frozenset({"completed"}),
    "v1_batch": frozenset({"completed"}),
    MANUAL_TRIGGER: frozenset({"completed"}),
}
DEFAULT_COOLDOWN_SECS = 3.0

_TRUTHY = frozenset({"1", "true", "yes", "on"})
_SILENT_ENV = (
    (contracts.ENV_HFLOW_WORKER, "worker"),
    (contracts.ENV_HFLOW_SELFTEST, "selftest"),
    ("CI", "ci"),
    ("GITHUB_ACTIONS", "ci"),
)
# PowerShell accepts smart single quotes as delimiters too.
_POWERSHELL_QUOTES = str.maketrans({quote: quote * 2 for quote in "'\u2018\u2019\u201a\u201b"})


def _resolve_trigger(origin: str = "", formation: str = "", trigger: str = "") -> str:
    explicit = str(trigger or "").strip().lower()
    if explicit:
        return explicit
    orig = str(origin or "").strip().lower()
    if orig in ("deliver", "closeout", "v1_batch"):
        return orig
    if orig == "run":
        return "audit" if str(formation or "").strip().lower() == "audit" else "run"
    if orig in ("cli_play", "sound_test", MANUAL_TRIGGER):
        return MANUAL_TRIGGER
    return orig


def _suppression_reason(
    terminal_status: str,
    origin: str,
    dry_run: bool,
    force: bool,
    settings: Mapping[str, Any],
    environ: Mapping[str, str],
    *,
    formation: str = "",
    trigger: str = "",
) -> str:
    if origin == "dry_run" or (dry_run and not force):
        return "dry_run"
    if force:
        return ""
    for key, reason in _SILENT_ENV:
        if environ.get(key, "").strip().lower() in _TRUTHY:
            return reason
    if not settings["enabled"]:
        return "disabled"
    resolved_trigger = _resolve_trigger(origin, formation, trigger)
    if resolved_trigger != MANUAL_TRIGGER:
        enabled_triggers = settings.get("triggers")
        if not isinstance(enabled_triggers, (list, tuple, set, frozenset)):
            enabled_triggers = contracts.DEFAULT_SOUND_TRIGGERS
        if resolved_trigger not in enabled_triggers:
            return "trigger_not_enabled"
    status = terminal_status.lower()
    allowed_success = TRIGGER_SUCCESS_STATUSES.get(resolved_trigger, SUCCESS_TERMINAL_STATUSES)
    if status in allowed_success:
        return ""
    if settings["on_failure"] and status in FAILURE_TERMINAL_STATUSES:
        return ""
    return "status_not_enabled"


def should_suppress_sound(
    *,
    terminal_status: str = "",
    origin: str = "",
    formation: str = "",
    trigger: str = "",
    dry_run: bool = False,
    force: bool = False,
    config: dict[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, str]:
    """Return ``(suppressed, reason)`` for a completion sound trigger."""
    environ = os.environ if env is None else env
    settings = contracts.sound_config(config=config, env=environ)
    reason = _suppression_reason(
        terminal_status, origin, dry_run, force, settings, environ,
        formation=formation, trigger=trigger,
    )
    return bool(reason), reason


def _cache_dir(home: Path | None) -> Path:
    return (home or contracts.hflow_home()) / "cache" / "sounds"


def _atomic_write(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".sound-", delete=False) as out:
            temporary = Path(out.name)
            out.write(content)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def resolve_sound_path(
    sound_name: str = "cow-mooing",
    custom_file: str = "",
    *,
    home: Path | None = None,
) -> Path | None:
    """Resolve custom audio file or materialize bundled built-in sound asset."""
    if custom_file:
        try:
            path = Path(custom_file).expanduser()
            return path if path.is_file() else None
        except (OSError, RuntimeError, ValueError):
            return None

    rel_path = BUILTIN_SOUND_ASSETS.get(sound_name)
    if rel_path is None:
        return None
    package = import_module("hflow")
    try:
        if not hasattr(package, "HFLOW_BUNDLED_ASSETS"):
            path = Path(__file__).resolve().parent / rel_path
            return path if path.is_file() else None
        assets = package.HFLOW_BUNDLED_ASSETS
        if not isinstance(assets, Mapping):
            return None
        content = zlib.decompress(base64.b64decode(assets[rel_path]))
        if not content:
            return None
        digest = hashlib.sha256(content).hexdigest()
        manifest = getattr(package, "HFLOW_BUILD_MANIFEST", {})
        if not isinstance(manifest, Mapping):
            return None
        hashes = manifest.get("assets", {})
        if not isinstance(hashes, Mapping) or (rel_path in hashes and hashes[rel_path] != digest):
            return None
        path = _cache_dir(home) / Path(rel_path).name
        if path.is_file() and path.stat().st_size == len(content):
            if hashlib.sha256(path.read_bytes()).hexdigest() == digest:
                return path
        _atomic_write(path, content)
    except (OSError, KeyError, RuntimeError, TypeError, ValueError, zlib.error):
        return None
    return path


def _is_wsl() -> bool:
    try:
        version = Path("/proc/version").read_text(encoding="utf-8", errors="replace").lower()
    except OSError:
        return False
    return "microsoft" in version or "wsl" in version


def _wsl_windows_path(path: str) -> str:
    try:
        converted = subprocess.run(
            ["wslpath", "-w", path], stdin=subprocess.DEVNULL,
            capture_output=True, text=True, check=True, timeout=1,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return path
    return converted.stdout.rstrip("\r\n") or path


def build_playback_command(
    audio_path: Path,
    *,
    platform_name: str | None = None,
    is_wsl: bool | None = None,
    which_fn: Callable[[str], str | None] | None = None,
) -> tuple[list[str] | None, str]:
    """Return ``(argv, player_name)`` for the current OS, or ``(None, reason)``."""
    platform = sys.platform if platform_name is None else platform_name
    which = shutil.which if which_fn is None else which_fn
    path = str(audio_path)
    if platform == "darwin":
        return (["afplay", path], "afplay") if which("afplay") else (None, "no_audio_player")
    if platform == "linux":
        wsl = _is_wsl() if is_wsl is None else is_wsl
        if not wsl:
            for player in ("paplay", "pw-play", "aplay"):
                if which(player):
                    return [player, path], player
            return None, "no_audio_player"
    elif platform != "win32":
        return None, "unsupported_platform"

    if not which("powershell.exe"):
        return None, "no_audio_player"
    if platform == "linux":
        path = _wsl_windows_path(path)
    escaped = path.translate(_POWERSHELL_QUOTES)
    return [
        "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
        f"(New-Object Media.SoundPlayer '{escaped}').PlaySync()",
    ], "powershell.exe"


@contextmanager
def _cooldown_lock(stamp: Path) -> Iterator[bool]:
    stamp.parent.mkdir(parents=True, exist_ok=True)
    # Keep the lock on a stable file while atomically replacing the timestamp.
    with stamp.with_suffix(".lock").open("ab") as lock:
        try:
            if os.name == "nt":
                import msvcrt

                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                raise
            yield False
        else:
            yield True


def _in_cooldown(stamp: Path, cooldown_secs: float) -> bool:
    try:
        last_played = float(stamp.read_text(encoding="ascii"))
    except (FileNotFoundError, ValueError):
        return False
    return 0 <= time.time() - last_played < cooldown_secs


def maybe_play_completion_sound(
    *,
    terminal_status: str = "",
    run_id: str = "",
    batch_id: str = "",
    delivery_id: str = "",
    origin: str = "",
    formation: str = "",
    trigger: str = "",
    dry_run: bool = False,
    force: bool = False,
    cooldown_secs: float = DEFAULT_COOLDOWN_SECS,
    config: dict[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
    home: Path | None = None,
    popen_fn: Callable[..., Any] | None = None,
    which_fn: Callable[[str], str | None] | None = None,
    stderr_fn: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Best-effort fire-and-forget sound notification on task completion."""
    resolved_trigger = _resolve_trigger(origin, formation, trigger)
    result = {"played": False, "reason": "", "sound": "", "player": "", "path": "", "trigger": resolved_trigger}
    try:
        environ = os.environ if env is None else env
        settings = contracts.sound_config(config=config, env=environ)
        result["sound"] = settings["sound"]
        reason = _suppression_reason(
            terminal_status, origin, dry_run, force, settings, environ,
            formation=formation, trigger=trigger,
        )
        if reason:
            result["reason"] = reason
            return result
        path = resolve_sound_path(settings["sound"], settings["custom_file"], home=home)
        if path is None:
            result["reason"] = "sound_not_found"
            return result
        result["path"] = str(path)
        command, player = build_playback_command(path, which_fn=which_fn)
        if command is None:
            result["reason"] = player
            return result
        result["player"] = player
        popen = subprocess.Popen if popen_fn is None else popen_fn
        options = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
            "start_new_session": True,
        }
        if sys.platform == "win32":
            options["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)

        stamp = _cache_dir(home) / ".last_played" if not force and cooldown_secs > 0 else None
        if stamp is None:
            popen(command, **options)
            result.update(played=True, reason="played")
            return result

        with _cooldown_lock(stamp) as acquired:
            if not acquired or _in_cooldown(stamp, cooldown_secs):
                result["reason"] = "cooldown"
                return result
            popen(command, **options)
            result.update(played=True, reason="played")
            _atomic_write(stamp, str(time.time()).encode("ascii"))
    except Exception as exc:
        if not result["played"]:
            result["reason"] = "playback_error"
        if stderr_fn is not None:
            try:
                stderr_fn(f"Completion sound notification error ({exc})")
            except Exception:
                pass
    return result


def play_sound_test(
    *,
    sound_name: str | None = None,
    custom_file: str | None = None,
    config: dict[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
    home: Path | None = None,
    popen_fn: Callable[..., Any] | None = None,
    which_fn: Callable[[str], str | None] | None = None,
) -> dict[str, Any]:
    """Play the configured (or overridden) sound immediately for testing."""
    if sound_name is not None or custom_file is not None:
        environ = dict(os.environ if env is None else env)
        user_config = config if isinstance(config, dict) else contracts.load_user_config()
        settings = contracts.sound_config(config=user_config, env=environ)
        if sound_name is not None:
            settings.update(sound=sound_name, custom_file="")
        if custom_file is not None:
            settings["custom_file"] = custom_file
        config = {**user_config, "sound": settings}
        environ.pop(contracts.ENV_HFLOW_SOUND_FILE, None)
        env = environ
    return maybe_play_completion_sound(
        force=True, terminal_status="completed", origin="sound_test",
        config=config, env=env, home=home, popen_fn=popen_fn, which_fn=which_fn,
    )
