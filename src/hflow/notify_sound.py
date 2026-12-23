"""Optional cross-platform completion sound notification (default: cow-mooing).

Pure Python 3.10+ standard library only. Fire-and-forget: playback errors are
swallowed and never fail the parent hflow command.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Mapping

BUILTIN_SOUND_ASSETS: dict[str, str] = {
    "cow-mooing": "assets/cow-mooing.wav",
}
SUCCESS_TERMINAL_STATUSES: frozenset[str] = frozenset({"completed", "delivered", "awaiting_closeout"})
FAILURE_TERMINAL_STATUSES: frozenset[str] = frozenset({"failed", "error", "aborted"})
DEFAULT_COOLDOWN_SECS = 3.0


def should_suppress_sound(
    *,
    terminal_status: str = "",
    origin: str = "",
    dry_run: bool = False,
    force: bool = False,
    config: dict[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, str]:
    """Return ``(suppressed, reason)`` for a completion sound trigger."""
    raise NotImplementedError("Implemented by s1-sound-module")


def resolve_sound_path(
    sound_name: str = "cow-mooing",
    custom_file: str = "",
    *,
    home: Path | None = None,
) -> Path | None:
    """Resolve custom audio file or materialize bundled built-in sound asset."""
    raise NotImplementedError("Implemented by s1-sound-module")


def build_playback_command(
    audio_path: Path,
    *,
    platform_name: str | None = None,
    is_wsl: bool | None = None,
    which_fn: Callable[[str], str | None] | None = None,
) -> tuple[list[str] | None, str]:
    """Return ``(argv, player_name)`` for the current OS, or ``(None, reason)``."""
    raise NotImplementedError("Implemented by s1-sound-module")


def maybe_play_completion_sound(
    *,
    terminal_status: str = "",
    run_id: str = "",
    batch_id: str = "",
    delivery_id: str = "",
    origin: str = "",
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
    raise NotImplementedError("Implemented by s1-sound-module")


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
    raise NotImplementedError("Implemented by s1-sound-module")
