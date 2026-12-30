"""Zero-daemon multi-machine fleet: SSH probe, tmux exec, optional bare-git branch hub.

Stdlib-only Python 3.10+. Imports ``contracts`` both as a package module and as a
flat module so the same source can be embedded into ``~/.local/bin/hflow``.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import base64
import fnmatch
import json
import os
from pathlib import Path
import posixpath
import re
import shlex
import socket
import stat
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable, Mapping, Sequence

try:
    from .contracts import (
        FleetNode,
        default_git_hub_base,
        new_id,
        resolve_machine_concurrency_limit,
        sha256_file,
    )
except ImportError:  # flat import / single-file embed
    from contracts import (
        FleetNode,
        default_git_hub_base,
        new_id,
        resolve_machine_concurrency_limit,
        sha256_file,
    )

SSH_BASE_OPTS: tuple[str, ...] = (
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=5",
    "-o",
    "StrictHostKeyChecking=accept-new",
)

DEFAULT_SKIP_PATTERNS: tuple[str, ...] = (
    "*-jump",
    "jump*",
    "bastion*",
    "*-bastion",
    "*-remote",
    "github.com",
    "gitlab.com",
    "git.*",
)

KNOWN_CLIS: tuple[str, ...] = ("codex", "claude", "agy", "grok", "omp", "cursor-agent")

_SLUG_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")
_SAFE_PIECE = re.compile(r"^[A-Za-z0-9._-]+$")
_SAFE_WSL_DISTRO = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_SAFE_HUB_BASE = re.compile(r"^~(?:/[A-Za-z0-9._-]+)+$|^/(?:[A-Za-z0-9._-]+/?)+$")
_OBJECT_ID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", re.IGNORECASE)
_ATTEMPT_REFS = "refs/hflow/attempts/"
_BUNDLE_REFS = "refs/hflow-fetched/"
_BUNDLE_HEAD = "HFLOW_BUNDLE_HEAD="
_BUNDLE_TIMEOUT_SECS = 300
_LOG_TAIL_BEGIN = "HFLOW_LOG_TAIL_BEGIN"
_LOG_EXCERPT_CHARS = 240
_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
_HUB_CONNECT_ERRORS: tuple[str, ...] = (
    "could not resolve hostname",
    "connection closed",
    "connection refused",
    "no route to host",
    "name or service not known",
    "nodename nor servname",
)
_WSL_UTILITY_DISTROS: frozenset[str] = frozenset({
    "docker-desktop",
    "docker-desktop-data",
    "rancher-desktop",
    "rancher-desktop-data",
})
_SSH_CONTROL_DISABLED: frozenset[str] = frozenset({"0", "false", "no", "off"})

_REMOTE_PATH_PREPEND = r"""export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"
_nvm_dir="${NVM_DIR:-$HOME/.nvm}"
if [ -d "$_nvm_dir/versions/node" ]; then
  _nvm_ver=$(
    for _d in "$_nvm_dir"/versions/node/*; do
      [ -d "$_d/bin" ] || continue
      basename "$_d"
    done 2>/dev/null \
    | awk '{ orig=$0; sub(/^v/, "", $0); split($0, a, "."); if (a[1] ~ /^[0-9]+$/) printf "%06d.%06d.%06d %s\n", a[1]+0, a[2]+0, a[3]+0, orig }' \
    | LC_ALL=C sort | tail -n 1 | awk '{print $2}'
  )
  if [ -n "$_nvm_ver" ] && [ -d "$_nvm_dir/versions/node/$_nvm_ver/bin" ]; then
    export PATH="$_nvm_dir/versions/node/$_nvm_ver/bin:$PATH"
  fi
fi
"""

RunCmd = Callable[..., Any]

_PROBE_TEMPLATE = "set +e\n" + _REMOTE_PATH_PREPEND + r"""os=$(uname -s 2>/dev/null || echo unknown)
printf '%s\n' "OS=$os"
arch=$(uname -m 2>/dev/null || echo unknown)
printf '%s\n' "ARCH=$arch"
if [ "$os" = "Darwin" ]; then
  printf '%s\n' "NCPU=$(sysctl -n hw.ncpu 2>/dev/null)"
  printf '%s\n' "LOAD1=$(sysctl -n vm.loadavg 2>/dev/null | awk '{gsub(/[{}]/, "", $0); print $1}')"
  pages=$(vm_stat 2>/dev/null | awk '/Pages (free|inactive|speculative):/ {gsub(/\./, "", $NF); sum += $NF} END {if (sum > 0) print sum}')
  psize=$(sysctl -n hw.pagesize 2>/dev/null || echo 4096)
  if [ -n "$pages" ] && [ -n "$psize" ]; then
    printf '%s\n' "MEM_MB=$((pages * psize / 1024 / 1024))"
  fi
else
  printf '%s\n' "NCPU=$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null)"
  printf '%s\n' "LOAD1=$(awk '{print $1}' /proc/loadavg 2>/dev/null)"
  printf '%s\n' "MEM_MB=$(awk '/MemAvailable:/ {printf "%d", $2/1024}' /proc/meminfo 2>/dev/null)"
fi
disk_mb=$(df -Pm / 2>/dev/null | awk 'NR==2 {print $(NF-2)}')
[ -n "$disk_mb" ] && printf '%s\n' "DISK_MB=$disk_mb"
if command -v python3 >/dev/null 2>&1; then
  if py3_out=$(python3 --version 2>&1); then
    py3_ver=$(printf '%s\n' "$py3_out" | awk 'NR==1 && $1 == "Python" && $2 ~ /^[0-9]/ {print $2}')
    [ -n "$py3_ver" ] && printf '%s\n' "PY3=$py3_ver"
  fi
fi
if command -v node >/dev/null 2>&1; then
  if node_out=$(node -v 2>/dev/null); then
    node_ver=$(printf '%s\n' "$node_out" | awk 'NR==1 && $1 ~ /^v?[0-9]/ {print $1}')
    [ -n "$node_ver" ] && printf '%s\n' "NODE=$node_ver"
  fi
fi
if command -v docker >/dev/null 2>&1; then printf '%s\n' "DOCKER=yes"; else printf '%s\n' "DOCKER=no"; fi
pw=no
if command -v playwright >/dev/null 2>&1 \
  || [ -d "$HOME/.hflow-tools/pw/node_modules/playwright" ] \
  || [ -d "$HOME/.hflow-tools/pw/node_modules/playwright-core" ] \
  || [ -d "$HOME/.hflow-tools/pw" ] \
  || [ -d "$HOME/.cache/ms-playwright" ] \
  || [ -d "$HOME/Library/Caches/ms-playwright" ] \
  || [ -d "node_modules/playwright" ] \
  || [ -d "node_modules/playwright-core" ]; then
  pw=yes
fi
printf '%s\n' "PLAYWRIGHT=$pw"
if command -v xvfb-run >/dev/null 2>&1 || command -v Xvfb >/dev/null 2>&1; then
  printf '%s\n' "XVFB=yes"
else
  printf '%s\n' "XVFB=no"
fi
if command -v ffmpeg >/dev/null 2>&1; then printf '%s\n' "FFMPEG=yes"; else printf '%s\n' "FFMPEG=no"; fi
if [ "$os" = "Darwin" ] || [ -n "${DISPLAY:-}" ] || [ -n "${WAYLAND_DISPLAY:-}" ]; then
  printf '%s\n' "GUI=yes"
else
  printf '%s\n' "GUI=no"
fi
if command -v hc >/dev/null 2>&1; then printf '%s\n' "HC=yes"; else printf '%s\n' "HC=no"; fi
if command -v nvidia-smi >/dev/null 2>&1; then
  nvidia-smi --query-gpu=name,utilization.gpu,memory.free --format=csv,noheader,nounits 2>/dev/null \
    | while IFS= read -r line; do
        [ -n "$line" ] && printf '%s\n' "GPU=$line"
      done
fi
for c in __CLIS__; do
  if command -v "$c" >/dev/null 2>&1; then printf '%s\n' "CLI=$c"; fi
done
if command -v tmux >/dev/null 2>&1; then
  tmux ls -F '#{session_name}' 2>/dev/null | while IFS= read -r s; do
    case "$s" in
      hf-*) printf '%s\n' "TMUX=$s" ;;
    esac
  done
fi
if [ -d __GIT_HUB_DIR__ ] && [ -w __GIT_HUB_DIR__ ]; then
  printf '%s\n' "GIT_HUB=yes"
else
  printf '%s\n' "GIT_HUB=no"
fi
printf '%s\n' "PROBE_OK=1"
exit 0
"""


def _remote_path(path: str) -> str:
    if path == "~":
        return '"$HOME"'
    if path.startswith("~/"):
        return '"$HOME"/' + shlex.quote(path[2:])
    return shlex.quote(path)


def _probe_script_for(git_hub_base: str | None = None) -> str:
    raw = (git_hub_base or "~/hflow-git-hub").strip().rstrip("/")
    if not _SAFE_HUB_BASE.fullmatch(raw):
        raw = "~/hflow-git-hub"
    target_expr = _remote_path(raw)
    return _PROBE_TEMPLATE.replace("__CLIS__", " ".join(KNOWN_CLIS)).replace("__GIT_HUB_DIR__", target_expr)


PROBE_SCRIPT = _probe_script_for("~/hflow-git-hub")


def _default_run_cmd(
    argv: Sequence[str],
    timeout: int | None = None,
    *,
    input: bytes | None = None,
) -> subprocess.CompletedProcess[Any]:
    if input is not None:
        return subprocess.run(
            list(argv),
            capture_output=True,
            input=input,
            timeout=timeout,
        )
    return subprocess.run(
        list(argv),
        capture_output=True,
        text=True,
        errors="replace",
        timeout=timeout,
        stdin=subprocess.DEVNULL,
    )


def _call(
    run_cmd: RunCmd | None,
    argv: Sequence[str],
    timeout: int | None,
    *,
    input: bytes | None = None,
) -> Any:
    fn = run_cmd or _default_run_cmd
    if input is not None:
        try:
            return fn(list(argv), timeout=timeout, input=input)
        except TypeError as exc:
            if "timeout" not in str(exc):
                raise
            return fn(list(argv), input=input)
    try:
        return fn(list(argv), timeout=timeout)
    except TypeError as exc:
        if "timeout" not in str(exc):
            raise
        return fn(list(argv))


def _proc_fields(proc: Any) -> tuple[int, str, str]:
    code = int(getattr(proc, "returncode", 1) if proc is not None else 1)
    raw_out = getattr(proc, "stdout", "") if proc is not None else ""
    raw_err = getattr(proc, "stderr", "") if proc is not None else ""
    stdout = raw_out.decode("utf-8", errors="replace") if isinstance(raw_out, (bytes, bytearray)) else (raw_out or "")
    stderr = raw_err.decode("utf-8", errors="replace") if isinstance(raw_err, (bytes, bytearray)) else (raw_err or "")
    return code, stdout, stderr


def _command_error(proc: Any, message: str) -> str:
    code, stdout, stderr = _proc_fields(proc)
    return stderr.strip() or (stdout.strip() if code else "") or message


def _ensure_private_control_dir(candidate: Path) -> Path | None:
    """Create or verify a user-private 0700 directory for SSH ControlMaster sockets."""
    try:
        if candidate.is_symlink():
            return None
        candidate.mkdir(mode=0o700, parents=True, exist_ok=True)
        st = os.lstat(candidate)
        if not stat.S_ISDIR(st.st_mode):
            return None
        getuid = getattr(os, "getuid", None)
        if getuid is not None and st.st_uid != getuid():
            return None
        if st.st_mode & 0o077:
            os.chmod(candidate, 0o700)
        return candidate
    except OSError:
        return None


def ssh_control_opts(enable_control_master: bool = True) -> list[str]:
    """Return safe SSH ControlMaster/ControlPersist options, or [] when disabled."""
    if not enable_control_master or os.name == "nt":
        return []
    env_flag = os.environ.get("HFLOW_SSH_CONTROL_MASTER", "").strip().lower()
    if env_flag in _SSH_CONTROL_DISABLED:
        return []
    uid = os.getuid() if hasattr(os, "getuid") else 0
    override = os.environ.get("HFLOW_SSH_CONTROL_DIR", "").strip()
    candidates: list[Path] = []
    if override:
        candidates.append(Path(override).expanduser())
    tmp_dir = Path(tempfile.gettempdir()) / f"hflow-cm-{uid}"
    candidates.append(tmp_dir)
    posix_tmp = Path("/tmp") / f"hflow-cm-{uid}"
    if posix_tmp != tmp_dir:
        candidates.append(posix_tmp)
    candidates.append(Path.home() / ".ssh" / "hflow-cm")
    # Keep ControlPath byte length <= 45 B so macOS 104-byte sun_path fits `/%C` (41 B) + OpenSSH's 17 B bind suffix + NUL.
    for candidate in candidates:
        path_str = str(candidate)
        if not path_str or "%" in path_str or any(ch.isspace() for ch in path_str):
            continue
        if len(os.fsencode(candidate)) > 45:
            continue
        ready = _ensure_private_control_dir(candidate)
        if ready is not None:
            return [
                "-o",
                "ControlMaster=auto",
                "-o",
                "ControlPersist=120",
                "-o",
                f"ControlPath={ready / '%C'}",
            ]
    return []


def wrap_remote_command(remote_cmd: str, *, wsl_distro: str = "") -> str:
    """Wrap a POSIX command for WSL2 via base64 so Windows cmd.exe/PowerShell never breaks quoting.

    Uses Bash process substitution (``bash <(echo <b64> | base64 -d)``) rather than
    piping into bash so SSH stdin (fd 0) remains intact for binary/bundle streaming.
    """
    distro = (wsl_distro or "").strip()
    if not distro:
        return remote_cmd
    if not _SAFE_WSL_DISTRO.fullmatch(distro):
        raise ValueError(f"unsafe wsl_distro name: {wsl_distro!r}")
    encoded = base64.b64encode(remote_cmd.encode("utf-8")).decode("ascii")
    return f'wsl -d {distro} -- bash -c "bash <(echo {encoded} | base64 -d)"'


# Windows cmd.exe truncates SSH command lines beyond 8191 chars, and the base64 inline form is
# ~1.37x the script size, so anything above this bound moves to the stdin channel instead.
WSL_INLINE_MAX_LEN = 3500


def wsl_stdin_argv(
    host: str,
    wsl_distro: str,
    *,
    control_master: bool = False,
) -> list[str]:
    """SSH argv that runs ``bash -s`` inside WSL so a long script can arrive on stdin."""
    distro = (wsl_distro or "").strip()
    if not distro:
        raise ValueError("wsl_distro is required for the WSL stdin channel")
    if not _SAFE_WSL_DISTRO.fullmatch(distro):
        raise ValueError(f"unsafe wsl_distro name: {wsl_distro!r}")
    opts: list[str] = list(SSH_BASE_OPTS)
    if control_master:
        opts.extend(ssh_control_opts(True))
    return ["ssh", *opts, "--", host, f"wsl -d {distro} -- bash -s"]


def prepare_ssh_command(
    host: str,
    remote_cmd: str,
    *,
    wsl_distro: str = "",
    control_master: bool = True,
    max_inline_len: int = WSL_INLINE_MAX_LEN,
) -> tuple[list[str], str | None]:
    """Build SSH argv and the optional stdin payload for one remote command.

    Short WSL commands keep ``wrap_remote_command`` (identical argv to ``ssh_argv_for_node``).
    Once the wrapped one-liner would exceed ``max_inline_len`` the command switches to
    ``wsl -d <distro> -- bash -s`` and the raw UTF-8 script is returned as the stdin payload:
    no cmd.exe length limit, no cmd.exe quoting, no GBK mangling. POSIX nodes are unchanged
    (returned payload is always ``None``).
    """
    distro = (wsl_distro or "").strip()
    if not distro:
        return ssh_argv_for_node(host, remote_cmd, control_master=control_master), None
    if not _SAFE_WSL_DISTRO.fullmatch(distro):
        raise ValueError(f"unsafe wsl_distro name: {wsl_distro!r}")
    inline = wrap_remote_command(remote_cmd, wsl_distro=distro)
    if len(inline) <= max(0, int(max_inline_len)):
        return ssh_argv_for_node(host, remote_cmd, wsl_distro=distro, control_master=control_master), None
    return wsl_stdin_argv(host, distro, control_master=control_master), remote_cmd


def ssh_argv_for_node(
    host: str,
    remote_cmd: str,
    *,
    wsl_distro: str = "",
    control_master: bool = False,
) -> list[str]:
    """Build SSH argv for a POSIX or Windows/WSL2 node, optionally enabling ControlMaster."""
    opts: list[str] = list(SSH_BASE_OPTS)
    if control_master:
        opts.extend(ssh_control_opts(True))
    wrapped = wrap_remote_command(remote_cmd, wsl_distro=wsl_distro)
    return ["ssh", *opts, "--", host, wrapped]


def _ssh_argv(
    host: str,
    remote_cmd: str,
    *,
    wsl_distro: str = "",
    control_master: bool = False,
) -> list[str]:
    return ssh_argv_for_node(host, remote_cmd, wsl_distro=wsl_distro, control_master=control_master)


_HYDRATION_MODES = frozenset({"auto", "cow", "symlink", "copy", "off"})
# Keep in step with workspace_hydration.DEFAULT_MAX_FALLBACK_COPY_*.
_REMOTE_HYDRATION_MAX_KIB = 256 * 1024
_REMOTE_HYDRATION_MAX_FILES = 20_000
_REMOTE_HYDRATION_TEMPLATE = """\
if [ -z "${HFLOW_WORKSPACE_HYDRATION+x}" ]; then
  HFLOW_WORKSPACE_HYDRATION=__PINNED__
fi
case "$HFLOW_WORKSPACE_HYDRATION" in
  off) ;;
  *)
    # Best-effort warm-cache hydration. Stdout stays the two-line sha/dest result.
    (
      set +e
      _hflow_hydrate_one() {
        rel="$1"
        src="$2"
        dst="$dest/$rel"
        if [ -e "$dst" ] || [ -L "$dst" ]; then
          return 0
        fi
        # Directory rules such as "node_modules/" do not match a missing path
        # unless the probe itself ends with a slash.
        if [ -d "$src" ]; then
          git -C "$dest" check-ignore -q -- "$rel" \
            || git -C "$dest" check-ignore -q -- "$rel/" \
            || return 0
        else
          git -C "$dest" check-ignore -q -- "$rel" || return 0
        fi
        if [ -n "$(git -C "$dest" ls-files -- "$rel")" ]; then
          return 0
        fi
        mkdir -p "$(dirname "$dst")" || return 0
        if cp -a --reflink=always "$src" "$dst"; then
          return 0
        fi
        rm -rf "$dst" || true
        leaf=$(basename "$rel")
        if [ "$leaf" = "node_modules" ]; then
          ln -s "$src" "$dst" || true
          # A directory rule like "node_modules/" does not match a symlink.
          # Record it in this clone's exclude file so git status stays clean.
          if [ -L "$dst" ] && ! git -C "$dest" check-ignore -q -- "$rel"; then
            gitdir=$(git -C "$dest" rev-parse --absolute-git-dir 2>/dev/null) || true
            if [ -n "$gitdir" ]; then
              exclude="$gitdir/info/exclude"
              mkdir -p "$(dirname "$exclude")" || true
              if [ ! -f "$exclude" ] || ! grep -F -x -q "/$rel" "$exclude"; then
                printf '%s\n' "/$rel" >> "$exclude" || true
              fi
            fi
          fi
          return 0
        fi
        kb=$(du -sk "$src" 2>/dev/null | awk '{print $1}')
        nfiles=$(find "$src" -type f 2>/dev/null | head -n __MAX_FILES_PLUS__ | wc -l | tr -d '[:space:]')
        if [ -n "$kb" ] && [ -n "$nfiles" ] && [ "$kb" -le __MAX_KIB__ ] 2>/dev/null && [ "$nfiles" -le __MAX_FILES__ ] 2>/dev/null; then
          cp -a "$src" "$dst" || true
        fi
        return 0
      }
      warm="$HOME/__WARM_REL__"
      [ -d "$warm" ] || exit 0
      for name in node_modules dist build out; do
        if [ -e "$warm/$name" ] || [ -L "$warm/$name" ]; then
          _hflow_hydrate_one "$name" "$warm/$name" || true
        fi
      done
      for child in "$warm"/*/; do
        [ -d "$child" ] || continue
        base=$(basename "$child")
        case "$base" in
          node_modules|dist|build|out|.git|.hflow|.agent-state|.*) continue ;;
        esac
        for name in node_modules dist build out; do
          if [ -e "$child$name" ] || [ -L "$child$name" ]; then
            _hflow_hydrate_one "$base/$name" "$child$name" || true
          fi
        done
      done
      exit 0
    ) >/dev/null 2>&1 || true
    ;;
esac"""


def _remote_warm_cache_hydration(safe_slug: str) -> str:
    """Shell snippet that hydrates a Linux worktree from a sibling warm cache.

    Runs only after checkout. ``HFLOW_WORKSPACE_HYDRATION=off`` (remote env, else
    the controller's value) skips it. Failures are discarded and nothing is written
    to stdout.
    """
    slug = safe_slug if _SAFE_PIECE.fullmatch(safe_slug or "") else "repo"
    pinned = os.environ.get("HFLOW_WORKSPACE_HYDRATION", "auto").strip().lower() or "auto"
    if pinned not in _HYDRATION_MODES:
        pinned = "auto"
    return (
        _REMOTE_HYDRATION_TEMPLATE
        .replace("__PINNED__", shlex.quote(pinned))
        .replace("__WARM_REL__", f".hflow-worktrees/{slug}/.warm-cache")
        .replace("__MAX_KIB__", str(_REMOTE_HYDRATION_MAX_KIB))
        .replace("__MAX_FILES_PLUS__", str(_REMOTE_HYDRATION_MAX_FILES + 1))
        .replace("__MAX_FILES__", str(_REMOTE_HYDRATION_MAX_FILES))
    )


def _scp_argv(source: str, target: str) -> list[str]:
    return ["scp", *SSH_BASE_OPTS, "--", source, target]


def _safe_piece(value: str, fallback: str = "x") -> str:
    text = (value or "").strip()
    if _SAFE_PIECE.fullmatch(text):
        return text
    cleaned = _SLUG_UNSAFE.sub("-", text).strip("-._")
    return cleaned or fallback


def _object_format(sha: str) -> str:
    return "--object-format=sha256" if len(sha) == 64 else "--object-format=sha1"


def _log_excerpt(log_tail: str) -> str:
    """Flatten a log tail to one line and keep its most recent characters."""
    text = " ".join(log_tail.split())
    return text if len(text) <= _LOG_EXCERPT_CHARS else "..." + text[-(_LOG_EXCERPT_CHARS - 3):]


def _is_wildcard_alias(alias: str) -> bool:
    return "*" in alias or "?" in alias


def _skip_alias(alias: str, patterns: Sequence[str]) -> bool:
    if _is_wildcard_alias(alias):
        return True
    lowered = alias.lower()
    for pattern in patterns:
        pat = pattern.lower()
        if fnmatch_alias(alias, pattern) or fnmatch_alias(lowered, pat):
            return True
    return False


def fnmatch_alias(name: str, pattern: str) -> bool:
    return fnmatch.fnmatchcase(name, pattern)


def _tokenize_config_line(line: str) -> list[str]:
    try:
        return shlex.split(line, comments=True, posix=True)
    except ValueError:
        stripped = line.split("#", 1)[0].strip()
        return stripped.split() if stripped else []


def _split_key(tokens: list[str]) -> tuple[str, list[str]]:
    head = tokens[0]
    if "=" in head:
        key, value = head.split("=", 1)
        rest = [value] if value else []
        return key.lower(), [*rest, *tokens[1:]]
    return head.lower(), tokens[1:]


def _load_user_config() -> dict[str, Any]:
    try:
        from .contracts import load_user_config
    except ImportError:
        from contracts import load_user_config
    return load_user_config()


def _load_compute_pool_config() -> dict[str, Any]:
    try:
        from .contracts import compute_pool_config
    except ImportError:
        from contracts import compute_pool_config
    return compute_pool_config()


def parse_ssh_config(
    config_path: str | None = None,
    skip_patterns: Sequence[str] | None = None,
) -> list[dict[str, str]]:
    """Parse compute-host blocks from an OpenSSH config.

    Wildcard aliases (``*`` / ``?``), bastion/jump hosts (``*-jump``, ``bastion*``),
    and tmux jump aliases (``*-remote``) are skipped. Additional user-local skip
    patterns can be supplied via ``~/.herdr/hflow/config.json`` (``ssh_skip_patterns``).
    ``skip_patterns`` replaces the default alias filters; wildcard aliases are always skipped.
    """
    path = os.path.expanduser(config_path or "~/.ssh/config")
    if skip_patterns is None:
        extra = _load_user_config().get("ssh_skip_patterns")
        user_patterns = tuple(str(p).strip() for p in extra if isinstance(p, str) and p.strip()) if isinstance(extra, list) else ()
        patterns = (*DEFAULT_SKIP_PATTERNS, *user_patterns)
    else:
        patterns = tuple(skip_patterns)
    try:
        with open(path, encoding="utf-8", errors="replace") as handle:
            text = handle.read()
    except OSError:
        return []

    hosts: list[dict[str, str]] = []
    aliases: list[str] = []
    props: dict[str, str] = {}
    skipping = False

    def flush() -> None:
        nonlocal aliases, props, skipping
        if not skipping:
            for alias in aliases:
                if _skip_alias(alias, patterns):
                    continue
                hosts.append(
                    {
                        "host": alias,
                        "hostname": props.get("hostname", alias),
                        "user": props.get("user", ""),
                        "port": props.get("port", "22"),
                    }
                )
        aliases = []
        props = {}
        skipping = False

    for raw in text.splitlines():
        tokens = _tokenize_config_line(raw.strip())
        if not tokens:
            continue
        key, values = _split_key(tokens)
        if key == "host":
            flush()
            aliases = [item for item in values if item]
            skipping = bool(aliases) and all(_is_wildcard_alias(item) for item in aliases)
            continue
        if key == "match":
            flush()
            skipping = True
            aliases = []
            continue
        if skipping or not aliases:
            continue
        if key == "hostname" and values:
            props["hostname"] = values[0]
        elif key == "user" and values:
            props["user"] = values[0]
        elif key == "port" and values:
            props["port"] = values[0]
    flush()
    return hosts


def _parse_gpu_line(line: str) -> dict[str, Any]:
    parts = [part.strip() for part in line.split(",")]
    gpu: dict[str, Any] = {"name": parts[0] if parts and parts[0] else line.strip(), "utilPct": None}
    if len(parts) >= 2 and parts[1]:
        try:
            gpu["utilPct"] = int(float(parts[1]))
        except ValueError:
            gpu["utilPct"] = None
    if len(parts) >= 3 and parts[2]:
        try:
            gpu["memoryMb"] = int(float(parts[2]))
        except ValueError:
            pass
    return gpu


def _truthy_probe_flag(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in {"yes", "1", "true"}
    return bool(value)


def _has_version_string(value: Any) -> bool:
    if not isinstance(value, str):
        return bool(value)
    cleaned = value.strip().lower()
    return bool(cleaned) and cleaned not in {"no", "none", "false", "0", "unknown"}


def compute_capabilities_from_probe(parsed: dict[str, Any]) -> list[str]:
    """Derive normalized compute capability tags from parsed probe metadata."""
    if not isinstance(parsed, dict):
        return []
    caps: list[str] = []
    if _has_version_string(parsed.get("py3")):
        caps.append("python3")
    if _has_version_string(parsed.get("node")):
        caps.append("node")
    if _truthy_probe_flag(parsed.get("docker")):
        caps.append("docker")
    if _truthy_probe_flag(parsed.get("playwright")):
        caps.append("playwright")
    if _truthy_probe_flag(parsed.get("xvfb")):
        caps.append("xvfb")
    if _truthy_probe_flag(parsed.get("ffmpeg")):
        caps.append("ffmpeg")
    if "gui" in parsed:
        has_gui = _truthy_probe_flag(parsed.get("gui"))
    else:
        has_gui = str(parsed.get("os", "")).strip().lower() in {"darwin", "macos"}
    if has_gui:
        caps.append("gui")
    gpus = parsed.get("gpus")
    if isinstance(gpus, (list, tuple)) and len(gpus) > 0:
        caps.append("gpu")
    if _truthy_probe_flag(parsed.get("wsl")) or bool(str(parsed.get("wsl_distro") or "").strip()):
        caps.append("wsl")
    return caps


def _parse_probe_output(stdout: str) -> dict[str, Any]:
    parsed: dict[str, Any] = {
        "os": "linux",
        "arch": "",
        "ncpu": None,
        "load1": None,
        "mem": None,
        "disk_mb": None,
        "py3": "",
        "node": "",
        "docker": False,
        "playwright": False,
        "xvfb": False,
        "ffmpeg": False,
        "gui": False,
        "hc": False,
        "gpus": [],
        "clis": [],
        "tmux": [],
        "git_hub": False,
        "ok": False,
    }
    known = set(KNOWN_CLIS)
    for raw in stdout.splitlines():
        if "=" not in raw:
            continue
        key, value = raw.split("=", 1)
        key = key.strip()
        value = value.strip()
        if key == "OS" and value:
            parsed["os"] = value.lower()
        elif key == "ARCH" and value:
            parsed["arch"] = value
        elif key == "NCPU" and value:
            try:
                parsed["ncpu"] = int(float(value))
            except ValueError:
                pass
        elif key == "LOAD1" and value:
            try:
                parsed["load1"] = float(value.split()[0])
            except ValueError:
                pass
        elif key == "MEM_MB" and value:
            try:
                parsed["mem"] = int(float(value))
            except ValueError:
                pass
        elif key == "DISK_MB" and value:
            try:
                parsed["disk_mb"] = int(float(value))
            except ValueError:
                pass
        elif key == "PY3" and value:
            cleaned = value[7:].strip() if value.lower().startswith("python ") else value
            parsed["py3"] = cleaned
        elif key == "NODE" and value:
            parsed["node"] = value
        elif key == "DOCKER":
            parsed["docker"] = value.lower() in {"yes", "1", "true"}
        elif key == "PLAYWRIGHT":
            parsed["playwright"] = value.lower() in {"yes", "1", "true"}
        elif key == "XVFB":
            parsed["xvfb"] = value.lower() in {"yes", "1", "true"}
        elif key == "FFMPEG":
            parsed["ffmpeg"] = value.lower() in {"yes", "1", "true"}
        elif key == "GUI":
            parsed["gui"] = value.lower() in {"yes", "1", "true"}
        elif key == "HC":
            parsed["hc"] = value.lower() in {"yes", "1", "true"}
        elif key == "GPU" and value:
            parsed["gpus"].append(_parse_gpu_line(value))
        elif key == "CLI" and value in known and value not in parsed["clis"]:
            parsed["clis"].append(value)
        elif key == "TMUX" and value.startswith("hf-") and value not in parsed["tmux"]:
            parsed["tmux"].append(value)
        elif key == "GIT_HUB":
            parsed["git_hub"] = value.lower() in {"yes", "1", "true"}
        elif key == "PROBE_OK" and value == "1":
            parsed["ok"] = True
    return parsed


def _parse_wsl_distro_list(stdout: str) -> list[str]:
    """Parse ``wsl -l -q`` output (handling Windows UTF-16LE NUL bytes/BOM) into usable Linux distros."""
    cleaned = stdout.replace("\x00", "").replace("\ufeff", "").replace("\ufffd", "").replace("\r", "")
    distros: list[str] = []
    for raw in cleaned.splitlines():
        name = raw.strip().lstrip("*").strip()
        if not name or not _SAFE_WSL_DISTRO.fullmatch(name):
            continue
        if name.lower() in _WSL_UTILITY_DISTROS:
            continue
        if name not in distros:
            distros.append(name)
    return distros


def _configured_wsl_distro(host_alias: str, hostname: str | None = None) -> str:
    try:
        cfg = _load_compute_pool_config()
    except Exception:
        return ""
    distros = cfg.get("host_wsl_distros")
    if not isinstance(distros, dict) or not distros:
        return ""
    for candidate in (host_alias, hostname or ""):
        cand = candidate.strip()
        if not cand:
            continue
        direct = distros.get(cand)
        if isinstance(direct, str) and direct.strip():
            return direct.strip()
        lowered = cand.lower()
        for key, val in distros.items():
            if isinstance(key, str) and key.strip().lower() == lowered and isinstance(val, str) and val.strip():
                return val.strip()
    return ""


def _executor_kind(is_local: bool, os_name: str, hc_available: bool, wsl_distro: str = "") -> str:
    if wsl_distro:
        return "ssh_wsl"
    if is_local and os_name.lower() in {"darwin", "macos"} and hc_available:
        return "herdr"
    return "ssh_tmux"


def _offline_node(host_alias: str, hostname: str | None, is_local: bool) -> FleetNode:
    alias = host_alias or ("local" if is_local else "unknown")
    return FleetNode(
        id=alias,
        host_alias=alias,
        hostname=hostname,
        is_local=is_local,
        online=False,
        executor_kind="ssh_tmux",
    )


def _node_from_probe(
    fallback: FleetNode,
    hostname: str | None,
    is_local: bool,
    parsed: dict[str, Any],
    *,
    wsl_distro: str = "",
) -> FleetNode:
    os_name = "linux" if wsl_distro else str(parsed["os"] or "linux")
    if not wsl_distro and is_windows_os_name(os_name):
        # uname on Windows reports MINGW/MSYS strings; a Windows node without WSL cannot run POSIX work.
        os_name = "windows"
    caps_input = {**parsed, "wsl": bool(wsl_distro), "wsl_distro": wsl_distro}
    return FleetNode(
        id=fallback.id,
        host_alias=fallback.host_alias,
        hostname=hostname,
        os=os_name,
        is_local=is_local,
        online=True,
        executor_kind=_executor_kind(is_local, os_name, bool(parsed["hc"]), wsl_distro=wsl_distro),
        load1=parsed["load1"],
        ncpu=parsed["ncpu"],
        mem_free_mb=parsed["mem"],
        gpus=list(parsed["gpus"]),
        available_clis=list(parsed["clis"]),
        active_jobs=len(parsed["tmux"]),
        active_sessions=list(parsed["tmux"]),
        git_hub_ready=bool(parsed["git_hub"]),
        max_concurrent=resolve_machine_concurrency_limit(fallback.host_alias),
        arch=str(parsed.get("arch") or ""),
        disk_free_mb=parsed.get("disk_mb"),
        wsl_distro=wsl_distro,
        capabilities=compute_capabilities_from_probe(caps_input),
    )


def _probe_wsl_node(
    host_alias: str,
    fallback: FleetNode,
    hostname: str | None,
    probe_script: str,
    *,
    distro: str = "",
    timeout: int = 6,
    run_cmd: RunCmd | None = None,
) -> FleetNode | None:
    explicit = (distro or "").strip()
    if explicit:
        candidates = [explicit]
    else:
        try:
            list_proc = _call(run_cmd, _ssh_argv(host_alias, "wsl -l -q"), timeout)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception):
            return None
        if list_proc is None:
            return None
        list_code, list_out, _ = _proc_fields(list_proc)
        if list_code != 0:
            return None
        candidates = _parse_wsl_distro_list(list_out)[:3]
    for target_distro in candidates:
        if not _SAFE_WSL_DISTRO.fullmatch(target_distro):
            continue
        try:
            argv = ssh_argv_for_node(host_alias, probe_script, wsl_distro=target_distro)
            proc = _call(run_cmd, argv, timeout)
        except (OSError, subprocess.SubprocessError, TimeoutError, ValueError, Exception):
            return None
        if proc is None:
            return None
        code, stdout, _ = _proc_fields(proc)
        if code == 255:
            return None
        parsed = _parse_probe_output(stdout)
        if parsed["ok"] or (code == 0 and "OS=" in stdout):
            return _node_from_probe(fallback, hostname, False, parsed, wsl_distro=target_distro)
    return None


def probe_node(
    host_alias: str,
    *,
    hostname: str | None = None,
    is_local: bool = False,
    timeout: int = 6,
    run_cmd: RunCmd | None = None,
    wsl_distro: str = "",
) -> FleetNode:
    """Probe one node with a single shell command (direct locally, SSH or SSH+WSL2 remotely)."""
    fallback = _offline_node(host_alias, hostname, is_local)
    fallback.max_concurrent = resolve_machine_concurrency_limit(fallback.host_alias)
    probe_script = _probe_script_for(default_git_hub_base())

    if not is_local:
        configured_distro = (wsl_distro or "").strip() or _configured_wsl_distro(host_alias, hostname)
        if configured_distro:
            wsl_node = _probe_wsl_node(
                host_alias,
                fallback,
                hostname,
                probe_script,
                distro=configured_distro,
                timeout=timeout,
                run_cmd=run_cmd,
            )
            return wsl_node if wsl_node is not None else fallback

    argv = ["bash", "-c", probe_script] if is_local else _ssh_argv(host_alias, probe_script)
    try:
        proc = _call(run_cmd, argv, timeout)
    except (OSError, subprocess.SubprocessError, TimeoutError):
        return fallback
    except Exception:
        return fallback
    if proc is None:
        return fallback
    code, stdout, _stderr = _proc_fields(proc)
    parsed = _parse_probe_output(stdout)
    probe_valid = bool(parsed["ok"]) or (code == 0 and "OS=" in stdout)
    if not probe_valid:
        # Windows OpenSSH rejects POSIX shell probes with non-255 exit codes; fall back to WSL2.
        if not is_local and code != 255:
            wsl_node = _probe_wsl_node(
                host_alias,
                fallback,
                hostname,
                probe_script,
                timeout=timeout,
                run_cmd=run_cmd,
            )
            if wsl_node is not None:
                return wsl_node
        return fallback
    return _node_from_probe(fallback, hostname, is_local, parsed)


def probe_fleet(
    ssh_config_path: str | None = None,
    include_local: bool = True,
    max_workers: int = 6,
    run_cmd: RunCmd | None = None,
) -> list[FleetNode]:
    """Probe the local machine and every configured SSH host concurrently."""
    jobs: list[tuple[str, str | None, bool]] = []
    if include_local:
        try:
            local_name = socket.gethostname() or None
        except OSError:
            local_name = None
        jobs.append(("local", local_name, True))
    for entry in parse_ssh_config(ssh_config_path):
        jobs.append((entry["host"], entry.get("hostname") or None, False))
    if not jobs:
        return []

    def _one(item: tuple[str, str | None, bool]) -> FleetNode:
        alias, host_name, is_local = item
        return probe_node(alias, hostname=host_name, is_local=is_local, run_cmd=run_cmd)

    workers = max(1, int(max_workers))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(_one, jobs))


# Machine-readable reasons returned by node/selection helpers.
WINDOWS_MISSING_WSL_DISTRO = "windows_missing_wsl_distro"
REMOTE_INFRA_CIRCUIT_OPEN = "remote_infra_circuit_open"
NO_ELIGIBLE_NODE = "no_eligible_node"

_WINDOWS_OS_MARKERS: tuple[str, ...] = ("windows", "mingw", "msys", "cygwin", "win32")


def is_windows_os_name(value: str) -> bool:
    """True for native Windows and its POSIX-ish shell shims (Git Bash/MSYS/Cygwin)."""
    text = (value or "").strip().lower()
    return any(marker in text for marker in _WINDOWS_OS_MARKERS)


def _valid_wsl_distro(value: str) -> bool:
    return bool(_SAFE_WSL_DISTRO.fullmatch((value or "").strip()))


def node_unavailable_reason(
    node: FleetNode,
    *,
    wsl_distros: Mapping[str, str] | None = None,
    resolved_distro: str = "",
) -> str:
    """Non-empty when a node would be sent a POSIX command it cannot run."""
    if getattr(node, "is_local", False):
        return ""
    if is_windows_os_name(getattr(node, "os", "")):
        distro = resolved_distro or getattr(node, "wsl_distro", "")
        if not _valid_wsl_distro(distro) and isinstance(wsl_distros, Mapping):
            for key in (getattr(node, "host_alias", ""), getattr(node, "id", "")):
                if key and _valid_wsl_distro(wsl_distros.get(key, "")):
                    distro = wsl_distros[key]
                    break
        if not _valid_wsl_distro(distro):
            return WINDOWS_MISSING_WSL_DISTRO
    return ""


def _circuit_key(host: str) -> str:
    return (host or "").strip().lower()


class RemoteInfraCircuitBreaker:
    """Thread-safe consecutive-failure breaker for remote transport/infra steps.

    ``threshold`` consecutive failures for one host open the circuit for ``cooldown_secs``;
    the host is skipped by ``select_node`` until then (``is_tripped`` turns False again once
    the cooldown elapses, so the next attempt is a half-open probe). Any success clears the
    host's counter and its open state.
    """

    def __init__(self, threshold: int = 3, cooldown_secs: float = 600.0) -> None:
        if int(threshold) < 1:
            raise ValueError("threshold must be >= 1")
        if float(cooldown_secs) < 0:
            raise ValueError("cooldown_secs must be >= 0")
        self._threshold = int(threshold)
        self._cooldown_secs = float(cooldown_secs)
        self._lock = threading.Lock()
        self._hosts: dict[str, str] = {}
        self._failures: dict[str, int] = {}
        self._reasons: dict[str, str] = {}
        self._tripped_at: dict[str, float] = {}
        self._open_until: dict[str, float] = {}
        self._half_open_until: dict[str, float] = {}

    @property
    def threshold(self) -> int:
        return self._threshold

    @property
    def cooldown_secs(self) -> float:
        return self._cooldown_secs

    def record_failure(
        self,
        host: str,
        reason: str = "",
        *,
        threshold: int | None = None,
        cooldown_secs: float | None = None,
        now: float | None = None,
        aliases: Sequence[str] = (),
    ) -> dict[str, Any]:
        keys = list(dict.fromkeys(k for k in (_circuit_key(host), *(_circuit_key(a) for a in aliases)) if k))
        if not keys:
            return self.state(host, now=now)
        limit = self._threshold if threshold is None else max(1, int(threshold))
        cooldown = self._cooldown_secs if cooldown_secs is None else max(0.0, float(cooldown_secs))
        ts = time.time() if now is None else float(now)
        with self._lock:
            count = max((self._failures.get(k, 0) for k in keys), default=0) + 1
            for key in keys:
                self._hosts[key] = (host or "").strip() or key
                self._failures[key] = count
                self._reasons[key] = str(reason or "")
                self._half_open_until.pop(key, None)
                if count >= limit:
                    self._tripped_at[key] = ts
                    self._open_until[key] = ts + cooldown
            return self._state_locked(keys[0], ts)

    def record_success(self, host: str, *, aliases: Sequence[str] = ()) -> None:
        keys = [k for k in (_circuit_key(host), *(_circuit_key(a) for a in aliases)) if k]
        if not keys:
            return
        with self._lock:
            for key in keys:
                for store in (
                    self._hosts, self._failures, self._reasons,
                    self._tripped_at, self._open_until, self._half_open_until,
                ):
                    store.pop(key, None)

    def try_claim_half_open(
        self,
        host: str,
        *,
        lease_secs: float = 120.0,
        now: float | None = None,
        aliases: Sequence[str] = (),
    ) -> bool:
        """Atomically admit at most one half-open probe after cooldown expiry."""
        keys = [k for k in (_circuit_key(host), *(_circuit_key(a) for a in aliases)) if k]
        if not keys:
            return True
        ts = time.time() if now is None else float(now)
        lease = max(1.0, float(lease_secs))
        with self._lock:
            if any(self._open_locked(k, ts) for k in keys):
                return False
            is_half_open = any(self._failures.get(k, 0) >= self._threshold for k in keys)
            if not is_half_open:
                return True
            if any(self._half_open_until.get(k, 0.0) > ts for k in keys):
                return False
            for key in keys:
                self._half_open_until[key] = ts + lease
            return True

    def is_tripped(self, host: str, *, now: float | None = None) -> bool:
        key = _circuit_key(host)
        if not key:
            return False
        ts = time.time() if now is None else float(now)
        with self._lock:
            if self._open_locked(key, ts):
                return True
            # While another caller holds the exclusive half-open recovery probe lease,
            # concurrent callers treat the host as unavailable and fall back locally.
            return self._half_open_until.get(key, 0.0) > ts

    def state(self, host: str, *, now: float | None = None) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        key = _circuit_key(host)
        with self._lock:
            return self._state_locked(key, ts)

    def reset(self) -> None:
        with self._lock:
            for store in (
                self._hosts, self._failures, self._reasons,
                self._tripped_at, self._open_until, self._half_open_until,
            ):
                store.clear()

    def _open_locked(self, key: str, ts: float) -> bool:
        open_until = self._open_until.get(key)
        return open_until is not None and ts < open_until

    def _state_locked(self, key: str, ts: float) -> dict[str, Any]:
        failures = self._failures.get(key, 0)
        open_until = self._open_until.get(key)
        tripped = open_until is not None and ts < open_until
        probe_active = self._half_open_until.get(key, 0.0) > ts
        return {
            "host": self._hosts.get(key, (key or "").strip()),
            "failures": failures,
            "threshold": self._threshold,
            "cooldown_secs": self._cooldown_secs,
            "tripped": tripped,
            "half_open": failures >= self._threshold and not tripped,
            "half_open_probe_active": probe_active,
            "reason": self._reasons.get(key, ""),
            "tripped_at": self._tripped_at.get(key),
            "open_until": open_until if tripped else None,
            "remaining_secs": max(0.0, open_until - ts) if tripped and open_until is not None else 0.0,
        }


_REMOTE_INFRA_CIRCUIT = RemoteInfraCircuitBreaker()


def default_remote_infra_circuit() -> RemoteInfraCircuitBreaker:
    """Process-wide breaker shared by select_node and every remote launch path."""
    return _REMOTE_INFRA_CIRCUIT


def record_remote_infra_failure(
    host: str,
    reason: str = "",
    *,
    threshold: int = 3,
    cooldown_secs: float = 600.0,
    now: float | None = None,
    aliases: Sequence[str] = (),
) -> dict[str, Any]:
    """Record one remote infra failure for ``host``; returns the resulting circuit state."""
    return _REMOTE_INFRA_CIRCUIT.record_failure(
        host, reason, threshold=threshold, cooldown_secs=cooldown_secs, now=now, aliases=aliases,
    )


def record_remote_infra_success(host: str, *, aliases: Sequence[str] = ()) -> None:
    """Clear ``host``'s consecutive failure count and any open circuit."""
    _REMOTE_INFRA_CIRCUIT.record_success(host, aliases=aliases)


def is_remote_host_tripped(host: str, *, now: float | None = None) -> bool:
    return _REMOTE_INFRA_CIRCUIT.is_tripped(host, now=now)


def remote_host_circuit_state(host: str, *, now: float | None = None) -> dict[str, Any]:
    return _REMOTE_INFRA_CIRCUIT.state(host, now=now)


def reset_remote_infra_circuits() -> None:
    """Drop every recorded circuit state (test isolation and operator recovery)."""
    _REMOTE_INFRA_CIRCUIT.reset()


def _normalized_load(node: FleetNode) -> float:
    load = float(node.load1 or 0.0)
    cpus = int(node.ncpu or 0)
    if cpus > 0:
        return load / cpus
    return load


def _planned_count(node: FleetNode, planned_jobs: dict[str, int] | None) -> int:
    if not planned_jobs:
        return 0
    if node.host_alias in planned_jobs:
        return max(0, int(planned_jobs[node.host_alias]))
    if node.id in planned_jobs:
        return max(0, int(planned_jobs[node.id]))
    lowered = node.host_alias.lower()
    for key, val in planned_jobs.items():
        if key.lower() == lowered:
            return max(0, int(val))
    return 0


def _rank_key(
    node: FleetNode,
    required_cli: str | None,
    planned_jobs: dict[str, int] | None = None,
) -> tuple[float, int, int, str]:
    total_jobs = node.active_jobs + _planned_count(node, planned_jobs)
    primary = round(total_jobs * 2 + _normalized_load(node), 6)
    clis = set(node.available_clis or [])
    if required_cli:
        cli_rank = 0 if required_cli in clis else 1
    else:
        cli_rank = 0 if clis else 1
    herdr_rank = 0 if node.is_local and node.executor_kind == "herdr" else 1
    return (primary, cli_rank, herdr_rank, node.host_alias)


def _eligible(
    node: FleetNode,
    required_cli: str | None,
    need_gpu: bool,
    exclude: set[str],
    *,
    machine_limits: dict[str, int] | None = None,
    default_limit: int | None = None,
    planned_jobs: dict[str, int] | None = None,
    wsl_distros: Mapping[str, str] | None = None,
) -> bool:
    if node_unavailable_reason(node, wsl_distros=wsl_distros):
        return False
    if not node.online:
        return False
    if node.host_alias in exclude or node.id in exclude:
        return False
    if required_cli and required_cli not in (node.available_clis or []):
        return False
    if need_gpu and not node.gpus:
        return False
    enforce_cap = (
        node.max_concurrent is not None
        or machine_limits is not None
        or default_limit is not None
        or planned_jobs is not None
    )
    if enforce_cap:
        limit = (
            resolve_machine_concurrency_limit(node.host_alias, machine_limits, default_limit)
            if (machine_limits is not None or default_limit is not None)
            else int(node.max_concurrent or resolve_machine_concurrency_limit(node.host_alias))
        )
        if node.active_jobs + _planned_count(node, planned_jobs) >= limit:
            return False
    return True


def _node_tripped(breaker: RemoteInfraCircuitBreaker, node: FleetNode) -> bool:
    """Local nodes are never circuit-broken: their failures are not remote infra."""
    if node.is_local:
        return False
    return breaker.is_tripped(node.host_alias) or breaker.is_tripped(node.id)


def _node_block_reason(
    breaker: RemoteInfraCircuitBreaker,
    node: FleetNode,
    *,
    wsl_distros: Mapping[str, str] | None = None,
) -> str:
    reason = node_unavailable_reason(node, wsl_distros=wsl_distros)
    if reason:
        return reason
    if not node.online:
        return "offline"
    if _node_tripped(breaker, node):
        return REMOTE_INFRA_CIRCUIT_OPEN
    return ""


def _pool_reason(
    breaker: RemoteInfraCircuitBreaker,
    candidates: Sequence[FleetNode],
    *,
    wsl_distros: Mapping[str, str] | None = None,
) -> str:
    reasons = [_node_block_reason(breaker, node, wsl_distros=wsl_distros) for node in candidates]
    for wanted in (WINDOWS_MISSING_WSL_DISTRO, REMOTE_INFRA_CIRCUIT_OPEN):
        if wanted in reasons:
            return wanted
    return NO_ELIGIBLE_NODE


def select_node_with_reason(
    nodes: list[FleetNode],
    *,
    preferred_host: str = "auto",
    required_cli: str | None = None,
    need_gpu: bool = False,
    exclude_hosts: set[str] | None = None,
    machine_limits: dict[str, int] | None = None,
    default_limit: int | None = None,
    planned_jobs: dict[str, int] | None = None,
    circuit_breaker: RemoteInfraCircuitBreaker | None = None,
    wsl_distros: Mapping[str, str] | None = None,
    claim_half_open: bool = False,
) -> tuple[FleetNode | None, str]:
    """``select_node`` plus a machine-readable reason when no node is usable.

    Circuit-broken remote hosts are skipped: ``auto`` falls back to healthy candidates, and
    an explicitly pinned remote host falls back ONLY to the local node (never silently
    rerouting to another unpinned remote host). ``local`` never trips. ``reason`` is ``""``
    on success, otherwise one of ``windows_missing_wsl_distro``,
    ``remote_infra_circuit_open`` or ``no_eligible_node``.
    """
    breaker = circuit_breaker if circuit_breaker is not None else default_remote_infra_circuit()
    exclude = set(exclude_hosts or ())
    pref = (preferred_host or "auto").strip()
    pref_key = pref.lower()
    cap_kwargs = {
        "machine_limits": machine_limits,
        "default_limit": default_limit,
        "planned_jobs": planned_jobs,
        "wsl_distros": wsl_distros,
    }

    def eligible(candidates: Sequence[FleetNode]) -> list[FleetNode]:
        return [node for node in candidates if _eligible(node, required_cli, need_gpu, exclude, **cap_kwargs)]

    def healthy(candidates: Sequence[FleetNode]) -> list[FleetNode]:
        return [node for node in candidates if not _node_tripped(breaker, node)]

    if pref_key == "local":
        candidates = [node for node in nodes if node.is_local]
        pool = healthy(eligible(candidates))
    elif pref_key != "auto":
        pinned = [
            node for node in nodes
            if node.host_alias == pref or node.id == pref or node.host_alias.lower() == pref_key
        ]
        candidates = pinned
        pool = healthy(eligible(pinned))
        if not pool and any(_node_tripped(breaker, node) for node in pinned):
            # A pinned remote host that is circuit-broken falls back ONLY to local;
            # never reroute to an unauthorized sibling remote host.
            local_fallback = [node for node in nodes if node.is_local]
            pool = healthy(eligible(local_fallback))
            if not pool:
                return None, _pool_reason(breaker, pinned, wsl_distros=wsl_distros)
    else:
        candidates = list(nodes)
        pool = healthy(eligible(candidates))
    if not pool:
        return None, _pool_reason(breaker, candidates, wsl_distros=wsl_distros)
    ranked = sorted(pool, key=lambda node: _rank_key(node, required_cli, planned_jobs))
    if not claim_half_open:
        return ranked[0], ""
    for chosen in ranked:
        if chosen.is_local or breaker.try_claim_half_open(chosen.host_alias, aliases=(chosen.id,)):
            return chosen, ""
    return None, REMOTE_INFRA_CIRCUIT_OPEN


def select_node(
    nodes: list[FleetNode],
    *,
    preferred_host: str = "auto",
    required_cli: str | None = None,
    need_gpu: bool = False,
    exclude_hosts: set[str] | None = None,
    machine_limits: dict[str, int] | None = None,
    default_limit: int | None = None,
    planned_jobs: dict[str, int] | None = None,
    circuit_breaker: RemoteInfraCircuitBreaker | None = None,
) -> FleetNode | None:
    """Pick an online node within its concurrency limit. Explicit aliases pin; ``auto``/``local`` score the pool."""
    node, _ = select_node_with_reason(
        nodes,
        preferred_host=preferred_host,
        required_cli=required_cli,
        need_gpu=need_gpu,
        exclude_hosts=exclude_hosts,
        machine_limits=machine_limits,
        default_limit=default_limit,
        planned_jobs=planned_jobs,
        circuit_breaker=circuit_breaker,
    )
    return node


def _resolve_wsl_distro_for_host(host: str, wsl_distro: str, cache: dict[str, str]) -> str:
    explicit = (wsl_distro or "").strip()
    if explicit:
        if _SAFE_WSL_DISTRO.fullmatch(explicit):
            cache[host] = explicit
        return explicit
    if host in cache:
        return cache[host]
    lowered = host.lower()
    for key, val in cache.items():
        if key.lower() == lowered:
            return val
    return _configured_wsl_distro(host)


class GitBranchHub:
    """Optional bare-repo branch hub over SSH (e.g. ``HFLOW_GIT_HUB_HOST``), with origin fallback."""

    def __init__(
        self,
        hub_host: str | None = None,
        hub_base: str | None = None,
        run_cmd: RunCmd | None = None,
        wsl_distros: dict[str, str] | None = None,
        circuit_breaker: RemoteInfraCircuitBreaker | None = None,
    ):
        from .contracts import default_git_hub_base, default_git_hub_host

        self.hub_host = (default_git_hub_host() if hub_host is None else hub_host).strip()
        resolved_base = default_git_hub_base() if hub_base is None else hub_base
        self.hub_base = resolved_base.rstrip("/") or "~/hflow-git-hub"
        self._run_cmd = run_cmd
        self._wsl_distros: dict[str, str] = {
            str(k).strip(): str(v).strip()
            for k, v in (wsl_distros or {}).items()
            if str(k).strip() and str(v).strip()
        }
        self._circuit_breaker = (
            circuit_breaker if circuit_breaker is not None else default_remote_infra_circuit()
        )

    def _resolve_wsl_distro(self, host: str, wsl_distro: str = "") -> str:
        return _resolve_wsl_distro_for_host(host, wsl_distro, self._wsl_distros)

    def _is_self_hub(self, host: str, remote_url: str, safe_slug: str) -> bool:
        if not self.hub_host or self._validated_base() is None:
            return False
        return (
            host.strip().lower() == self.hub_host.strip().lower()
            and remote_url.strip() == self.bare_remote_url(safe_slug)
        )

    @staticmethod
    def _is_hub_connect_error(error: str) -> bool:
        """True when a worker's Git could not reach the hub at all (for example an unknown SSH alias)."""
        text = (error or "").lower()
        return any(needle in text for needle in _HUB_CONNECT_ERRORS)

    def _run(self, argv: Sequence[str], timeout: int, *, input: bytes | None = None) -> Any:
        return _call(self._run_cmd, argv, timeout, input=input)

    def repo_slug(self, repo_path_or_name: str) -> str:
        raw = (repo_path_or_name or "").strip().replace("\\", "/").rstrip("/")
        base = raw.split("/")[-1] if raw else ""
        if base.endswith(".git"):
            base = base[: -len(".git")]
        slug = _SLUG_UNSAFE.sub("-", base).strip("-._")
        slug = re.sub(r"-{2,}", "-", slug)
        if not slug or slug in {".", ".."}:
            return "repo"
        return slug

    def bare_remote_url(self, slug: str) -> str:
        safe = self.repo_slug(slug)
        return f"ssh://{self.hub_host}/{self.hub_base}/{safe}.git"

    def check_hub_reachable(self) -> bool:
        if not self.hub_host:
            return False
        try:
            proc = self._run(_ssh_argv(self.hub_host, "echo hub-ok", wsl_distro=self._resolve_wsl_distro(self.hub_host)), timeout=8)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception):
            return False
        if proc is None:
            return False
        code, stdout, _stderr = _proc_fields(proc)
        return code == 0 and "hub-ok" in stdout

    def _validated_base(self) -> str | None:
        base = self.hub_base.rstrip("/")
        if not _SAFE_HUB_BASE.fullmatch(base):
            return None
        return base

    def ensure_bare_repo(self, slug: str) -> tuple[bool, str]:
        safe = self.repo_slug(slug)
        url = self.bare_remote_url(safe)
        base = self._validated_base()
        if base is None:
            return False, "unsafe hub_base"
        if not self.check_hub_reachable():
            return False, f"hub {self.hub_host} unreachable"
        bare = f"{base}/{safe}.git"
        script = f"mkdir -p {base} && (test -d {bare} || git init --bare {bare})"
        try:
            proc = self._run(_ssh_argv(self.hub_host, script, wsl_distro=self._resolve_wsl_distro(self.hub_host)), timeout=30)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception) as exc:
            return False, str(exc)
        if proc is None:
            return False, f"hub {self.hub_host} unreachable"
        code, stdout, stderr = _proc_fields(proc)
        if code != 0:
            return False, (stderr or stdout or "git init --bare failed").strip()
        return True, url

    def _git(self, local_repo: str, *args: str, timeout: int = 30) -> str:
        proc = self._run(["git", "-C", local_repo, *args], timeout=timeout)
        code, stdout, _ = _proc_fields(proc)
        if code:
            raise RuntimeError(_command_error(proc, f"git {args[0]} failed"))
        return stdout.strip()

    def _commit_sha(self, local_repo: str, rev: str) -> str:
        sha = self._git(local_repo, "rev-parse", "--verify", "--end-of-options", f"{rev}^{{commit}}")
        if not _OBJECT_ID.fullmatch(sha):
            raise RuntimeError(f"git did not resolve {rev} to a commit SHA")
        return sha.lower()

    def push_base_branch(
        self,
        local_repo: str,
        slug: str,
        task_id: str,
        base_ref: str = "HEAD",
        base_sha: str | None = None,
        allow_origin_fallback: bool = True,
    ) -> dict[str, Any]:
        """Push a pinned baseline, optionally using origin if the hub is unavailable."""
        task = _safe_piece(task_id, "task")
        branch = f"opc/{task}/base"
        endpoint = self.bare_remote_url(slug)
        sha = base_sha or ""
        error = ""
        try:
            if base_sha is None:
                sha = self._commit_sha(local_repo, base_ref)
            elif not _OBJECT_ID.fullmatch(sha):
                raise ValueError("base_sha must be a full commit SHA")
            refspec = f"{sha}:refs/heads/{branch}"
            hub_ready, info = self.ensure_bare_repo(slug)
            if hub_ready:
                endpoint = info
                proc = self._run(["git", "-C", local_repo, "push", "--", endpoint, refspec], timeout=120)
                if proc is None and allow_origin_fallback:
                    endpoint = "origin"
                    self._git(local_repo, "push", "--", endpoint, refspec, timeout=120)
                elif _proc_fields(proc)[0]:
                    raise RuntimeError(_command_error(proc, "hub push failed"))
            elif allow_origin_fallback:
                endpoint = "origin"
                self._git(local_repo, "push", "--", endpoint, refspec, timeout=120)
            else:
                raise RuntimeError(info or "hub unavailable")
        except Exception as exc:
            error = str(exc) or "git push failed"
        return {
            "ok": not error,
            "endpoint": endpoint,
            "branch": branch,
            "base_sha": sha,
            "error": error,
            "remote": endpoint,
            "fallback_origin": endpoint == "origin",
        }

    def prepare_remote_worktree(
        self,
        host: str,
        remote_url: str,
        slug: str,
        task_id: str,
        worker_name: str,
        base_branch: str,
        base_sha: str | None = None,
        *,
        wsl_distro: str = "",
        local_repo: str = "",
        node: FleetNode | None = None,
        record_success: bool = True,
    ) -> dict[str, Any]:
        """Check out the baseline on a worker, streaming a Git bundle if it cannot reach the hub.

        The bundle fallback needs ``local_repo`` and reports ``transport="bundle"`` with an empty
        ``push_remote_url``; collect its commits with ``pull_remote_branch_bundle``.
        """
        safe_slug = self.repo_slug(slug)
        task = _safe_piece(task_id, "task")
        worker = _safe_piece(worker_name, "worker")
        branch = f"opc/{task}/{worker}"
        rel = f".hflow-worktrees/{safe_slug}/{task}-{worker}"
        worktree = f"~/{rel}"
        result = {
            "ok": False,
            "host": host,
            "work_dir": worktree,
            "path": worktree,
            "worktree": worktree,
            "branch": branch,
            "remote_url": remote_url,
            "push_remote_url": remote_url,
            "base_branch": base_branch,
            "base_sha": "",
            "error": "",
        }
        distro = self._resolve_wsl_distro(host, wsl_distro)
        if not distro and node is not None:
            for key in (getattr(node, "host_alias", ""), getattr(node, "id", "")):
                if key:
                    distro = self._resolve_wsl_distro(key, getattr(node, "wsl_distro", ""))
                    if distro:
                        break
        blocked = (
            node_unavailable_reason(node, wsl_distros=self._wsl_distros, resolved_distro=distro)
            if node is not None
            else ""
        )
        if blocked:
            return {**result, "error": f"{blocked}: {host} has no usable wsl_distro", "reason": blocked}
        if base_sha is not None and not _OBJECT_ID.fullmatch(base_sha):
            return {**result, "error": "base_sha must be a full commit SHA"}
        source = base_branch if base_branch.startswith("refs/heads/") else f"refs/heads/{base_branch}"
        self_hub = self._is_self_hub(host, remote_url, safe_slug)
        if self_hub:
            base = self._validated_base() or "~/hflow-git-hub"
            remote_setup = f"eff_remote={_remote_path(f'{base}/{safe_slug}.git')}"
            emit_lines = 'printf \'%s\\n%s\\n%s\\n\' "$sha" "$dest" "$eff_remote"'
        else:
            remote_setup = f"eff_remote={shlex.quote(remote_url)}"
            emit_lines = 'printf \'%s\\n%s\\n\' "$sha" "$dest"'
        script = "\n".join(
            [
                "set -eu",
                remote_setup,
                f"dest=\"$HOME/{rel}\"",
                'mkdir -p "$(dirname "$dest")"',
                'if [ ! -e "$dest/.git" ]; then',
                '  git clone --no-checkout -- "$eff_remote" "$dest"',
                "fi",
                f'git -C "$dest" fetch --no-tags -- "$eff_remote" {shlex.quote(source)}',
                'sha=$(git -C "$dest" rev-parse --verify "FETCH_HEAD^{commit}")',
                f"expected={shlex.quote((base_sha or '').lower())}",
                'if [ -n "$expected" ] && [ "$sha" != "$expected" ]; then',
                '  printf \'Expected baseline %s, got %s\\n\' "$expected" "$sha" >&2',
                "  exit 1",
                "fi",
                f'git -C "$dest" switch -C {shlex.quote(branch)} "$sha"',
                'test "$(git -C "$dest" rev-parse HEAD)" = "$sha"',
                _remote_warm_cache_hydration(safe_slug),
                emit_lines,
            ]
        )
        node_aliases = (node.id, node.host_alias) if node is not None else ()
        prep_argv = _ssh_argv(host, script, wsl_distro=distro)
        prep_stdin: bytes | None = None
        # Windows cmd.exe enforces an 8,191-char command line ceiling; normal prepare scripts
        # stay well below 7,000 chars inline, while oversized scripts stream to a remote temp
        # file via stdin and run `bash "$ps" </dev/null` so git never consumes script stdin.
        if len(prep_argv[-1]) > 7000:
            encoded_prep = base64.b64encode(script.encode("utf-8")).decode("ascii")
            bootstrap = "\n".join([
                "set -eu",
                'ps=$(mktemp "${TMPDIR:-/tmp}/hflow-prep.XXXXXX")',
                'trap \'rm -f "$ps"\' EXIT',
                f"printf '%s' {shlex.quote(encoded_prep)} | base64 -d > \"$ps\"",
                'bash "$ps" </dev/null',
            ]) + "\n"
            prep_argv = wsl_stdin_argv(host, distro)
            prep_stdin = bootstrap.encode("utf-8")
        try:
            proc = (
                self._run(prep_argv, timeout=180, input=prep_stdin)
                if prep_stdin is not None
                else self._run(prep_argv, timeout=180)
            )
        except Exception as exc:
            self._circuit_breaker.record_failure(host, "prepare_remote_worktree: ssh failed", aliases=node_aliases)
            return {**result, "error": str(exc) or "ssh failed", "circuit_recorded": True}
        code, stdout, _ = _proc_fields(proc)
        if code:
            error = _command_error(proc, "remote worktree preparation failed")
            # ssh itself exits 255, meaning the worker is unreachable and a bundle would fail too.
            if self_hub or not local_repo or code == 255 or not self._is_hub_connect_error(error):
                self._circuit_breaker.record_failure(host, f"prepare_remote_worktree: {error}", aliases=node_aliases)
                return {**result, "error": error, "circuit_recorded": True}
            try:
                sha = base_sha or self._commit_sha(local_repo, base_branch)
                bundled = self._prepare_remote_worktree_via_bundle(
                    host, local_repo, safe_slug, task, worker, branch, sha, wsl_distro=distro,
                )
            except Exception as exc:
                self._circuit_breaker.record_failure(
                    host, f"prepare_remote_worktree bundle fallback: {str(exc) or 'unknown error'}",
                    aliases=node_aliases,
                )
                return {
                    **result,
                    "error": f"{error}; bundle fallback failed: {str(exc) or 'unknown error'}",
                    "circuit_recorded": True,
                }
            if record_success:
                self._circuit_breaker.record_success(host, aliases=node_aliases)
            return {**result, **bundled}
        # ssh/git reached the host and completed: clear open circuit when invoked standalone
        # (combined launch passes record_success=False so tmux spawn failure cannot be masked).
        if record_success:
            self._circuit_breaker.record_success(host, aliases=node_aliases)
        lines = stdout.rstrip("\n").splitlines()
        push_remote_url = remote_url
        if self_hub and len(lines) >= 3 and _OBJECT_ID.fullmatch(lines[-3]) and lines[-2].startswith("/") and lines[-1].startswith("/"):
            sha, path, push_remote_url = lines[-3:]
        elif len(lines) >= 2 and _OBJECT_ID.fullmatch(lines[-2]) and lines[-1].startswith("/"):
            sha, path = lines[-2:]
        else:
            return {**result, "error": "remote worktree preparation returned no path or commit SHA"}
        if base_sha is not None and sha.lower() != base_sha.lower():
            return {**result, "error": f"expected baseline {base_sha}, got {sha}"}
        return {
            **result,
            "ok": True,
            "work_dir": path,
            "path": path,
            "worktree": path,
            "push_remote_url": push_remote_url,
            "base_sha": sha.lower(),
        }

    def _bundle_commit(self, local_repo: str, sha: str) -> bytes:
        """Bundle a commit and its history without creating a ref in the real repository."""
        objects = self._git(local_repo, "rev-parse", "--path-format=absolute", "--git-path", "objects")
        with tempfile.TemporaryDirectory(prefix="hflow-fleet-bundle-") as tmp:
            stage, bundle = Path(tmp) / "stage.git", Path(tmp) / "base.bundle"
            ref = "refs/heads/hflow-base"
            self._git(tmp, "init", "-q", "--bare", _object_format(sha), str(stage))
            info = stage / "objects" / "info"
            info.mkdir(parents=True, exist_ok=True)
            (info / "alternates").write_bytes(os.fsencode(objects) + b"\n")
            # An explicit --git-dir keeps this working under safe.bareRepository=explicit.
            git_dir = f"--git-dir={stage}"
            self._git(tmp, git_dir, "update-ref", ref, sha)
            self._git(tmp, git_dir, "bundle", "create", str(bundle), ref, timeout=_BUNDLE_TIMEOUT_SECS)
            return bundle.read_bytes()

    def _prepare_remote_worktree_via_bundle(
        self, host: str, local_repo: str, safe_slug: str, task: str, worker: str, branch: str,
        base_sha: str, *, wsl_distro: str = "",
    ) -> dict[str, Any]:
        """Create the worker checkout from a bundle on SSH stdin. Raises on failure."""
        sha = base_sha.lower()
        script = "\n".join(
            [
                "set -eu",
                f'dest="$HOME/.hflow-worktrees/{safe_slug}/{task}-{worker}"',
                f"sha={shlex.quote(sha)}",
                'mkdir -p "$dest"',
                f'if [ ! -e "$dest/.git" ]; then git init -q {_object_format(sha)} "$dest"; fi',
                'bundle=$(mktemp "$dest/.git/hflow-bundle.XXXXXXXX")',
                "trap 'rm -f \"$bundle\"' EXIT",
                "trap 'exit 1' HUP INT TERM",
                'cat > "$bundle"',
                'git -C "$dest" bundle unbundle "$bundle" >/dev/null',
                'rm -f "$bundle"',
                'git -C "$dest" rev-parse --verify "$sha^{commit}" >/dev/null',
                f'git -C "$dest" switch -q -C {shlex.quote(branch)} "$sha"',
                'test "$(git -C "$dest" rev-parse HEAD)" = "$sha"',
                _remote_warm_cache_hydration(safe_slug),
                'printf \'%s\\n%s\\n\' "$sha" "$dest"',
            ]
        )
        proc = self._run(
            _ssh_argv(host, script, wsl_distro=wsl_distro),
            timeout=_BUNDLE_TIMEOUT_SECS,
            input=self._bundle_commit(local_repo, sha),
        )
        code, stdout, _ = _proc_fields(proc)
        if code:
            raise RuntimeError(_command_error(proc, "remote bundle import failed"))
        lines = stdout.rstrip("\n").splitlines()
        if len(lines) < 2 or lines[-2] != sha or not lines[-1].startswith("/"):
            raise RuntimeError("remote bundle import returned no path or commit SHA")
        path = lines[-1]
        return {
            "ok": True, "work_dir": path, "path": path, "worktree": path,
            "push_remote_url": "", "transport": "bundle", "base_sha": sha,
        }

    def pull_remote_branch_bundle(
        self, local_repo: str, host: str, remote_dir: str, branch: str,
        *, base_sha: str = "", attempt_id: str = "", wsl_distro: str = "",
    ) -> dict[str, Any]:
        """Fetch HEAD of a bundle-transport worktree over SSH; same result as ``fetch_worker_branch``.

        ``branch`` only labels the local ref. The bundle is base64 encoded because Windows shells
        and text-mode runners can corrupt binary stdout.
        """
        label = re.sub(r"[^A-Za-z0-9_-]+", "-", attempt_id or branch).strip("-")[:80]
        ref = _BUNDLE_REFS + new_id(label)
        result = {"ok": False, "ref": "", "sha": "", "endpoint": f"{host}:{remote_dir}", "error": ""}
        work_path = remote_dir if remote_dir.startswith(("/", "~/")) else f"~/{remote_dir}"
        try:
            if base_sha and not _OBJECT_ID.fullmatch(base_sha):
                raise ValueError("base_sha must be a full commit SHA")
            revision = f"{base_sha}..HEAD" if base_sha else "HEAD"
            script = "\n".join(
                [
                    "set -eu",
                    f"dest={_remote_path(work_path)}",
                    'sha=$(git -C "$dest" rev-parse --verify "HEAD^{commit}")',
                    f'new=$(git -C "$dest" rev-list -n 1 {revision})',
                    f"printf '{_BUNDLE_HEAD}%s\\n' \"$sha\"",
                    # Git refuses to create an empty bundle, so an idle worker reports only its HEAD.
                    'if [ -z "$new" ]; then exit 0; fi',
                    'bundle=$(mktemp "$(git -C "$dest" rev-parse --absolute-git-dir)/hflow-bundle.XXXXXXXX")',
                    "trap 'rm -f \"$bundle\"' EXIT",
                    "trap 'exit 1' HUP INT TERM",
                    f'git -C "$dest" bundle create - {revision} > "$bundle"',
                    'base64 < "$bundle"',
                ]
            )
            distro = self._resolve_wsl_distro(host, wsl_distro)
            proc = self._run(_ssh_argv(host, script, wsl_distro=distro), timeout=_BUNDLE_TIMEOUT_SECS)
            code, stdout, _ = _proc_fields(proc)
            if code:
                raise RuntimeError(_command_error(proc, "remote bundle creation failed"))
            _, found, body = stdout.partition(_BUNDLE_HEAD)
            sha, _, payload = body.partition("\n")
            sha = sha.strip().lower()
            if not found or not _OBJECT_ID.fullmatch(sha):
                raise RuntimeError("remote bundle returned no commit SHA")
            encoded = "".join(payload.split())
            if encoded:
                with tempfile.TemporaryDirectory(prefix="hflow-fleet-bundle-") as tmp:
                    bundle = Path(tmp) / "worker.bundle"
                    bundle.write_bytes(base64.b64decode(encoded, validate=True))
                    self._git(local_repo, "fetch", "--no-tags", "--no-write-fetch-head", "--",
                              str(bundle), f"HEAD:{ref}", timeout=_BUNDLE_TIMEOUT_SECS)
            else:
                self._git(local_repo, "update-ref", ref, self._commit_sha(local_repo, sha))
            fetched = self._commit_sha(local_repo, ref)
            if fetched != sha:
                self._git(local_repo, "update-ref", "-d", ref)
                raise RuntimeError(f"fetched bundle HEAD {fetched} does not match remote HEAD {sha}")
        except Exception as exc:
            return {**result, "error": str(exc) or "worker bundle fetch failed"}
        return {**result, "ok": True, "ref": ref, "sha": sha}

    def fetch_worker_branch(
        self, local_repo: str, remote_url: str, branch: str, attempt_id: str = "",
    ) -> dict[str, Any]:
        """Fetch the worker commit into a fresh local ref and resolve its SHA."""
        label = re.sub(r"[^A-Za-z0-9_-]+", "-", attempt_id or branch).strip("-")[:80]
        ref = _ATTEMPT_REFS + new_id(label)
        source = branch if branch.startswith("refs/heads/") else f"refs/heads/{branch}"
        result = {"ok": False, "ref": "", "sha": "", "endpoint": remote_url, "error": ""}
        try:
            self._git(local_repo, "fetch", "--no-tags", "--no-write-fetch-head", "--",
                      remote_url, f"{source}:{ref}", timeout=120)
            sha = self._commit_sha(local_repo, ref)
        except Exception as exc:
            return {**result, "error": str(exc) or "worker fetch failed"}
        return {**result, "ok": True, "ref": ref, "sha": sha}

    def import_fetched_ref(
        self, local_work_dir: str, ref_name: str, target_branch: str | None = None,
    ) -> dict[str, Any]:
        """Materialize a fetched commit in a clean worktree and verify its HEAD."""
        result = {"ok": False, "ref": ref_name, "branch": target_branch, "sha": "", "error": ""}
        try:
            if not ref_name.startswith((_ATTEMPT_REFS, _BUNDLE_REFS)):
                raise ValueError("expected a ref returned by fetch_worker_branch or pull_remote_branch_bundle")
            self._git(local_work_dir, "check-ref-format", ref_name)
            sha = self._commit_sha(local_work_dir, ref_name)
            if self._git(local_work_dir, "status", "--porcelain", "--untracked-files=normal"):
                raise RuntimeError("target worktree has uncommitted changes")
            if target_branch is None:
                self._git(local_work_dir, "switch", "--detach", sha, timeout=120)
            else:
                branch = target_branch.removeprefix("refs/heads/")
                self._git(local_work_dir, "check-ref-format", f"refs/heads/{branch}")
                self._git(local_work_dir, "switch", "-C", branch, sha, timeout=120)
            head = self._commit_sha(local_work_dir, "HEAD")
            if head != sha:
                raise RuntimeError(f"imported HEAD {head} does not match fetched SHA {sha}")
        except Exception as exc:
            return {**result, "error": str(exc) or "worker import failed"}
        return {**result, "ok": True, "sha": sha}

    def cleanup_task_branches(
        self,
        slug: str,
        task_id: str,
        remote_hosts: list[tuple[str, str]] | None = None,
    ) -> dict[str, Any]:
        safe_slug = self.repo_slug(slug)
        task = _safe_piece(task_id, "task")
        errors: list[str] = []
        removed: list[str] = []
        base = self._validated_base()
        if base is None:
            errors.append("unsafe hub_base")
        else:
            bare = f"{base}/{safe_slug}.git"
            prefix = f"opc/{task}"
            script = "\n".join(
                [
                    "set +e",
                    (
                        "git --git-dir="
                        + bare
                        + " for-each-ref --format='%(refname:short)' refs/heads | while IFS= read -r b; do"
                    ),
                    '  case "$b" in',
                    f"    {prefix}|{prefix}/*)",
                    f"      git --git-dir={bare} branch -D \"$b\" || true",
                    "      ;;",
                    "  esac",
                    "done",
                    f'for d in "$HOME"/.hflow-worktrees/{safe_slug}/{task}-*; do',
                    '  [ -e "$d" ] || continue',
                    '  rm -rf "$d"',
                    "done",
                ]
            )
            try:
                proc = self._run(_ssh_argv(self.hub_host, script, wsl_distro=self._resolve_wsl_distro(self.hub_host)), timeout=60)
            except (OSError, subprocess.SubprocessError, TimeoutError, Exception) as exc:
                proc = None
                errors.append(str(exc))
            if proc is None and not errors:
                errors.append(f"hub {self.hub_host} cleanup failed")
            elif proc is not None:
                code, _stdout, stderr = _proc_fields(proc)
                if code != 0:
                    errors.append((stderr or "hub cleanup failed").strip())
            removed.append(f"~/.hflow-worktrees/{safe_slug}/{task}-*")

        for host, worker_name in remote_hosts or []:
            worker = _safe_piece(worker_name, "worker")
            rel = f".hflow-worktrees/{safe_slug}/{task}-{worker}"
            script = f'rm -rf "$HOME/{rel}"'
            try:
                proc = self._run(_ssh_argv(host, script, wsl_distro=self._resolve_wsl_distro(host)), timeout=30)
            except (OSError, subprocess.SubprocessError, TimeoutError, Exception) as exc:
                errors.append(f"{host}: {exc}")
                continue
            if proc is None:
                errors.append(f"{host}: ssh failed")
                continue
            code, _stdout, stderr = _proc_fields(proc)
            if code != 0:
                errors.append(f"{host}: {(stderr or 'rm failed').strip()}")
                continue
            removed.append(f"{host}:~/{rel}")

        return {
            "ok": not errors,
            "slug": safe_slug,
            "task_id": task,
            "hub_host": self.hub_host,
            "deleted_branch_prefix": f"opc/{task}/",
            "removed_worktrees": removed,
            "errors": errors,
        }


class RemoteTmuxExecutor:
    """SSH + detached tmux sessions with one result file per launch (supports POSIX and WSL2 nodes)."""

    _PATH_SUFFIX = 'export PATH="$PATH:$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin"'

    def __init__(
        self,
        run_cmd: RunCmd | None = None,
        wsl_distros: dict[str, str] | None = None,
        circuit_breaker: RemoteInfraCircuitBreaker | None = None,
    ):
        self._run_cmd = run_cmd
        self._launches: dict[tuple[str, str, str], tuple[str, str]] = {}
        self._wsl_distros: dict[str, str] = {
            str(k).strip(): str(v).strip()
            for k, v in (wsl_distros or {}).items()
            if str(k).strip() and str(v).strip()
        }
        self._circuit_breaker = (
            circuit_breaker if circuit_breaker is not None else default_remote_infra_circuit()
        )

    def _run(self, argv: Sequence[str], timeout: int, *, input: bytes | None = None) -> Any:
        return _call(self._run_cmd, argv, timeout, input=input)

    def _resolve_wsl_distro(self, host: str, wsl_distro: str = "") -> str:
        return _resolve_wsl_distro_for_host(host, wsl_distro, self._wsl_distros)

    def _ssh(self, host: str, remote_cmd: str, *, wsl_distro: str = "") -> list[str]:
        distro = self._resolve_wsl_distro(host, wsl_distro)
        return ssh_argv_for_node(host, remote_cmd, wsl_distro=distro)

    def spawn(
        self, host: str, session_name: str, work_dir: str, command: str, ready_file: str,
        attempt_id: str = "", push_command: str = "", *, wsl_distro: str = "",
        node: FleetNode | None = None,
    ) -> dict[str, Any]:
        """Run the command, then run the optional push only after runner success.

        ``node`` (when supplied) lets spawn refuse a Windows host that declares no usable
        ``wsl_distro`` instead of pushing a POSIX script into cmd.exe (see
        ``WINDOWS_MISSING_WSL_DISTRO``).
        """
        launch_id = new_id()
        label = re.sub(r"[^A-Za-z0-9_-]+", "-", attempt_id).strip("-")[:80]
        marker_name = f"done-{label + '-' if label else ''}{launch_id}.json"
        attempt_id = attempt_id or launch_id
        marker_dir = posixpath.dirname(ready_file)
        if not ready_file.startswith(("/", "~/")):
            marker_dir = posixpath.join(work_dir, marker_dir)
        done_file = posixpath.join(marker_dir, marker_name)
        if not done_file.startswith(("/", "~/")):
            done_file = f"~/{done_file}"
        log_file = f"{done_file}.log"
        result = {
            "ok": False, "host": host, "session": session_name, "attempt_id": attempt_id,
            "ready_file": done_file, "done_file": done_file, "log_file": log_file, "error": "",
        }
        push = []
        if push_command:
            push = [
                'if [ "$rc" -eq 0 ]; then',
                f'  bash -e -o pipefail -c {shlex.quote(push_command)} 2>&1 | tee -a "$tmp_log"',
                '  rc=${PIPESTATUS[0]}',
                "fi",
            ]
        inner = "\n".join(
            [
                "set +e",
                self._PATH_SUFFIX,
                'tmp_log=$(mktemp "${TMPDIR:-/tmp}/hflow-log.XXXXXX" 2>/dev/null || printf /dev/null)',
                f'bash -e -o pipefail -c {shlex.quote(command)} 2>&1 | tee "$tmp_log"',
                'rc=${PIPESTATUS[0]}',
                *push,
                f"log_file={_remote_path(log_file)}",
                'if [ "$tmp_log" != /dev/null ]; then',
                '  mv -f -- "$tmp_log" "$log_file" 2>/dev/null || { cp -f -- "$tmp_log" "$log_file" 2>/dev/null && rm -f -- "$tmp_log"; } || true',
                "fi",
                'ok=false',
                'if [ "$rc" -eq 0 ]; then ok=true; fi',
                f"done_file={_remote_path(done_file)}",
                'tmp=$(mktemp "${done_file}.XXXXXX") || exit 1',
                'trap \'rm -f -- "$tmp"\' EXIT',
                "printf '{\"exit_code\":%s,\"ok\":%s,\"attempt_id\":%s,\"push_ok\":%s}\\n' "
                f'\"$rc\" \"$ok\" {shlex.quote(json.dumps(attempt_id))} \"$ok\" > "$tmp" || exit 1',
                'mv -f -- "$tmp" "$done_file" || exit 1',
                # Only set for the stdin-script channel; inline launches leave it empty.
                '[ -n "${HFLOW_SPAWN_SCRIPT:-}" ] && rm -f -- "$HFLOW_SPAWN_SCRIPT" 2>/dev/null || true',
                'exit "$rc"',
            ]
        )
        work_path = work_dir if work_dir.startswith(("/", "~/")) else f"~/{work_dir}"
        resolve_arg = (wsl_distro or "").strip()
        if not resolve_arg and node is not None:
            resolve_arg = str(getattr(node, "wsl_distro", "") or "").strip()
        distro = self._resolve_wsl_distro(host, resolve_arg)
        if node is not None and not node.is_local and is_windows_os_name(node.os) and not _valid_wsl_distro(distro):
            return {
                **result,
                "error": f"{WINDOWS_MISSING_WSL_DISTRO}: {host} declares os=windows with no usable wsl_distro",
                "reason": WINDOWS_MISSING_WSL_DISTRO,
            }
        marker_dir_path = _remote_path(posixpath.dirname(done_file))
        remote = (
            f"{self._PATH_SUFFIX} && "
            f"mkdir -p -- {marker_dir_path} && "
            "tmux new-session -d -s "
            f"{shlex.quote(session_name)} -c {_remote_path(work_path)} "
            f"bash -lc {shlex.quote(inner)}"
        )
        argv, oversized = prepare_ssh_command(host, remote, wsl_distro=distro, control_master=False)
        stdin_text: str | None = None
        if oversized is not None:
            # The inline base64 one-liner would blow past Windows' 8191-char cmd.exe limit (or get
            # mangled by cmd/GBK); park the script on the remote side and launch tmux on the file.
            argv = wsl_stdin_argv(host, distro)
            stdin_text = self._spawn_bootstrap(inner, session_name, work_path, posixpath.dirname(done_file))
        node_aliases = (node.id, node.host_alias) if node is not None else ()
        try:
            proc = self._run(argv, 20, input=stdin_text.encode("utf-8") if stdin_text is not None else None)
        except Exception as exc:
            self._circuit_breaker.record_failure(host, f"tmux spawn: {str(exc) or 'ssh failed'}", aliases=node_aliases)
            return {**result, "error": str(exc) or "ssh failed", "circuit_recorded": True}
        if _proc_fields(proc)[0]:
            error = _command_error(proc, "tmux spawn failed")
            self._circuit_breaker.record_failure(host, f"tmux spawn: {error}", aliases=node_aliases)
            return {**result, "error": error, "circuit_recorded": True}
        self._circuit_breaker.record_success(host, aliases=node_aliases)
        self._launches[host, session_name, ready_file] = (done_file, attempt_id)
        return {**result, "ok": True}

    def _spawn_bootstrap(
        self, inner: str, session_name: str, work_path: str, done_dir: str,
    ) -> str:
        """Stdin script (``bash -s``) that parks ``inner`` in a 0700 temp file and starts tmux on it.

        The temp file is self-removing: ``inner`` carries the ``HFLOW_SPAWN_SCRIPT`` assignment
        prepended here and deletes that path before exiting.
        """
        encoded = base64.b64encode(inner.encode("utf-8")).decode("ascii")
        return "\n".join(
            [
                "set -eu",
                'sp=$(mktemp "${TMPDIR:-/tmp}/hflow-spawn.XXXXXX")',
                "printf 'HFLOW_SPAWN_SCRIPT=%q\\n' \"$sp\" > \"$sp\"",
                f"printf '%s' '{encoded}' | base64 -d >> \"$sp\"",
                'chmod 700 "$sp"',
                "printf -v sp_cmd 'bash %q' \"$sp\"",
                self._PATH_SUFFIX,
                f"mkdir -p -- {_remote_path(done_dir)}",
                f"tmux new-session -d -s {shlex.quote(session_name)} -c {_remote_path(work_path)} "
                'bash -lc "$sp_cmd"',
            ]
        )

    def poll(
        self, host: str, session_name: str, ready_file: str, attempt_id: str = "",
        *, wsl_distro: str = "",
    ) -> dict[str, Any]:
        """Poll the returned result file, or the original path on the spawning instance.

        A failed result carries the ANSI-free end of the worker log in ``log_tail`` and a one-line
        excerpt of it in ``error``.
        """
        done_file, known_attempt = self._launches.get((host, session_name, ready_file), (ready_file, ""))
        expected_attempt = attempt_id or known_attempt
        result = {
            "status": "ssh_unreachable", "ok": None, "exit_code": None,
            "attempt_id": expected_attempt, "push_ok": None, "error": "", "log_tail": "",
        }

        name = posixpath.basename(done_file)
        marker = _remote_path(done_file) if name.startswith("done-") and name.endswith(".json") else "''"
        session_q = shlex.quote(f"={session_name}")
        script = "\n".join(
            [
                self._PATH_SUFFIX,
                f"marker={marker}",
                "emit_result() {",
                '  result=$(cat -- "$marker") || return 1',
                "  printf '%s\\n' \"$result\"",
                '  case "$result" in',
                """    *'"ok":true,'*'"push_ok":true}'*) ;;""",
                '    *) if [ -f "$marker.log" ]; then',
                f"         echo {_LOG_TAIL_BEGIN}",
                '         tail -n 12 -- "$marker.log" | tail -c 4096',
                "       fi ;;",
                "  esac",
                "}",
                'if [ -f "$marker" ]; then',
                "  emit_result",
                f"elif tmux has-session -t {session_q} 2>/dev/null; then",
                "  echo HFLOW_RUNNING",
                'elif [ -f "$marker" ]; then',
                "  emit_result",
                "else",
                "  echo HFLOW_NO_RESULT",
                "fi",
            ]
        )
        try:
            proc = self._run(self._ssh(host, script, wsl_distro=wsl_distro), timeout=12)
        except Exception as exc:
            return {**result, "error": str(exc) or "ssh failed"}
        code, stdout, _ = _proc_fields(proc)
        if code:
            return {**result, "error": _command_error(proc, "remote status unavailable")}

        # Everything after the first sentinel is untrusted worker output, never a status token.
        status_text, _, log_tail = stdout.partition(_LOG_TAIL_BEGIN)
        lines = status_text.strip().splitlines()
        token = lines[-1] if lines else ""
        if token == "HFLOW_RUNNING":
            return {**result, "status": "running"}
        failed = {**result, "status": "failed", "ok": False}
        if token == "HFLOW_NO_RESULT":
            return {**failed, "error": "tmux session ended without a result"}
        try:
            marker_data = json.loads(token)
            if not isinstance(marker_data, dict):
                raise ValueError()
            marker_attempt = marker_data.get("attempt_id")
            rc = marker_data.get("exit_code")
            push_ok = marker_data.get("push_ok")
            if (not isinstance(marker_attempt, str) or not marker_attempt
                    or type(rc) is not int or type(push_ok) is not bool
                    or type(marker_data.get("ok")) is not bool):
                raise ValueError()
        except ValueError:
            return {**failed, "error": "invalid completion marker"}
        if expected_attempt and marker_attempt != expected_attempt:
            return {**failed, "error": "completion marker belongs to another attempt"}
        ok = rc == 0 and push_ok and marker_data["ok"]
        log_tail = "" if ok else _ANSI.sub("", log_tail).strip()
        error = "" if ok else "remote command or push failed"
        if log_tail:
            reason = "remote push failed" if rc == 0 and not push_ok else f"remote command failed (exit {rc})"
            error = f"{reason}: {_log_excerpt(log_tail)}"
        return {
            "status": "completed" if ok else "failed", "ok": ok, "exit_code": rc,
            "attempt_id": marker_attempt, "push_ok": push_ok, "error": error, "log_tail": log_tail,
        }

    def status(self, host: str, session_name: str, ready_file: str, *, wsl_distro: str = "") -> str:
        outcome = self.poll(host, session_name, ready_file, wsl_distro=wsl_distro)
        return {
            "completed": "READY", "running": "WORKING",
            "failed": "EXITED", "ssh_unreachable": "SSH_UNREACHABLE",
        }[outcome["status"]]

    def tail(self, host: str, session_name: str, lines: int = 40, *, wsl_distro: str = "") -> str:
        count = max(1, int(lines))
        remote = f"{self._PATH_SUFFIX} && tmux capture-pane -pJt {shlex.quote(session_name)} -S -{count}"
        try:
            proc = self._run(self._ssh(host, remote, wsl_distro=wsl_distro), timeout=12)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception):
            return ""
        if proc is None:
            return ""
        _code, stdout, _stderr = _proc_fields(proc)
        return stdout

    def read_log(
        self, host: str, session_name: str, ready_file: str, *, lines: int = 80, wsl_distro: str = "",
    ) -> str:
        """Read the persisted output log file written by `spawn()` (available even after tmux exits)."""
        done_file, _ = self._launches.get((host, session_name, ready_file), (ready_file, ""))
        if not done_file:
            return ""
        name = posixpath.basename(done_file)
        if not (name.startswith("done-") and name.endswith(".json")):
            return ""
        log_path = _remote_path(f"{done_file}.log")
        count = max(1, int(lines))
        remote = f'if [ -f {log_path} ]; then tail -n {count} -- {log_path}; fi'
        try:
            proc = self._run(self._ssh(host, remote, wsl_distro=wsl_distro), timeout=12)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception):
            return ""
        if proc is None:
            return ""
        code, stdout, _stderr = _proc_fields(proc)
        return stdout if code == 0 else ""

    def salvage_git_work(
        self,
        host: str,
        work_dir: str,
        clone_url: str,
        remote_branch: str,
        *,
        base_sha: str = "",
        wsl_distro: str = "",
        push: bool = True,
    ) -> dict[str, Any]:
        """Best-effort commit & push of partial remote work before quota failover tears down the checkout.

        ``push=False`` only commits, for bundle-transport checkouts that cannot reach the hub.
        """
        if not work_dir or not remote_branch or (push and not clone_url):
            return {"ok": False, "salvaged": False, "error": "missing remote git metadata"}
        work_path = work_dir if work_dir.startswith(("/", "~/")) else f"~/{work_dir}"
        base_q = shlex.quote(base_sha or "")
        push_cmd = shlex.join(["git", "push", "--", clone_url, f"HEAD:refs/heads/{remote_branch}"])
        excludes = ". ':(exclude)done-*.json' ':(exclude)done-*.json.log' ':(exclude)done-*.json.*' ':(exclude)ready'"
        script = "\n".join(
            [
                self._PATH_SUFFIX,
                f"cd -- {_remote_path(work_path)} || exit 1",
                f'dirty=$(git status --porcelain --untracked-files=all -- {excludes} 2>/dev/null || true)',
                'if [ -n "$dirty" ]; then',
                f"  git add -A -- {excludes} || exit 1",
                "  if ! git diff --cached --quiet; then",
                "    git -c user.name=hflow -c user.email=hflow@local "
                'commit --no-verify -qm "chore(hflow): salvage partial work before quota failover" || exit 1',
                "  fi",
                "fi",
                "head_sha=$(git rev-parse --verify HEAD 2>/dev/null) || exit 1",
                f'if [ -n {base_q} ] && [ "$head_sha" = {base_q} ]; then',
                "  echo HFLOW_NO_CHANGES",
                "  exit 0",
                "fi",
                *([f"{push_cmd} || exit 1"] if push else []),
                "echo HFLOW_SALVAGED",
            ]
        )
        try:
            proc = self._run(self._ssh(host, script, wsl_distro=wsl_distro), timeout=30)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception) as exc:
            return {"ok": False, "salvaged": False, "error": str(exc) or "ssh failed"}
        if proc is None:
            return {"ok": False, "salvaged": False, "error": "ssh failed"}
        code, stdout, stderr = _proc_fields(proc)
        if code != 0:
            return {"ok": False, "salvaged": False, "error": (stderr or stdout or "salvage failed").strip()}
        lines = stdout.strip().splitlines()
        token = lines[-1] if lines else ""
        return {"ok": True, "salvaged": token == "HFLOW_SALVAGED", "error": ""}

    def send(self, host: str, session_name: str, text: str, *, wsl_distro: str = "") -> bool:
        session_q = shlex.quote(session_name)
        remote = (
            f"{self._PATH_SUFFIX} && "
            f"tmux send-keys -t {session_q} -l -- {shlex.quote(text)} && "
            f"tmux send-keys -t {session_q} Enter"
        )
        try:
            proc = self._run(self._ssh(host, remote, wsl_distro=wsl_distro), timeout=12)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception):
            return False
        if proc is None:
            return False
        code, _stdout, _stderr = _proc_fields(proc)
        return code == 0

    def kill(self, host: str, session_name: str, *, wsl_distro: str = "") -> bool:
        session_q = shlex.quote(f"={session_name}")
        remote = (
            f"{self._PATH_SUFFIX}; "
            f"err=$(tmux kill-session -t {session_q} 2>&1); rc=$?; "
            'if [ "$rc" -eq 0 ]; then exit 0; fi; '
            'case "$err" in '
            '*"can\'t find session"*|*"no server running"*|*"no such file or directory"*|*"failed to connect to server"*) '
            "exit 0 ;; "
            '*) printf "%s\\n" "$err" >&2; exit "$rc" ;; '
            "esac"
        )
        try:
            proc = self._run(self._ssh(host, remote, wsl_distro=wsl_distro), timeout=12)
        except (OSError, subprocess.SubprocessError, TimeoutError, Exception):
            return False
        if proc is None:
            return False
        code, _stdout, _stderr = _proc_fields(proc)
        return code == 0


_INSTALL_HFLOW = r"""set -eu
target="$dir/hflow"
backup="$target.prev"
backup_tmp="$stage.prev"
lock="$dir/.hflow-sync.lock"
installed=0
backed_up=0
mkdir -- "$lock" || { echo "could not acquire hflow installation lock" >&2; exit 1; }
cleanup() {
    rc=$?
    if [ "$rc" -ne 0 ] && [ "$installed" -eq 1 ]; then
        if [ "$backed_up" -eq 1 ]; then
            cp -p -- "$backup" "$backup_tmp" && mv -f -- "$backup_tmp" "$target" ||
                echo "could not restore $backup" >&2
        else
            rm -f -- "$target"
        fi
    fi
    rm -f -- "$stage" "$backup_tmp"
    rmdir -- "$lock"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
verify_hash() {
    if command -v sha256sum >/dev/null 2>&1; then
        digest=$(sha256sum < "$1") || exit 1
    else
        digest=$(shasum -a 256 < "$1") || exit 1
    fi
    digest=${digest%% *}
    printf 'HFLOW_SHA256=%s\n' "$digest"
    [ "$digest" = "$expected" ] || exit 42
}
verify_hash "$stage"
chmod +x "$stage"
if [ -e "$target" ]; then
    test -f "$target"
    test ! -d "$backup"
    cp -p -- "$target" "$backup_tmp"
    mv -f -- "$backup_tmp" "$backup"
    backed_up=1
    printf 'HFLOW_ROLLBACK=%s\n' "$backup"
fi
installed=1
mv -f -- "$stage" "$target"
verify_hash "$target"
version=$("$target" --version) || { echo "hflow --version failed" >&2; exit 1; }
test -n "$version" || { echo "hflow --version produced no output" >&2; exit 1; }
printf 'HFLOW_VERSION=%s\n' "$version"
"""


def sync_hflow_to_nodes(
    hflow_bin: str,
    nodes: list[FleetNode],
    run_cmd: RunCmd | None = None,
) -> dict[str, dict[str, Any]]:
    """Stage and verify a single-file hflow installation on each remote node (POSIX and WSL2)."""
    summary: dict[str, dict[str, Any]] = {}
    source = Path(hflow_bin).expanduser().absolute()
    sha = ""
    source_error = ""
    source_bytes: bytes | None = None
    try:
        sha = sha256_file(source)
    except OSError as exc:
        source_error = str(exc)

    for node in nodes:
        if node.is_local:
            continue
        host = node.host_alias
        wsl_distro = (node.wsl_distro or "").strip()
        result = {
            "ok": False, "status": "failed", "sha256": sha, "remote_sha256": "",
            "remote_version": "", "rollback_path": "", "error": "",
        }
        summary[host] = result
        if not node.online:
            result.update(status="offline", error="offline")
            continue
        if source_error:
            result["error"] = source_error
            continue
        stage = f".hflow-{new_id()}.tmp"
        uploaded = False
        connected = False
        try:
            if wsl_distro:
                if source_bytes is None:
                    source_bytes = source.read_bytes()
                stream_cmd = f'mkdir -p "$HOME/.local/bin" && cat > "$HOME/.local/bin/{stage}"'
                stream_argv = ssh_argv_for_node(host, stream_cmd, wsl_distro=wsl_distro)
                proc = _call(run_cmd, stream_argv, 60, input=source_bytes)
                code, _, _ = _proc_fields(proc)
                if proc is not None and code != 255:
                    connected = True
                    uploaded = True  # Remote shell was reached; a failed stream may leave a partial file.
                if code:
                    if proc is None or code == 255:
                        result["status"] = "offline"
                    result["error"] = _command_error(proc, "wsl stdin upload failed")
                    continue
            else:
                proc = _call(run_cmd, _ssh_argv(host, 'mkdir -p "$HOME/.local/bin"'), 20)
                code, _, _ = _proc_fields(proc)
                if code:
                    if proc is None or code == 255:
                        result["status"] = "offline"
                    result["error"] = _command_error(proc, "remote mkdir failed")
                    continue
                connected = True

                uploaded = True  # A failed upload can still leave a partial file.
                proc = _call(run_cmd, _scp_argv(str(source), f"{host}:~/.local/bin/{stage}"), 60)
                code, _, _ = _proc_fields(proc)
                if code:
                    if code == 255:
                        result["status"] = "offline"
                    result["error"] = _command_error(proc, "scp failed")
                    continue

            install = (
                'export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"\n'
                'dir="$HOME/.local/bin"\n'
                f'stage="$dir/{stage}"\n'
                f"expected={sha}\n"
                + _INSTALL_HFLOW
            )
            if wsl_distro:
                install_argv = ssh_argv_for_node(host, install, wsl_distro=wsl_distro)
            else:
                install_argv = _ssh_argv(host, f"sh -c {shlex.quote(install)}")
            proc = _call(run_cmd, install_argv, 30)
            code, stdout, _ = _proc_fields(proc)
            for line in stdout.splitlines():
                key, _, value = line.partition("=")
                if key == "HFLOW_SHA256":
                    result["remote_sha256"] = value
                elif key == "HFLOW_ROLLBACK":
                    result["rollback_path"] = value
                elif key == "HFLOW_VERSION":
                    result["remote_version"] = value.strip()
            if code == 42 or (code == 0 and result["remote_sha256"] != sha):
                result.update(status="checksum_mismatch", error="remote SHA-256 did not match local SHA-256")
                continue
            if code or not result["remote_version"]:
                if proc is None or code == 255:
                    result["status"] = "offline"
                result["error"] = _command_error(proc, "remote hflow installation or version check failed")
                continue
            result.update(ok=True, status="synced")
        except (TimeoutError, subprocess.TimeoutExpired) as exc:
            if not connected:
                result["status"] = "offline"
            result["error"] = str(exc) or "sync timed out"
        except Exception as exc:
            result["error"] = str(exc) or "sync failed"
        finally:
            if uploaded and not result["ok"]:
                try:
                    cleanup_argv = ssh_argv_for_node(
                        host,
                        f'rm -f -- "$HOME/.local/bin/{stage}"',
                        wsl_distro=wsl_distro,
                    )
                    _call(run_cmd, cleanup_argv, 10)
                except Exception:
                    pass
    return summary
