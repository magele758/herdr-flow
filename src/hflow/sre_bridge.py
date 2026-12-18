"""Best-effort SRE alert webhook bridge (herdr-flow -> AegisFleet /webhooks/alert).

Pure stdlib Python 3.10+. Sends sanitized, edge-triggered compute-pool infrastructure
signals (circuit breaker open/recovery, remote_env_error, doctor unhealthy nodes) to
an external SRE control plane with bounded requests and no secrets in config.json.
"""

from __future__ import annotations

from collections import deque
import ctypes
from dataclasses import dataclass
from datetime import datetime, timezone
import errno
from http.client import HTTPException
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import sys
from sys import float_info
import threading
import time
from typing import Any, Callable, Mapping, Sequence
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener, getproxies, proxy_bypass

from .contracts import DEFAULT_SRE_TOKEN_ENV, new_id, sre_webhook_config, utc_now_iso

MAX_SUMMARY_CHARS = 320
MAX_PAYLOAD_BYTES = 8192
DEFAULT_MAX_QUEUE_SIZE = 128
NON_ALERT_DOCTOR_ISSUES: frozenset[str] = frozenset({"slots_full"})
_CIRCUIT_SYMPTOM = "compute.remote_env_error"
_REDACTED = "[REDACTED]"
_WORKER_IDLE_TIMEOUT_SECS = 30.0
_DARWIN_ACL_TYPE_EXTENDED = 0x00000100
_DARWIN_ACL_FIRST_ENTRY = 0
_XATTR_UNSUPPORTED_ERRNOS: frozenset[int] = frozenset(
    code
    for name in ("ENOTSUP", "EOPNOTSUPP", "ENOSYS", "ENODATA")
    if (code := getattr(errno, name, None)) is not None
)
_DARWIN_ACL_LOCK = threading.Lock()
_DARWIN_ACL_FUNCS: tuple[Any, Any, Any] | None | bool = None
_ENV_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_BARE_BEARER = re.compile(r"\b(Bearer\s+)[^\s,;\"'<>]+", re.IGNORECASE)
_API_KEY = re.compile(r"\b(?:sk-|ghp_)[A-Za-z0-9_-]+", re.IGNORECASE)
_ASSIGNMENT_SECRET = re.compile(
    r'''(\b(?:token|password)\b["']?\s*(?:=|:)\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s&,;]+)''',
    re.IGNORECASE | re.DOTALL,
)
_URL_USERINFO = re.compile(r"([a-z][a-z0-9+.-]*://)[^\s/?#]+@", re.IGNORECASE)


@dataclass(frozen=True)
class SreAlertResult:
    ok: bool
    skipped: bool = False
    status_code: int = 0
    event_id: str = ""
    error: str = ""
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "skipped": self.skipped,
            "status_code": self.status_code,
            "event_id": self.event_id,
            "error": self.error,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class _QueuedAlert:
    key: tuple[str, str]
    host_alias: str
    symptom_class: str
    event_id: str
    summary: str
    status: str
    severity: str
    labels: Mapping[str, Any] | None
    metrics: Mapping[str, Any] | None
    clear_open_on_failure: bool
    prev_done: threading.Event | None
    done: threading.Event
    cfg: Mapping[str, Any] | None = None
    token: str = ""


def _darwin_acl_funcs() -> tuple[Any, Any, Any] | None:
    global _DARWIN_ACL_FUNCS
    if _DARWIN_ACL_FUNCS is False:
        return None
    if _DARWIN_ACL_FUNCS is not None:
        return _DARWIN_ACL_FUNCS
    with _DARWIN_ACL_LOCK:
        if _DARWIN_ACL_FUNCS is False:
            return None
        if _DARWIN_ACL_FUNCS is not None:
            return _DARWIN_ACL_FUNCS
        try:
            lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
            acl_get_fd_np = lib.acl_get_fd_np
            acl_get_fd_np.argtypes = [ctypes.c_int, ctypes.c_int]
            acl_get_fd_np.restype = ctypes.c_void_p

            acl_get_entry = lib.acl_get_entry
            acl_get_entry.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.POINTER(ctypes.c_void_p)]
            acl_get_entry.restype = ctypes.c_int

            acl_free = lib.acl_free
            acl_free.argtypes = [ctypes.c_void_p]
            acl_free.restype = ctypes.c_int
        except (OSError, AttributeError):
            _DARWIN_ACL_FUNCS = False
            return None
        _DARWIN_ACL_FUNCS = (acl_get_fd_np, acl_get_entry, acl_free)
        return _DARWIN_ACL_FUNCS


def _fd_has_extended_acl(fd: int) -> bool:
    listxattr = getattr(os, "listxattr", None)
    if listxattr is not None:
        try:
            attrs = listxattr(fd)
        except OSError as exc:
            if exc.errno not in _XATTR_UNSUPPORTED_ERRNOS:
                return True
            attrs = ()
        for attr in attrs:
            name = attr.decode("utf-8", "ignore") if isinstance(attr, bytes) else str(attr)
            if name == "com.apple.system.Security":
                return True

    if sys.platform == "darwin":
        funcs = _darwin_acl_funcs()
        if funcs is not None:
            acl_get_fd_np, acl_get_entry, acl_free = funcs
            acl = acl_get_fd_np(fd, _DARWIN_ACL_TYPE_EXTENDED)
            if acl:
                try:
                    entry = ctypes.c_void_p()
                    if acl_get_entry(acl, _DARWIN_ACL_FIRST_ENTRY, ctypes.byref(entry)) == 0:
                        return True
                finally:
                    acl_free(acl)
    return False


def resolve_sre_token(cfg: Mapping[str, Any] | None = None, *, env: Mapping[str, str] | None = None) -> str:
    """Read the Bearer token from the environment or a private regular file."""
    cfg = cfg if cfg is not None else sre_webhook_config()
    token_env = cfg.get("token_env") or DEFAULT_SRE_TOKEN_ENV
    token = (env if env is not None else os.environ).get(token_env, "").strip()
    if token:
        return token
    if not cfg.get("token_file"):
        return ""

    try:
        path = Path(cfg["token_file"]).expanduser()
        # Validate the opened file itself. Nonblocking open also avoids waiting on a FIFO.
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        try:
            mode = os.fstat(fd).st_mode
            if not stat.S_ISREG(mode) or (os.name == "posix" and mode & 0o077):
                return ""
            if _fd_has_extended_acl(fd):
                return ""
            with os.fdopen(fd, encoding="utf-8-sig", closefd=False) as stream:
                lines = [line for line in map(str.strip, stream) if line and not line.startswith("#")]
        finally:
            os.close(fd)
    except (OSError, RuntimeError, ValueError):
        return ""

    for line in lines:
        key, sep, value = line.removeprefix("export ").partition("=")
        if sep and key.strip() == token_env:
            return _unquote(value.strip())
    if len(lines) == 1:
        key, sep, value = lines[0].removeprefix("export ").partition("=")
        # A raw token can have trailing '=' padding. Other keys are not a token source.
        if not (sep and _ENV_KEY.fullmatch(key.strip()) and value.strip("=")):
            return _unquote(lines[0])
    return ""


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1].strip()
    return value


def map_sre_target(host_alias: str, node_map: Mapping[str, str] | None = None) -> tuple[str, str]:
    """Map an SSH host alias to a canonical (host_name, target_ref) pair."""
    alias = (host_alias or "unknown").strip() or "unknown"
    mapped = str((node_map or {}).get(alias) or "").strip() or alias
    if mapped.startswith("host:"):
        parts = mapped[len("host:"):].split("/")
        if (
            len(parts) == 3
            and all(
                part
                and part != "."
                and ":" not in part
                and ".." not in part
                and not any(ch.isspace() for ch in part)
                for part in parts
            )
        ):
            return parts[2], mapped
        return alias, alias
    if ":" in mapped or "/" in mapped:
        return alias, alias
    return mapped, mapped


def sanitize_summary(text: str, *, max_chars: int = MAX_SUMMARY_CHARS) -> str:
    """Redact potential credentials and bound summary text length."""
    cleaned = _URL_USERINFO.sub(rf"\g<1>{_REDACTED}@", str(text or ""))
    cleaned = _BARE_BEARER.sub(rf"\g<1>{_REDACTED}", cleaned)
    cleaned = _ASSIGNMENT_SECRET.sub(rf"\g<1>{_REDACTED}", cleaned)
    cleaned = _API_KEY.sub(_REDACTED, cleaned)
    return " ".join(cleaned.split())[:max(0, max_chars)]


def _observed_at_utc(value: str) -> str:
    if value:
        try:
            stamp = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            return stamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        except (ValueError, OverflowError):
            pass
    return utc_now_iso()


def _encode_payload(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(payload, allow_nan=False).encode("utf-8")


def _fit_payload(payload: dict[str, Any], required_labels: dict[str, str]) -> None:
    if len(_encode_payload(payload)) <= MAX_PAYLOAD_BYTES:
        return

    summary = payload["raw_summary"]
    payload["raw_summary"] = ""
    if len(_encode_payload(payload)) > MAX_PAYLOAD_BYTES:
        # Optional metadata can exhaust the budget even with an empty summary.
        payload["labels"] = required_labels
        payload["metrics"] = {}
        if len(_encode_payload(payload)) > MAX_PAYLOAD_BYTES:
            raise ValueError("Required webhook fields exceed the payload size limit")

    low, high = 0, len(summary)
    while low < high:
        mid = (low + high + 1) // 2
        payload["raw_summary"] = summary[:mid]
        if len(_encode_payload(payload)) <= MAX_PAYLOAD_BYTES:
            low = mid
        else:
            high = mid - 1
    payload["raw_summary"] = summary[:low]


def build_alert_payload(
    *,
    host_alias: str,
    symptom_class: str,
    status: str = "firing",
    severity: str = "warning",
    summary: str = "",
    event_id: str = "",
    node_map: Mapping[str, str] | None = None,
    labels: Mapping[str, Any] | None = None,
    metrics: Mapping[str, Any] | None = None,
    observed_at: str = "",
) -> dict[str, Any]:
    """Build an AegisFleet-compatible generic alert webhook payload."""
    if status not in ("firing", "resolved") or severity not in ("warning", "info", "critical"):
        raise ValueError("Invalid webhook status or severity")
    host_name, target_ref = map_sre_target(host_alias, node_map)
    required_labels = {"producer": "herdr-flow", "node_alias": str(host_alias or "").strip()}
    if event_id:
        required_labels["event_id"] = str(event_id)
    clean_labels = dict(required_labels)
    for key, value in (labels or {}).items():
        key, value = str(key).strip(), str(value).strip()
        if key and value and key not in required_labels:
            clean_labels[key] = value
    clean_metrics: dict[str, int | float] = {}
    for key, value in (metrics or {}).items():
        if (isinstance(value, (int, float)) and not isinstance(value, bool)
                and -float_info.max <= value <= float_info.max):
            clean_metrics[str(key)] = value
    payload = {
        "source": "herdr-flow",
        "status": status,
        "severity": severity,
        "plane": "host",
        "target_ref": target_ref,
        "host_name": host_name,
        "symptom_class": symptom_class,
        "raw_summary": sanitize_summary(summary or f"{symptom_class} on {host_name}"),
        "observed_at": _observed_at_utc(observed_at),
        "labels": clean_labels,
        "metrics": clean_metrics,
    }
    _fit_payload(payload, required_labels)
    return payload


class _NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # Keep the bearer credential on the configured endpoint.
        return None


def _split_host_port(hostport: str) -> tuple[str, str]:
    text = str(hostport or "").strip()
    if not text:
        return "", ""
    if text.startswith("["):
        end = text.find("]")
        if end == -1:
            return text.strip("[]"), ""
        host = text[1:end]
        rest = text[end + 1:]
        return host, rest[1:] if rest.startswith(":") else ""
    if text.count(":") == 1:
        host, port = text.split(":", 1)
        return host, port
    return text, ""


def _matches_no_proxy_entry(req_host: str, req_port: str, entry: str) -> bool:
    token = entry.strip()
    if not token:
        return False
    if token == "*":
        return True
    if "/" in token:
        try:
            addr = ipaddress.ip_address(req_host)
            net = ipaddress.ip_network(token, strict=False)
            return addr in net
        except ValueError:
            return False
    entry_host, entry_port = _split_host_port(token)
    if entry_port and req_port and entry_port != req_port:
        return False
    if entry_port and not req_port:
        return False
    target = entry_host.lower().rstrip(".")
    host_l = req_host.lower().rstrip(".")
    if not target:
        return False
    if target.startswith("."):
        return host_l == target[1:] or host_l.endswith(target)
    return host_l == target or host_l.endswith("." + target)


def _proxies_from_env(env: Mapping[str, str]) -> dict[str, str]:
    proxies: dict[str, str] = {}
    for key, value in env.items():
        name = key.lower()
        if not name.endswith("_proxy"):
            continue
        scheme = name[:-6]
        if not scheme:
            continue
        cleaned = str(value or "").strip()
        if cleaned:
            proxies[scheme] = cleaned
        elif scheme in proxies:
            del proxies[scheme]
    return proxies


def _should_bypass_proxy(
    hostport: str,
    *,
    env: Mapping[str, str] | None = None,
    extra_no_proxy: str = "",
) -> bool:
    req_host, req_port = _split_host_port(hostport)
    if not req_host:
        return False
    parts: list[str] = []
    source = env if env is not None else os.environ
    for raw in (source.get("NO_PROXY"), source.get("no_proxy"), extra_no_proxy):
        if raw:
            parts.extend(str(raw).split(","))
    if any(_matches_no_proxy_entry(req_host, req_port, item) for item in parts):
        return True
    if env is None and proxy_bypass(hostport):
        return True
    return False


class _CidrAwareProxyHandler(ProxyHandler):
    """ProxyHandler that honors IPv4/IPv6 CIDR entries in NO_PROXY and system exceptions."""

    def __init__(self, *, env: Mapping[str, str] | None = None) -> None:
        self._env = env
        proxies = _proxies_from_env(env) if env is not None else getproxies()
        self._extra_no_proxy = str(proxies.get("no") or "")
        super().__init__({k: v for k, v in proxies.items() if k != "no"})

    def proxy_open(self, req, proxy, type):
        if req.host and _should_bypass_proxy(
            req.host, env=self._env, extra_no_proxy=self._extra_no_proxy,
        ):
            return None
        return super().proxy_open(req, proxy, type)


class SreReporter:
    """Thread-safe, best-effort, edge-triggered SRE alert webhook reporter."""

    def __init__(
        self,
        config: Mapping[str, Any] | None = None,
        *,
        opener: Callable[..., Any] | None = None,
        env: Mapping[str, str] | None = None,
        max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE,
    ) -> None:
        self._explicit_config = dict(config) if config is not None else None
        self._env = env
        self._opener = opener if opener is not None else self._default_open
        self._max_queue_size = max(1, int(max_queue_size))
        self._lock = threading.Lock()
        self._queue_cv = threading.Condition(self._lock)
        self._open_events: dict[tuple[str, str], str] = {}
        self._queue: deque[_QueuedAlert] = deque()
        self._in_flight_async: int = 0
        self._worker_thread: threading.Thread | None = None
        self._key_tail: dict[tuple[str, str], threading.Event] = {}
        self._stats = {"sent": 0, "failed": 0, "suppressed": 0}

    def _default_open(self, request: Request, *, timeout: float) -> Any:
        opener = build_opener(_CidrAwareProxyHandler(env=self._env), _NoRedirects())
        return opener.open(request, timeout=timeout)

    def current_config(self) -> dict[str, Any]:
        if self._explicit_config is not None:
            return sre_webhook_config({"sre_webhook": self._explicit_config})
        return sre_webhook_config()

    def stats(self) -> dict[str, int]:
        with self._lock:
            return self._stats.copy()

    def flush(self, timeout: float = 5.0) -> bool:
        """Wait until all queued and in-flight async alerts finish, or until timeout."""
        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._queue_cv:
            while self._queue or self._in_flight_async > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._queue_cv.wait(timeout=remaining)
            return True

    def _ensure_worker_locked(self) -> None:
        if self._worker_thread is None or not self._worker_thread.is_alive():
            thread = threading.Thread(
                target=self._worker_loop,
                name="hflow-sre-reporter",
                daemon=True,
            )
            self._worker_thread = thread
            thread.start()

    def _worker_loop(self) -> None:
        current = threading.current_thread()
        while True:
            with self._queue_cv:
                if not self._queue:
                    deadline = time.monotonic() + _WORKER_IDLE_TIMEOUT_SECS
                    while not self._queue:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            if self._worker_thread is current:
                                self._worker_thread = None
                            return
                        self._queue_cv.wait(timeout=remaining)
                item = self._queue.popleft()
                self._in_flight_async += 1

            result: SreAlertResult | None = None
            try:
                if item.prev_done is not None:
                    item.prev_done.wait()
                cfg = item.cfg
                token: str | SreAlertResult = item.token
                if cfg is None:
                    cfg = self.current_config()
                    token = self._token_for(cfg)
                if isinstance(token, SreAlertResult):
                    result = token
                else:
                    result = self._post(
                        cfg,
                        token,
                        host_alias=item.host_alias,
                        symptom_class=item.symptom_class,
                        event_id=item.event_id,
                        summary=item.summary,
                        status=item.status,
                        severity=item.severity,
                        labels=item.labels,
                        metrics=item.metrics,
                    )
            except Exception:
                with self._lock:
                    self._stats["failed"] += 1
            finally:
                try:
                    with self._queue_cv:
                        if item.clear_open_on_failure and (result is None or not result.ok):
                            if self._open_events.get(item.key) == item.event_id:
                                del self._open_events[item.key]
                        if self._key_tail.get(item.key) is item.done:
                            del self._key_tail[item.key]
                        item.done.set()
                        self._in_flight_async -= 1
                        self._queue_cv.notify_all()
                finally:
                    item.done.set()

    def _token_for(self, cfg: Mapping[str, Any]) -> str | SreAlertResult:
        if not cfg["enabled"] or not cfg["url"]:
            return SreAlertResult(ok=False, skipped=True, reason="disabled")
        token = resolve_sre_token(cfg, env=self._env)
        if not token:
            return SreAlertResult(ok=False, skipped=True, reason="missing_token")
        return token

    def _post(
        self,
        cfg: Mapping[str, Any],
        token: str,
        *,
        host_alias: str,
        symptom_class: str,
        event_id: str = "",
        summary: str = "",
        status: str = "firing",
        severity: str = "warning",
        labels: Mapping[str, Any] | None = None,
        metrics: Mapping[str, Any] | None = None,
    ) -> SreAlertResult:
        event_id = event_id or new_id("hf-sre")
        try:
            if not token.isascii() or not token.isprintable() or " " in token:
                raise ValueError("Invalid Bearer token")
            _, target_ref = map_sre_target(host_alias, cfg["node_map"])
            safe_alias = (host_alias or "").strip().replace(token, _REDACTED)
            safe_target = target_ref.replace(token, _REDACTED)
            safe_labels = {
                key: str(value).replace(token, _REDACTED) for key, value in (labels or {}).items()
            }
            payload = build_alert_payload(
                host_alias=safe_alias,
                symptom_class=symptom_class,
                event_id=event_id,
                summary=summary.replace(token, _REDACTED),
                status=status,
                severity=severity,
                node_map={safe_alias or "unknown": safe_target},
                labels=safe_labels,
                metrics=metrics,
            )
            request = Request(
                cfg["url"],
                data=_encode_payload(payload),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            request.add_unredirected_header("Authorization", f"Bearer {token}")
            with self._opener(request, timeout=cfg["timeout_secs"]) as response:
                status_code = getattr(response, "status", None)
                if status_code is None:
                    status_code = response.getcode()
        except HTTPError as exc:
            status_code = exc.code
            try:
                exc.close()
            except (OSError, ValueError):
                pass
        except (HTTPException, OSError, ValueError):
            # Transport failures can contain URL, headers or input text. Return a fixed message.
            status_code = 0

        ok = 200 <= status_code < 300
        with self._lock:
            self._stats["sent" if ok else "failed"] += 1
        if ok:
            return SreAlertResult(ok=True, status_code=status_code, event_id=event_id)
        if status_code:
            return SreAlertResult(
                ok=False, status_code=status_code, event_id=event_id,
                error=f"Webhook HTTP {status_code}", reason="http_error",
            )
        return SreAlertResult(
            ok=False, event_id=event_id, error="Webhook request failed", reason="request_failed",
        )

    def report_circuit_opened(
        self,
        host_alias: str,
        error: str,
        *,
        cooldown_secs: int = 300,
        failure_domain: str = "remote_env_error",
        repo_slug: str = "",
        slot: int | None = None,
        async_send: bool = False,
    ) -> SreAlertResult:
        cfg: dict[str, Any] | None = None
        token: str = ""
        if not async_send:
            cfg = self.current_config()
            resolved = self._token_for(cfg)
            if isinstance(resolved, SreAlertResult):
                return resolved
            token = resolved

        key = ((host_alias or "").strip() or "unknown", _CIRCUIT_SYMPTOM)
        labels = {"failure_domain": failure_domain, "repo_slug": repo_slug}
        if slot is not None:
            labels["slot"] = str(slot)
        summary = str(error or "")
        metrics = {"cooldown_secs": cooldown_secs}

        with self._queue_cv:
            existing_id = self._open_events.get(key)
            if existing_id:
                self._stats["suppressed"] += 1
                return SreAlertResult(ok=True, skipped=True, event_id=existing_id, reason="already_open")

            event_id = new_id("hf-sre")
            if async_send:
                if len(self._queue) >= self._max_queue_size:
                    self._stats["failed"] += 1
                    return SreAlertResult(
                        ok=False,
                        skipped=False,
                        event_id=event_id,
                        error="SRE alert queue full",
                        reason="queue_full",
                    )
                self._open_events[key] = event_id
                prev_done = self._key_tail.get(key)
                done = threading.Event()
                self._key_tail[key] = done
                self._queue.append(_QueuedAlert(
                    key=key,
                    host_alias=host_alias,
                    symptom_class=_CIRCUIT_SYMPTOM,
                    event_id=event_id,
                    summary=summary,
                    status="firing",
                    severity="warning",
                    labels=labels,
                    metrics=metrics,
                    clear_open_on_failure=True,
                    prev_done=prev_done,
                    done=done,
                ))
                self._ensure_worker_locked()
                self._queue_cv.notify_all()
                return SreAlertResult(ok=True, skipped=False, status_code=0, event_id=event_id, reason="queued")

            self._open_events[key] = event_id
            prev_done = self._key_tail.get(key)
            done = threading.Event()
            self._key_tail[key] = done

        assert cfg is not None
        result: SreAlertResult | None = None
        try:
            if prev_done is not None:
                prev_done.wait()
            result = self._post(
                cfg,
                token,
                host_alias=host_alias,
                symptom_class=_CIRCUIT_SYMPTOM,
                event_id=event_id,
                summary=summary,
                labels=labels,
                metrics=metrics,
            )
            return result
        finally:
            try:
                with self._lock:
                    if result is None or not result.ok:
                        if self._open_events.get(key) == event_id:
                            del self._open_events[key]
                    if self._key_tail.get(key) is done:
                        del self._key_tail[key]
            finally:
                done.set()

    def report_circuit_recovered(
        self,
        host_alias: str,
        *,
        repo_slug: str = "",
        slot: int | None = None,
        async_send: bool = False,
    ) -> SreAlertResult:
        key = ((host_alias or "").strip() or "unknown", _CIRCUIT_SYMPTOM)
        cfg: dict[str, Any] | None = None
        token: str | SreAlertResult = ""
        if not async_send:
            with self._lock:
                if key not in self._open_events:
                    return SreAlertResult(ok=True, skipped=True, reason="not_open")
            cfg = self.current_config()
            token = self._token_for(cfg)

        labels = {"repo_slug": repo_slug}
        if slot is not None:
            labels["slot"] = str(slot)

        with self._queue_cv:
            event_id = self._open_events.get(key)
            if event_id is None:
                return SreAlertResult(ok=True, skipped=True, reason="not_open")

            if async_send:
                if len(self._queue) >= self._max_queue_size:
                    self._stats["failed"] += 1
                    return SreAlertResult(
                        ok=False,
                        skipped=False,
                        event_id=event_id,
                        error="SRE alert queue full",
                        reason="queue_full",
                    )
                self._open_events.pop(key, None)
                prev_done = self._key_tail.get(key)
                done = threading.Event()
                self._key_tail[key] = done
                self._queue.append(_QueuedAlert(
                    key=key,
                    host_alias=host_alias,
                    symptom_class=_CIRCUIT_SYMPTOM,
                    event_id=event_id,
                    summary="Compute circuit recovered",
                    status="resolved",
                    severity="info",
                    labels=labels,
                    metrics=None,
                    clear_open_on_failure=False,
                    prev_done=prev_done,
                    done=done,
                ))
                self._ensure_worker_locked()
                self._queue_cv.notify_all()
                return SreAlertResult(ok=True, skipped=False, status_code=0, event_id=event_id, reason="queued")

            self._open_events.pop(key, None)
            if isinstance(token, SreAlertResult):
                return token

            prev_done = self._key_tail.get(key)
            done = threading.Event()
            self._key_tail[key] = done

        assert cfg is not None
        try:
            if prev_done is not None:
                prev_done.wait()
            return self._post(
                cfg,
                token,
                host_alias=host_alias,
                symptom_class=_CIRCUIT_SYMPTOM,
                status="resolved",
                severity="info",
                summary="Compute circuit recovered",
                event_id=event_id,
                labels=labels,
            )
        finally:
            try:
                with self._lock:
                    if self._key_tail.get(key) is done:
                        del self._key_tail[key]
            finally:
                done.set()

    def report_doctor_issues(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        force: bool = False,
    ) -> list[SreAlertResult]:
        cfg = self.current_config()
        if not force and not cfg["notify_on_doctor"]:
            return []

        token = self._token_for(cfg)
        results = []
        for row in rows:
            if row.get("ready"):
                continue
            raw_issues = row.get("issues") or ()
            actionable = [
                text
                for issue in raw_issues
                if (text := ("" if issue is None else str(issue).strip()))
                and text not in NON_ALERT_DOCTOR_ISSUES
            ]
            if not actionable:
                continue
            if isinstance(token, SreAlertResult):
                results.append(token)
                continue
            issue_text = ",".join(actionable)
            results.append(self._post(
                cfg, token, host_alias=str(row.get("host_alias") or "unknown"),
                symptom_class="compute.doctor_unhealthy",
                summary=f"Compute doctor found issues: {issue_text}",
                labels={"issues": issue_text}, metrics={"issue_count": len(actionable)},
            ))
        return results

    def send_test_alert(self, *, host_alias: str = "local") -> SreAlertResult:
        cfg = self.current_config()
        token = self._token_for(cfg)
        if isinstance(token, SreAlertResult):
            return token
        return self._post(
            cfg, token, host_alias=host_alias, symptom_class="compute.webhook_test",
            status="resolved", severity="info", summary="herdr-flow SRE webhook connectivity test",
        )


_DEFAULT_REPORTER = SreReporter()


def get_default_reporter() -> SreReporter:
    return _DEFAULT_REPORTER
