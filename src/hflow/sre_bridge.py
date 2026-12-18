"""Best-effort SRE alert webhook bridge (herdr-flow -> AegisFleet /webhooks/alert).

Pure stdlib Python 3.10+. Sends sanitized, edge-triggered compute-pool infrastructure
signals (circuit breaker open/recovery, remote_env_error, doctor unhealthy nodes) to
an external SRE control plane with bounded requests and no secrets in config.json.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from http.client import HTTPException
import json
import os
from pathlib import Path
import re
import stat
from sys import float_info
import threading
from typing import Any, Callable, Mapping, Sequence
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from weakref import WeakValueDictionary

from .contracts import DEFAULT_SRE_TOKEN_ENV, new_id, sre_webhook_config, utc_now_iso

MAX_SUMMARY_CHARS = 320
MAX_PAYLOAD_BYTES = 8192
NON_ALERT_DOCTOR_ISSUES: frozenset[str] = frozenset({"slots_full"})
_CIRCUIT_SYMPTOM = "compute.remote_env_error"
_REDACTED = "[REDACTED]"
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
    return mapped, f"host:{mapped}"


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


class SreReporter:
    """Thread-safe, best-effort, edge-triggered SRE alert webhook reporter."""

    def __init__(
        self,
        config: Mapping[str, Any] | None = None,
        *,
        opener: Callable[..., Any] | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self._explicit_config = dict(config) if config is not None else None
        self._opener = opener if opener is not None else build_opener(_NoRedirects()).open
        self._env = env
        self._lock = threading.Lock()
        self._open_events: dict[tuple[str, str], str] = {}
        self._edge_locks = WeakValueDictionary()
        self._stats = {"sent": 0, "failed": 0, "suppressed": 0}

    def current_config(self) -> dict[str, Any]:
        if self._explicit_config is not None:
            return sre_webhook_config({"sre_webhook": self._explicit_config})
        return sre_webhook_config()

    def stats(self) -> dict[str, int]:
        with self._lock:
            return self._stats.copy()

    def _edge_lock(self, key: tuple[str, str]):
        # Serialize an individual circuit's transitions without holding the shared state lock over HTTP.
        with self._lock:
            lock = self._edge_locks.get(key)
            if lock is None:
                lock = self._edge_locks[key] = threading.Lock()
            return lock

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
            host_name, _ = map_sre_target(host_alias, cfg["node_map"])
            safe_alias = host_alias.strip().replace(token, _REDACTED)
            safe_host = host_name.replace(token, _REDACTED)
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
                node_map={safe_alias or "unknown": safe_host},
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
    ) -> SreAlertResult:
        cfg = self.current_config()
        token = self._token_for(cfg)
        if isinstance(token, SreAlertResult):
            return token

        key = (host_alias.strip() or "unknown", _CIRCUIT_SYMPTOM)
        with self._edge_lock(key):
            with self._lock:
                existing_id = self._open_events.get(key)
                if existing_id:
                    self._stats["suppressed"] += 1
                    return SreAlertResult(ok=True, skipped=True, event_id=existing_id, reason="already_open")

            labels = {"failure_domain": failure_domain, "repo_slug": repo_slug}
            if slot is not None:
                labels["slot"] = str(slot)
            result = self._post(
                cfg, token, host_alias=host_alias, symptom_class=_CIRCUIT_SYMPTOM,
                summary=str(error or ""), labels=labels, metrics={"cooldown_secs": cooldown_secs},
            )
            if result.ok:
                with self._lock:
                    self._open_events[key] = result.event_id
            return result

    def report_circuit_recovered(
        self,
        host_alias: str,
        *,
        repo_slug: str = "",
        slot: int | None = None,
    ) -> SreAlertResult:
        key = (host_alias.strip() or "unknown", _CIRCUIT_SYMPTOM)
        with self._edge_lock(key):
            with self._lock:
                event_id = self._open_events.get(key)
            if event_id is None:
                return SreAlertResult(ok=True, skipped=True, reason="not_open")

            try:
                cfg = self.current_config()
                token = self._token_for(cfg)
                if isinstance(token, SreAlertResult):
                    return token

                labels = {"repo_slug": repo_slug}
                if slot is not None:
                    labels["slot"] = str(slot)
                return self._post(
                    cfg, token, host_alias=host_alias, symptom_class=_CIRCUIT_SYMPTOM,
                    status="resolved", severity="info", summary="Compute circuit recovered",
                    event_id=event_id, labels=labels,
                )
            finally:
                # Local recovery ends this edge even if its best-effort delivery fails.
                with self._lock:
                    del self._open_events[key]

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
            issues = row.get("issues") or ()
            if not set(issues).difference(NON_ALERT_DOCTOR_ISSUES):
                continue
            if isinstance(token, SreAlertResult):
                results.append(token)
                continue
            issue_text = ",".join(issues)
            results.append(self._post(
                cfg, token, host_alias=str(row.get("host_alias") or "unknown"),
                symptom_class="compute.doctor_unhealthy",
                summary=f"Compute doctor found issues: {issue_text}",
                labels={"issues": issue_text}, metrics={"issue_count": len(issues)},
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
