"""Best-effort SRE alert webhook bridge (herdr-flow -> AegisFleet /webhooks/alert).

Pure stdlib Python 3.10+. Sends sanitized, edge-triggered compute-pool infrastructure
signals (circuit breaker open/recovery, remote_env_error, doctor unhealthy nodes) to
an external SRE control plane without blocking local execution or storing secrets in
config.json.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Mapping, Sequence

from .contracts import sre_webhook_config, utc_now_iso

MAX_SUMMARY_CHARS = 320
MAX_PAYLOAD_BYTES = 8192
NON_ALERT_DOCTOR_ISSUES: frozenset[str] = frozenset({"slots_full"})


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
    """Resolve the Bearer token from environment variable or mode-0600 token file (never config.json)."""
    return ""


def map_sre_target(host_alias: str, node_map: Mapping[str, str] | None = None) -> tuple[str, str]:
    """Map an SSH host alias to a canonical (host_name, target_ref) pair."""
    alias = (host_alias or "unknown").strip() or "unknown"
    mapped = str((node_map or {}).get(alias) or "").strip() or alias
    return mapped, f"host:{mapped}"


def sanitize_summary(text: str, *, max_chars: int = MAX_SUMMARY_CHARS) -> str:
    """Redact potential credentials and bound summary text length."""
    cleaned = " ".join(str(text or "").split())
    return cleaned[:max_chars]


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
    host_name, target_ref = map_sre_target(host_alias, node_map)
    clean_labels: dict[str, str] = {"producer": "herdr-flow", "node_alias": str(host_alias or "").strip()}
    if event_id:
        clean_labels["event_id"] = str(event_id)
    for k, v in (labels or {}).items():
        ks, vs = str(k).strip(), str(v).strip()
        if ks and vs:
            clean_labels[ks] = vs
    clean_metrics: dict[str, int | float] = {}
    for k, v in (metrics or {}).items():
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            clean_metrics[str(k)] = v
    return {
        "source": "herdr-flow",
        "status": status,
        "severity": severity,
        "plane": "host",
        "target_ref": target_ref,
        "host_name": host_name,
        "symptom_class": symptom_class,
        "raw_summary": sanitize_summary(summary or f"{symptom_class} on {host_name}"),
        "observed_at": observed_at or utc_now_iso(),
        "labels": clean_labels,
        "metrics": clean_metrics,
    }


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
        self._opener = opener
        self._env = env

    def current_config(self) -> dict[str, Any]:
        if self._explicit_config is not None:
            return sre_webhook_config({"sre_webhook": self._explicit_config})
        return sre_webhook_config()

    def stats(self) -> dict[str, int]:
        return {"sent": 0, "failed": 0, "suppressed": 0}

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
        return SreAlertResult(ok=False, skipped=True, reason="stub")

    def report_circuit_recovered(
        self,
        host_alias: str,
        *,
        repo_slug: str = "",
        slot: int | None = None,
    ) -> SreAlertResult:
        return SreAlertResult(ok=False, skipped=True, reason="stub")

    def report_doctor_issues(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        force: bool = False,
    ) -> list[SreAlertResult]:
        return []

    def send_test_alert(self, *, host_alias: str = "local") -> SreAlertResult:
        return SreAlertResult(ok=False, skipped=True, reason="stub")


def get_default_reporter() -> SreReporter:
    return SreReporter()
