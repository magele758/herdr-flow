"""Staircase self-testing (L0-L3) and self-strengthening incident loop for hflow.

Stdlib-only Python 3.10+ so it bundles cleanly into single-file ~/.local/bin/hflow.
Never shells out to external `timeout`; always uses subprocess.run(..., timeout=...).
"""

from __future__ import annotations

import concurrent.futures
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Sequence
import urllib.request

from . import executor_manifest, formations, graph, memory, qa_closeout, resources, shadow_sandbox, v1_driver, viz_tui, viz_web
from .comms import EventComms
from .contracts import (
    AuditVerdict,
    BoardTask,
    Briefing,
    CONTROL_PLANE_COMMANDS,
    EXIT_COMPAT_ERROR,
    EXIT_FAILED,
    EXIT_FORBIDDEN,
    EXIT_OK,
    ExecutionSpec,
    GRAPH_SCHEMA_VERSION,
    HFLOW_VERSION,
    NextCheckpoint,
    RunnerHealth,
    RunnerProfile,
    SCHEMA_VERSION,
    WORKER_DATA_PLANE_COMMANDS,
    WorkerIdentity,
    load_user_config,
    utc_now_iso,
)
from .ledger import Ledger, LedgerConflictError
from .memory import SharedMemory
from .resources import ResourceManager

try:
    from . import model_stack
except ImportError:
    model_stack = None  # type: ignore[assignment]


VALID_TIERS: tuple[str, ...] = ("l0", "l1", "l2", "l3", "all-offline", "all")

SHELL_ORPHAN_ZSH_WARN_THRESHOLD = 15
SHELL_TOTAL_ZSH_WARN_THRESHOLD = 60
SHELL_GITSTATUSD_WARN_THRESHOLD = 12
HC_FINISHED_TERMINALS_WARN_THRESHOLD = 25
_ORPHAN_RUN_STATUSES = frozenset({
    "completed", "cancelled", "failed", "done", "error", "aborted",
})

INCIDENT_CATEGORIES: tuple[str, ...] = (
    "cli_flag_drift",
    "cli_flag_deprecation",
    "model_not_found",
    "model_drift",
    "model_retirement",
    "startup_fatal",
    "auth_or_quota",
    "compaction_stall",
    "repeated_qa_error",
    "probe_timeout",
    "unknown",
)

_SMOKE_NONCE_RE = re.compile(r"HFLOW_SMOKE_[0-9a-fA-F]{8}")
_FLAG_ALIASES: dict[str, tuple[str, ...]] = {
    "-f": ("-f", "--force"),
    "--force": ("--force", "-f"),
    "-p": ("-p", "--print"),
    "--print": ("--print", "-p"),
}

CODING_CLI_BINARIES: tuple[str, ...] = (
    "codex",
    "claude",
    "cursor-agent",
    "grok",
    "omp",
    "agy",
)

_HC_REQUIRED_SUBCOMMANDS: tuple[str, ...] = (
    "run",
    "ls",
    "get",
    "read",
    "send",
    "keys",
    "kill",
    "rm",
    "keep",
)
_HERDR_APP_REQUIRED_SUBCOMMANDS: tuple[str, ...] = ("ls", "do", "check")

_UNIFIED_CURSOR_INTERACTIVE_FLAGS: tuple[str, ...] = (
    "--always-approve",
    "--permission-mode",
    "--sandbox",
    "--no-plan",
    "--model",
)

_BANNED_MODELS_RE = re.compile(r"^(?:auto|default|composer(?:[._-].*)?)$", re.IGNORECASE)

_SMOKE_PRIORITY: tuple[str, ...] = (
    "cursor-low",
    "omp",
    "grok",
    "cursor-mid",
    "claude",
    "codex",
)

_CLI_PRIMARY_RUNNER: dict[str, str] = {
    "codex": "codex",
    "claude": "claude",
    "cursor-agent": "cursor-mid",
    "grok": "grok",
    "omp": "omp",
    "agy": "agy",
}

_CLI_FAMILIES: dict[str, tuple[str, ...]] = {
    "codex": ("openai",),
    "claude": ("claude",),
    "agy": ("gemini",),
    "grok": ("grok",),
    "omp": ("grok", "glm"),
    "cursor-agent": ("claude", "grok", "glm"),
}

# ---------------------------------------------------------------------------
# Privacy patterns (constructed without verbatim forbidden literals so this
# module cleanly passes its own strict privacy scanner)
# ---------------------------------------------------------------------------

_TEST_USER_PLACEHOLDERS: frozenset[str] = frozenset({
    "worker",
    "user",
    "example",
    "alice",
    "bob",
    "test",
    "runner",
    "demo",
    "sandbox",
    "ci",
    "dev",
    "nobody",
})

_PUBLIC_MODEL_PROVIDERS: frozenset[str] = frozenset({
    "openrouter",
    "huggingface",
    "hf",
    "github-copilot",
    "copilot",
    "bedrock",
    "amazon-bedrock",
    "vertex",
    "google-vertex",
    "azure",
    "azure-openai",
    "cloudflare",
    "together",
    "fireworks",
    "groq",
    "perplexity",
    "replicate",
    "ollama",
    "lmstudio",
    "vllm",
    "litellm",
    "anthropic",
    "openai",
    "google",
    "xai",
    "deepseek",
    "zai-org",
    "qwen",
    "mistral",
    "minimax",
    "moonshot",
    "meta-llama",
})

_TEST_GATEWAY_PLACEHOLDERS: frozenset[str] = frozenset({
    "gateway",
    "proxy",
    "custom-gw",
    "test-gw",
    "mock-gw",
    "example",
    "acme",
})

_SAFE_EMAIL_DOMAINS: tuple[str, ...] = (
    "example.com",
    "example.org",
    "example.net",
    "example.test",
    "example.invalid",
    "localhost",
    "users.noreply.github.com",
)

_ANSI_FULL_RE = re.compile(
    r"(?:\x1b\]|\x9d)[\s\S]*?(?:\x07|\x1b\\|\x9c|\Z)"
    r"|(?:\x1b[P^_X]|[\x90\x98\x9e\x9f])[\s\S]*?(?:\x1b\\|\x9c|\Z)"
    r"|(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]"
    r"|\x1b[ -/]*[0-~]"
)

_HOME_PATH_SCAN_RE = re.compile(
    r"""(?:^|[\s"'=:(])(/(?:Users|home)/([A-Za-z0-9._-]+)|[A-Za-z]:[/\\]Users[/\\]([A-Za-z0-9._-]+))"""
)
_HOME_PATH_REDACT_RE = re.compile(
    r"""(?<![A-Za-z0-9_])(/(?:Users|home)/[A-Za-z0-9._-]+(?:/[^\s"'<>|,;:()]*)?|[A-Za-z]:[/\\]Users[/\\][A-Za-z0-9._-]+(?:[/\\][^\s"'<>|,;:()]*)?)"""
)
_PRIVATE_IP_RE = re.compile(
    r"\b(?:"
    r"10\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r"|192\.168\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r"|172\.(?:1[6-9]|2\d|3[01])\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r"|100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r")\b"
)
_INTERNAL_DOMAIN_RE = re.compile(
    r"\b[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9-]+)*\.(?:ts\.net|internal|corp|lan)\b",
    re.IGNORECASE,
)
_HOST_ALIAS_RE = re.compile(
    r"\b(?:"
    + "|".join(("cq" + "jump", "cq" + "21", "jm" + "s", "mac" + "-mini", "mac" + "book"))
    + r")\b",
    re.IGNORECASE,
)
_SSH_USER_IP_RE = re.compile(
    r"\b([A-Za-z0-9._-]+)@(\d{1,3}(?:\.\d{1,3}){3})\b"
)
_WEBHOOK_RE = re.compile(
    r"(?:https?://)?(?:"
    + "open." + "feishu.cn/open-apis/bot/v2/hook/" + r"[^\s\"'<>]+"
    + r"|"
    + "hooks." + "slack.com/services/" + r"[^\s\"'<>]+"
    + r"|"
    + "discord." + "com/api/webhooks/" + r"[^\s\"'<>]+"
    + r")",
    re.IGNORECASE,
)
_CRED_URL_RE = re.compile(r"https?://[^:\s/@]+:[^@\s/]+@[^\s\"'<>]+", re.IGNORECASE)
_SECRET_TOKEN_RE = re.compile(
    r"\b(?:"
    + "sk" + r"-[A-Za-z0-9_-]{16,}"
    + r"|"
    + "ghp" + r"_[A-Za-z0-9]{20,}"
    + r"|"
    + "gho" + r"_[A-Za-z0-9]{20,}"
    + r"|"
    + "github_pat" + r"_[A-Za-z0-9_]{20,}"
    + r"|"
    + "AI" + r"za[A-Za-z0-9_-]{20,}"
    + r"|"
    + "xox" + r"[baprs]-[A-Za-z0-9-]{10,}"
    + r"|"
    + "AK" + r"IA[0-9A-Z]{16}"
    + r")\b"
)
_BEARER_RE = re.compile(r"\bBearer\s+([A-Za-z0-9._~+/=-]{16,})\b")
_QUOTED_SECRET_RE = re.compile(
    r"([\"']?\b[A-Za-z0-9_-]*(?:api[_-]?key|secret[_-]?key|access[_-]?token|auth[_-]?token|"
    r"private[_-]?key|password|webhook[_-]?secret|client[_-]?secret)\b[\"']?\s*[:=]\s*)"
    r"([\"'])([^\"'\r\n]{1,})(?:\2|$)",
    re.IGNORECASE,
)
_ENV_SECRET_RE = re.compile(
    r"([\"']?\b[A-Za-z0-9_-]*(?:api[_-]?key|secret[_-]?key|access[_-]?token|auth[_-]?token|"
    r"private[_-]?key|password|webhook[_-]?secret|client[_-]?secret)\b[\"']?\s*[:=]\s*)"
    r"([^\s\"';,}\]]{6,})",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(r"\b([A-Za-z0-9._%+-]+)@([A-Za-z0-9.-]+\.[A-Za-z]{2,})\b")
_GATEWAY_MODEL_RE = re.compile(
    r"(?<![A-Za-z0-9_./<-])([a-z][a-z0-9_-]{1,24})/"
    r"(anthropic|openai|google|xai|zai-org|deepseek|alibaba|moonshot|minimax|meta-llama|mistralai|vendor|"
    r"grok|claude|codex|gemini|glm|qwen|kimi|mistral|group|copilot)/"
    r"([A-Za-z0-9._:@\[\]=-]+)",
    re.IGNORECASE,
)
_ABS_PATH_REDACT_RE = re.compile(
    r"""(?<![A-Za-z0-9_:/<])/(?:private|var|tmp|opt|etc|Volumes|mnt|srv|root|Library|Applications|usr|workspace|data|home|Users)(?:/[^\s"'<>|,;:()]+)+"""
)
_WIN_PATH_REDACT_RE = re.compile(r"""(?<![A-Za-z0-9_])[A-Za-z]:\\[^\s"'<>|,;:()]+""")

_SAFE_IP_PREFIXES = ("127.", "192.0.2.", "198.51.100.", "203.0.113.")


@dataclass
class CheckResult:
    """Result of a single staircase selftest check."""

    id: str
    tier: str
    status: str  # PASS | WARN | FAIL | SKIP
    duration_ms: int
    summary: str
    detail: str = ""
    failure_domain: str = ""
    remediation: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SelftestReport:
    """Structured report emitted by run_selftest()."""

    tier: str
    ok: bool
    version: str
    git_sha: str
    started_at: str
    duration_ms: int
    counts: dict[str, int]
    checks: list[CheckResult] = field(default_factory=list)
    recommendations: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tier": self.tier,
            "ok": self.ok,
            "version": self.version,
            "git_sha": self.git_sha,
            "started_at": self.started_at,
            "duration_ms": self.duration_ms,
            "counts": dict(self.counts),
            "checks": [c.to_dict() for c in self.checks],
            "recommendations": list(self.recommendations),
        }


# ---------------------------------------------------------------------------
# Privacy verification & mandatory incident redaction
# ---------------------------------------------------------------------------


def assert_privacy_clean(
    text: str,
    *,
    strict: bool = True,
    allow_test_placeholders: bool = False,
) -> list[str]:
    """Return a list of privacy/generalization violations found in `text`.

    Shared by both `tests/test_generalization_guard.py` and `export_incident_fixture`.
    An empty list means the text passed all privacy checks.
    """
    violations: list[str] = []
    if not text:
        return violations

    for match in _HOME_PATH_SCAN_RE.finditer(text):
        full_path = match.group(1)
        username = (match.group(2) or match.group(3) or "").lower()
        if allow_test_placeholders and username in _TEST_USER_PLACEHOLDERS:
            continue
        violations.append(f"personal_home_path:{full_path}")

    for match in _PRIVATE_IP_RE.finditer(text):
        violations.append(f"private_ip:{match.group(0)}")

    for match in _INTERNAL_DOMAIN_RE.finditer(text):
        violations.append(f"internal_domain:{match.group(0)}")

    for match in _HOST_ALIAS_RE.finditer(text):
        violations.append(f"personal_host_alias:{match.group(0)}")

    for match in _SSH_USER_IP_RE.finditer(text):
        ip = match.group(2)
        if not strict and ip.startswith(_SAFE_IP_PREFIXES):
            continue
        if ip.startswith("127.") and allow_test_placeholders:
            continue
        violations.append(f"ssh_user_ip:{match.group(0)}")

    for match in _WEBHOOK_RE.finditer(text):
        violations.append("webhook_url:<redacted>")

    for match in _CRED_URL_RE.finditer(text):
        violations.append("credential_url:<redacted>")

    for match in _SECRET_TOKEN_RE.finditer(text):
        violations.append(f"secret_token:{match.group(0)[:6]}...")

    for match in _BEARER_RE.finditer(text):
        tok = match.group(1)
        if allow_test_placeholders and tok.lower().startswith(("test", "dummy", "fake", "placeholder")):
            continue
        violations.append("bearer_token:<redacted>")

    for match in _GATEWAY_MODEL_RE.finditer(text):
        gw = match.group(1).lower()
        if gw in _PUBLIC_MODEL_PROVIDERS:
            continue
        if allow_test_placeholders and gw in _TEST_GATEWAY_PLACEHOLDERS:
            continue
        violations.append(f"private_gateway_prefix:{match.group(1)}/{match.group(2)}/...")

    if strict:
        for match in _EMAIL_RE.finditer(text):
            domain = match.group(2).lower()
            if any(domain == d or domain.endswith("." + d) for d in _SAFE_EMAIL_DOMAINS):
                continue
            violations.append(f"email_address:{match.group(1)[:2]}...@{domain}")

    return violations


def redact_incident_text(text: str) -> str:
    """Scrub ANSI, paths, secrets, private hosts, webhooks, emails, and gateways; clamp <=500 chars."""
    if not text:
        return ""
    out = _ANSI_FULL_RE.sub("", text)
    out = _WEBHOOK_RE.sub("<REDACTED_URL>", out)
    out = _CRED_URL_RE.sub("<REDACTED_URL>", out)
    out = _BEARER_RE.sub("Bearer <REDACTED_SECRET>", out)
    out = _SECRET_TOKEN_RE.sub("<REDACTED_SECRET>", out)
    out = _QUOTED_SECRET_RE.sub(r"\1\2<REDACTED_SECRET>\2", out)
    out = _ENV_SECRET_RE.sub(r"\1<REDACTED_SECRET>", out)
    out = _EMAIL_RE.sub("<REDACTED_EMAIL>", out)
    out = _SSH_USER_IP_RE.sub("<REDACTED_HOST>", out)
    out = _PRIVATE_IP_RE.sub("<REDACTED_HOST>", out)
    out = _INTERNAL_DOMAIN_RE.sub("<REDACTED_HOST>", out)
    out = _HOST_ALIAS_RE.sub("<REDACTED_HOST>", out)

    def _scrub_gateway(match: re.Match[str]) -> str:
        gw = match.group(1).lower()
        if gw in _PUBLIC_MODEL_PROVIDERS:
            return match.group(0)
        return f"<GATEWAY>/{match.group(2)}/{match.group(3)}"

    out = _GATEWAY_MODEL_RE.sub(_scrub_gateway, out)
    out = _HOME_PATH_REDACT_RE.sub(
        lambda m: "<HOME>/<PATH>" if ("/" in m.group(1).split("Users/", 1)[-1].split("home/", 1)[-1] or "\\" in m.group(1).split("Users\\", 1)[-1]) else "<HOME>",
        out,
    )
    out = _ABS_PATH_REDACT_RE.sub("<PATH>", out)
    out = _WIN_PATH_REDACT_RE.sub("<PATH>", out)
    # Normalize whitespace while preserving single line breaks
    lines = [" ".join(ln.split()) for ln in out.replace("\r\n", "\n").splitlines()]
    cleaned = "\n".join(ln for ln in lines if ln).strip()
    return cleaned[:500]


def _redact_model_id(model_id: str) -> str:
    if not model_id:
        return ""
    def _scrub(match: re.Match[str]) -> str:
        if match.group(1).lower() in _PUBLIC_MODEL_PROVIDERS:
            return match.group(0)
        return f"<GATEWAY>/{match.group(2)}/{match.group(3)}"
    return _GATEWAY_MODEL_RE.sub(_scrub, model_id.strip())


# ---------------------------------------------------------------------------
# Incident classification & best-effort recording
# ---------------------------------------------------------------------------

_CLASSIFY_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "compaction_stall",
        re.compile(
            r"\bIDLE_NO_READY\b|compacting\s+(?:conversation|context)|context\s+compact|"
            r"hc\s+done\s+without\s+ready|idle\s+without\s+ready",
            re.IGNORECASE,
        ),
    ),
    (
        "cli_flag_deprecation",
        re.compile(
            r"\bcli_flag_deprecation\b|"
            r"(?:flag|option|argument)\s+['\"`-]*[\w-]+['\"`]?\s+is\s+deprecated|"
            r"deprecated\s+(?:flag|option|argument)|"
            r"option\s+['\"`-]*[\w-]+['\"`]?\s+is\s+deprecated",
            re.IGNORECASE,
        ),
    ),
    (
        "model_retirement",
        re.compile(
            r"\bmodel\s+retired\b|\bretired\s+model\b|"
            r"model\s+['\"`]?[\w./:@<>-]+['\"`]?\s+(?:has\s+been\s+)?retired|"
            r"this\s+model\s+(?:has\s+been\s+)?retired",
            re.IGNORECASE,
        ),
    ),
    (
        "model_drift",
        re.compile(
            r"\bmodel\s+drift\b|\bstale\s+pin\b|\bpinned\s+model\s+(?:no\s+longer|drift)|"
            r"catalog\s+no\s+longer\s+lists|model\s+id\s+changed",
            re.IGNORECASE,
        ),
    ),
    (
        "model_not_found",
        re.compile(
            r"(?:invalid|unknown|unsupported|retired)\s+model\b|"
            r"model\s+['\"`]?[\w./:@<>-]+['\"`]?\s+(?:not\s+found|is\s+not\s+available|does\s+not\s+exist|retired)|"
            r"--list-models\s+does\s+not\s+contain|"
            r"plan\s+model\s+not\s+specified|"
            r"no\s+such\s+model|unrecognized\s+model|model\s+not\s+supported|"
            r"not\s+available\s+in\s+your\s+plan",
            re.IGNORECASE,
        ),
    ),
    (
        "cli_flag_drift",
        re.compile(
            r"additionalDirectories\s+is\s+not\s+supported|"
            r"\b(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)s?\b|"
            r"--help\s+is\s+missing|subcommand[s]?\s+missing|flag\s+drift|"
            r"unexpected\s+argument|invalid\s+value\s+for|unexpected\s+value",
            re.IGNORECASE,
        ),
    ),
    (
        "auth_or_quota",
        re.compile(
            r"authentication\s+(?:required|failed)|(?:auth|login)\s+failed|"
            r"session\s+(?:has\s+)?expired|choose\s+a\s+sign[- ]in\s+method|sign_in_unrenewed|"
            r"no\s+api\s+key\s+found|invalid\s+api\s+key|credit\s+balance\s+is\s+too\s+low|"
            r"\b401\b|\b429\b|rate[\s_-]+limit|quota\s+exceeded|too\s+many\s+requests",
            re.IGNORECASE,
        ),
    ),
    (
        "probe_timeout",
        re.compile(
            r"cli\s+probe\s+timeout|probe\s+timeout|\btimed?\s*out\b|"
            r"connection\s+failed(?:\s*\|\s*retrying)?|\beconnreset\b",
            re.IGNORECASE,
        ),
    ),
    (
        "startup_fatal",
        re.compile(
            r"session\s+creation\s+failed|command\s+not\s+found|"
            r"EACCES:\s*permission\s+denied|operation\s+not\s+permitted|executable\s+not\s+found",
            re.IGNORECASE,
        ),
    ),
)

_RESOLUTION_HINTS: dict[str, str] = {
    "cli_flag_drift": (
        "Run 'hflow selftest --tier l2' to inspect exact drifted CLI flags, update "
        "CLI_FLAG_PROBES/_headless_options, and export a fixture via 'hflow evolve export-fixture'."
    ),
    "cli_flag_deprecation": (
        "Re-read CLI --help (stdout+stderr) via 'hflow selftest --tier l2' and record deprecation "
        "warnings; do not update the host CLI."
    ),
    "model_not_found": (
        "Run 'hflow models refresh' or 'hflow evolve apply' to refresh the local model catalog "
        "and roll forward to the strongest live model."
    ),
    "model_drift": (
        "Run read-only 'hflow models show' and 'hflow selftest --tier l2' to compare live catalog IDs "
        "against current pins; do not change pins automatically."
    ),
    "model_retirement": (
        "Refresh the local catalog with 'hflow models refresh' and re-probe L2; do not pin or update host CLIs."
    ),
    "auth_or_quota": (
        "Check CLI login session, API key environment variables, or quota limits for this runner."
    ),
    "compaction_stall": (
        "Export a redacted fixture via 'hflow evolve export-fixture' to strengthen screen-activity "
        "detection, or tune idle_nudge_sec."
    ),
    "startup_fatal": (
        "Verify CLI binary installation, permissions, and startup flags via 'hflow selftest --tier l2'."
    ),
    "repeated_qa_error": (
        "Inspect the recurring QA error fingerprint and consider switching runner or escalating formation."
    ),
    "probe_timeout": (
        "Check network connectivity, local proxy settings, or CLI cold-start latency."
    ),
    "sandbox_isolation": (
        "Host CLI-home isolation was violated or unverified during probing; "
        "run probes in default shadow sandbox mode and inspect host CLI home permissions/overrides."
    ),
    "unknown": (
        "Inspect the redacted incident excerpt and run 'hflow selftest --tier all' for diagnostics."
    ),
}

_CATEGORY_FIXTURE_MAP: dict[str, tuple[str, str]] = {
    "cli_flag_drift": ("cli_compat", "detect_fatal_startup_error"),
    "cli_flag_deprecation": ("cli_compat", "classify_incident"),
    "model_not_found": ("model_not_found", "detect_fatal_startup_error"),
    "model_drift": ("model_not_found", "classify_incident"),
    "model_retirement": ("model_not_found", "classify_incident"),
    "compaction_stall": ("compaction_stall", "infer_screen_activity"),
    "auth_or_quota": ("auth", "record_runtime_failure"),
    "startup_fatal": ("startup_fatal", "detect_fatal_startup_error"),
    "probe_timeout": ("network", "record_runtime_failure"),
    "sandbox_isolation": ("sandbox_isolation", "run_shadow_probe"),
    "repeated_qa_error": ("repeated_qa_error", "compute_error_fingerprint"),
    "unknown": ("unknown", "classify_incident"),
}

_QUOTA_FAILOVER_HINT = (
    "Automatic failover switches to another healthy runner. "
    "Check the account quota and run 'hflow models show'."
)


_SANDBOX_ISOLATION_DOMAINS: frozenset[str] = frozenset((
    "host_cli_home_mutated",
    "host_cli_home_truncated",
    "protected_host_cli_home",
    "sandbox_exec_unused",
))


def classify_incident(
    text: str,
    *,
    source: str = "",
    failure_domain: str = "",
) -> tuple[str, str, str]:
    """Classify an incident text into `(category, fingerprint, resolution_hint)`."""
    redacted = redact_incident_text(text)
    src = (source or "").strip().lower()
    dom = (failure_domain or "").strip().lower()
    quota_signal = dom == "quota_exhausted" or resources.is_quota_exhausted(redacted)

    category = ""
    if dom in _SANDBOX_ISOLATION_DOMAINS:
        category = "sandbox_isolation"
    elif quota_signal:
        category = "auth_or_quota"
    elif src in ("qa_loop", "repeated_qa_error") or dom == "repeated_qa_error":
        category = "repeated_qa_error"
    elif src in ("idle_no_ready", "compaction_stall") or dom == "compaction_stall":
        category = "compaction_stall"
    elif dom == "model_not_found":
        category = "model_not_found"
    elif dom == "model_drift":
        category = "model_drift"
    elif dom == "model_retirement":
        category = "model_retirement"
    elif dom == "cli_compat":
        category = "cli_flag_drift"
    elif dom == "cli_flag_deprecation":
        category = "cli_flag_deprecation"
    elif dom == "probe_timeout":
        category = "probe_timeout"

    if not category:
        for cat, pat in _CLASSIFY_RULES:
            if pat.search(redacted):
                category = cat
                break

    if not category:
        if dom in ("auth", "missing_key", "rate_limit"):
            category = "auth_or_quota"
        elif dom in ("timeout", "network"):
            category = "probe_timeout"
        elif src in ("startup", "failed_startup") or v1_driver.detect_fatal_startup_error(redacted):
            category = "startup_fatal"
        else:
            category = "unknown"

    base_fp = qa_closeout.compute_error_fingerprint(redacted or src or dom or "empty")
    fp_key = f"{category}:{dom}:{base_fp}" if dom in _SANDBOX_ISOLATION_DOMAINS else f"{category}:{base_fp}"
    fingerprint = hashlib.sha256(fp_key.encode("utf-8")).hexdigest()[:16]
    hint = (
        _RESOLUTION_HINTS["sandbox_isolation"]
        if category == "sandbox_isolation"
        else (_QUOTA_FAILOVER_HINT if quota_signal else _RESOLUTION_HINTS.get(category, _RESOLUTION_HINTS["unknown"]))
    )
    return category, fingerprint, hint


def record_incident(
    ledger: Ledger | None,
    *,
    text: str,
    runner_id: str = "",
    binary: str = "",
    model_id: str = "",
    host_id: str = "local",
    cli_version: str = "",
    run_id: str = "",
    formation: str = "",
    source: str = "",
    failure_domain: str = "",
) -> dict[str, Any] | None:
    """Redact and record an incident into SQLite ledger (best-effort; never raises)."""
    if ledger is None or not hasattr(ledger, "upsert_incident"):
        return None
    try:
        excerpt = redact_incident_text(text)
        category, fingerprint, hint = classify_incident(
            excerpt or text, source=source, failure_domain=failure_domain,
        )
        return ledger.upsert_incident(
            {
                "fingerprint": fingerprint,
                "category": category,
                "failure_domain": str(failure_domain or ""),
                "runner_id": str(runner_id or ""),
                "binary": str(binary or ""),
                "model_id": _redact_model_id(str(model_id or "")),
                "host_id": str(host_id or "local") or "local",
                "cli_version": str(cli_version or ""),
                "run_id": str(run_id or ""),
                "formation": str(formation or ""),
                "excerpt_redacted": excerpt,
                "resolution_hint": hint,
            }
        )
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _timed_check(
    check_id: str,
    tier: str,
    fn: Callable[[], tuple[str, str, str, str, str]],
) -> CheckResult:
    started = time.monotonic()
    try:
        status, summary, detail, domain, remediation = fn()
    except Exception as exc:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id=check_id,
            tier=tier,
            status="FAIL",
            duration_ms=dur,
            summary=f"{type(exc).__name__}: {exc}",
            detail=str(exc),
        )
    dur = int((time.monotonic() - started) * 1000)
    return CheckResult(
        id=check_id,
        tier=tier,
        status=status,
        duration_ms=dur,
        summary=summary,
        detail=detail,
        failure_domain=domain,
        remediation=remediation,
    )


def _git_sha() -> str:
    pkg = sys.modules.get("hflow")
    manifest = getattr(pkg, "HFLOW_BUILD_MANIFEST", None)
    if isinstance(manifest, dict) and manifest.get("git_sha"):
        return str(manifest["git_sha"])
    try:
        repo_root = Path(__file__).resolve().parents[2]
        res = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "--short", "HEAD"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
    except Exception:
        pass
    return "unknown"


def _extract_version_line(proc: subprocess.CompletedProcess[Any]) -> str:
    raw = (proc.stdout or "") if isinstance(proc.stdout, str) else (proc.stdout or b"").decode("utf-8", errors="replace")
    err = (proc.stderr or "") if isinstance(proc.stderr, str) else (proc.stderr or b"").decode("utf-8", errors="replace")
    combined = v1_driver.strip_ansi(raw.strip() or err.strip())
    return combined.splitlines()[0].strip()[:80] if combined else ""


def _combined_text(proc: subprocess.CompletedProcess[Any]) -> str:
    out = proc.stdout
    err = proc.stderr
    if isinstance(out, bytes):
        out = out.decode("utf-8", errors="replace")
    if isinstance(err, bytes):
        err = err.decode("utf-8", errors="replace")
    return v1_driver.strip_ansi(((out or "") + "\n" + (err or "")).strip())


def _parse_cursor_models_fallback(output: str) -> set[str]:
    """Parse both legacy (`id - Display`) and unified (`Default model:` / `- id`) cursor outputs."""
    models: set[str] = set()
    clean = v1_driver.strip_ansi(output).replace("\u200b", "")
    for line in clean.splitlines():
        s = line.strip()
        if not s:
            continue
        low = s.lower()
        if low.startswith("default model:"):
            dm = s.split(":", 1)[1].strip()
            if dm:
                models.add(dm.split()[0])
            continue
        if low.startswith(("available models", "tip:", "you are logged in", "loading")):
            continue
        if s.startswith(("- ", "* ", "• ")):
            s = s[2:].strip()
        if " - " in s:
            tok = s.split(" - ", 1)[0].strip()
        else:
            tok = s.split()[0].strip()
        if tok and re.fullmatch(r"[\w./:@=,\[\]-]+", tok):
            models.add(tok)
    return models


def _find_self_invocation() -> tuple[list[str], dict[str, str]]:
    """Build subprocess invocation for worker-guard E2E check without using real HFLOW_HOME."""
    pkg = sys.modules.get("hflow")
    is_bundled = isinstance(getattr(pkg, "HFLOW_BUILD_MANIFEST", None), dict)
    if is_bundled and sys.argv and Path(sys.argv[0]).is_file():
        return [str(Path(sys.argv[0]).resolve())], {}
    # Source checkout invocation
    src_dir = str(Path(__file__).resolve().parents[1])
    return [sys.executable, "-m", "hflow.cli"], {"PYTHONPATH": src_dir}


# ---------------------------------------------------------------------------
# L0: Fast built-in contract & invariant checks (<0.4s)
# ---------------------------------------------------------------------------


def run_builtin_l0() -> list[CheckResult]:
    """Run fast self-contained contract/invariant checks (safe inside standalone dist/hflow)."""
    results: list[CheckResult] = []

    def _chk_manifest() -> tuple[str, str, str, str, str]:
        pkg = sys.modules.get("hflow")
        manifest = getattr(pkg, "HFLOW_BUILD_MANIFEST", None)
        if isinstance(manifest, dict):
            ver = manifest.get("version")
            sver = manifest.get("schema_version")
            mods = manifest.get("modules") or {}
            if ver != HFLOW_VERSION or sver != SCHEMA_VERSION or not mods:
                return (
                    "FAIL",
                    f"Bundle manifest mismatch (version={ver}, schema={sver}, modules={len(mods)})",
                    json.dumps(manifest),
                    "bundle_integrity",
                    "Rebuild standalone binary via 'python3 scripts/build.py --verify'.",
                )
            return "PASS", f"Bundle manifest OK (hflow {ver}, {len(mods)} modules)", "", "", ""
        if not HFLOW_VERSION or SCHEMA_VERSION < 1:
            return "FAIL", "Invalid version/schema constants", "", "contract", ""
        return "PASS", f"Source package contracts OK (hflow {HFLOW_VERSION}, schema v{SCHEMA_VERSION})", "", "", ""

    def _chk_worker_guard() -> tuple[str, str, str, str, str]:
        overlap = CONTROL_PLANE_COMMANDS & WORKER_DATA_PLANE_COMMANDS
        if overlap:
            return "FAIL", f"Control/data plane overlap: {sorted(overlap)}", "", "contract", ""
        required_ctrl = {"spawn", "run", "doctor", "models", "selftest", "evolve"}
        missing_ctrl = required_ctrl - CONTROL_PLANE_COMMANDS
        if missing_ctrl:
            return "FAIL", f"Missing control-plane commands: {sorted(missing_ctrl)}", "", "contract", ""
        w_on = WorkerIdentity.from_env({"HFLOW_WORKER": "1", "HFLOW_RUN_ID": "r1", "HFLOW_TASK_ID": "t1"})
        w_off = WorkerIdentity.from_env({})
        if not w_on.is_worker or w_off.is_worker:
            return "FAIL", "WorkerIdentity env parsing mismatch", "", "contract", ""
        return (
            "PASS",
            f"Worker guard matrix OK ({len(CONTROL_PLANE_COMMANDS)} control / {len(WORKER_DATA_PLANE_COMMANDS)} data)",
            "",
            "",
            "",
        )

    def _chk_spec_routing() -> tuple[str, str, str, str, str]:
        spec_v2 = ExecutionSpec.from_dict(
            {"version": "2.0", "taskId": "t2", "title": "race benchmark", "description": "compare approaches"}
        )
        if spec_v2.closeout_policy.mode != "auto_merge":
            return "FAIL", f"v2 closeout default mismatch: {spec_v2.closeout_policy.mode}", "", "contract", ""
        spec_v2_prot = ExecutionSpec.from_dict(
            {"version": "2.0", "taskId": "t2p", "title": "x", "closeoutPolicy": {"protectedRepo": True, "mode": "auto_merge"}}
        )
        if spec_v2_prot.closeout_policy.mode != "open_pr":
            return "FAIL", "Protected repo did not force open_pr", "", "contract", ""
        spec_v3 = ExecutionSpec.from_dict({"version": "3.0", "taskId": "t3", "title": "simple fix", "complexity": "simple"})
        if spec_v3.closeout_policy.mode != "manual":
            return "FAIL", f"v3 closeout default mismatch: {spec_v3.closeout_policy.mode}", "", "contract", ""
        cases = (
            (ExecutionSpec("1", "p", ".", "独立审计核实", ""), "audit"),
            (ExecutionSpec("2", "p", ".", "接力续跑", ""), "relay"),
            (ExecutionSpec("3", "p", ".", "赛马多方案对比", ""), "race"),
            (ExecutionSpec("4", "p", ".", "结对排查死锁", ""), "pair"),
            (ExecutionSpec("5", "p", ".", "拆解多模块", ""), "decompose"),
            (ExecutionSpec("6", "p", ".", "tiny typo", "", complexity="simple"), "solo"),
        )
        for sp, expected in cases:
            got, _ = formations.resolve_formation(sp)
            if got != expected:
                return "FAIL", f"Routing mismatch for {sp.title!r}: got {got}, expected {expected}", "", "routing", ""
        return "PASS", "ExecutionSpec v2/v3 & 6-mode auto-routing verified", "", "", ""

    def _chk_dag_scope() -> tuple[str, str, str, str, str]:
        good = [
            BoardTask(id="a", title="A", allowed_paths=["src/a"]),
            BoardTask(id="b", title="B", allowed_paths=["src/b"]),
            BoardTask(id="c", title="C", depends_on=["a", "b"], allowed_paths=["src"]),
        ]
        memory.validate_board_dag(good)
        # Cycle rejection
        try:
            memory.validate_board_dag([
                BoardTask(id="x", title="X", depends_on=["y"]),
                BoardTask(id="y", title="Y", depends_on=["x"]),
            ])
            return "FAIL", "DAG validator accepted a cycle", "", "memory", ""
        except memory.MemoryValidationError:
            pass
        # Parallel overlap rejection
        try:
            memory.validate_board_dag([
                BoardTask(id="p1", title="P1", allowed_paths=["src/shared"]),
                BoardTask(id="p2", title="P2", allowed_paths=["src/shared/mod.py"]),
            ])
            return "FAIL", "DAG validator accepted parallel overlapping paths", "", "memory", ""
        except memory.MemoryValidationError:
            pass
        # Traversal rejection
        try:
            memory._normalize_paths(["../escape"])
            return "FAIL", "Path normalizer accepted parent traversal", "", "memory", ""
        except memory.MemoryValidationError:
            pass
        return "PASS", "DAG cycle, parallel path overlap & traversal guards verified", "", "", ""

    def _chk_fingerprint() -> tuple[str, str, str, str, str]:
        err_a = "\x1b[31m2026-12-03T10:00:01Z Error: failed at /tmp/a/foo.py:42 in 120ms\x1b[0m"
        err_b = "2026-12-03T11:22:33Z Error: failed at /var/b/foo.py:99 in 850ms"
        err_c = "SyntaxError: unexpected EOF while parsing"
        fp_a = qa_closeout.compute_error_fingerprint(err_a)
        fp_b = qa_closeout.compute_error_fingerprint(err_b)
        fp_c = qa_closeout.compute_error_fingerprint(err_c)
        if fp_a != fp_b or fp_a == fp_c:
            return "FAIL", "Error fingerprint stability/discrimination failed", "", "qa", ""
        return "PASS", "Error fingerprint normalization & stability verified", "", "", ""

    def _chk_privacy_redactor() -> tuple[str, str, str, str, str]:
        sample = (
            "Error at " + "/Users/" + "someone/dev/app.py "
            + "host " + "100.64." + "12.34 "
            + "token=" + "sk" + "-abcdefgh1234567890 "
            + "model " + "corpproxy/" + "anthropic/claude-opus-5"
        )
        scrubbed = redact_incident_text(sample)
        leaks = assert_privacy_clean(scrubbed, strict=True, allow_test_placeholders=False)
        if leaks:
            return "FAIL", f"Redactor left privacy leaks: {leaks}", scrubbed, "privacy", ""
        cat, fp, _ = classify_incident("Error: unknown option '--add-dir'")
        if cat != "cli_flag_drift" or len(fp) != 16:
            return "FAIL", f"Incident classifier mismatch: {cat}/{fp}", "", "selftest", ""
        return "PASS", "Privacy redactor & incident classifier verified", "", "", ""

    def _chk_model_stack() -> tuple[str, str, str, str, str]:
        if model_stack is None:
            return "SKIP", "model_stack module not loaded", "", "", ""
        extract_ver = getattr(model_stack, "extract_version", None)
        detect_fam = getattr(model_stack, "detect_model_family", None)
        if callable(extract_ver):
            v_hi = extract_ver("claude-opus-5-6-high")
            v_lo = extract_ver("claude-opus-5-5-high")
            if not (v_hi > v_lo):
                return "FAIL", f"model_stack version ordering failed: {v_hi} <= {v_lo}", "", "model_stack", ""
        if callable(detect_fam):
            if detect_fam("claude-opus-5-5-high") != "claude" or detect_fam("grok-4.7") != "grok":
                return "FAIL", "model_stack family detection failed", "", "model_stack", ""
        return "PASS", "model_stack version & family heuristics verified", "", "", ""

    for cid, fn in (
        ("l0.bundle_manifest", _chk_manifest),
        ("l0.worker_guard_matrix", _chk_worker_guard),
        ("l0.spec_and_routing", _chk_spec_routing),
        ("l0.dag_and_scope", _chk_dag_scope),
        ("l0.error_fingerprint", _chk_fingerprint),
        ("l0.privacy_redactor", _chk_privacy_redactor),
        ("l0.model_stack", _chk_model_stack),
    ):
        results.append(_timed_check(cid, "l0", fn))
    return results


# ---------------------------------------------------------------------------
# L1: Sandboxed in-tempdir E2E checks (<3s, zero external CLIs, zero real HOME writes)
# ---------------------------------------------------------------------------


def run_builtin_l1() -> list[CheckResult]:
    """Run sandboxed E2E checks inside a fresh TemporaryDirectory (never writes real HFLOW_HOME)."""
    results: list[CheckResult] = []
    with tempfile.TemporaryDirectory(prefix="hflow-selftest-l1-") as tmp_str:
        tmp = Path(tmp_str).resolve()
        repo_dir = tmp / "repo"
        repo_dir.mkdir()
        hflow_dir = tmp / "hflow-home"
        hflow_dir.mkdir()
        db_path = hflow_dir / "ledger.db"
        state: dict[str, Any] = {}

        def _git(*args: str) -> str:
            env = {
                **os.environ,
                "GIT_AUTHOR_NAME": "hflow-selftest",
                "GIT_AUTHOR_EMAIL": "selftest@example.invalid",
                "GIT_COMMITTER_NAME": "hflow-selftest",
                "GIT_COMMITTER_EMAIL": "selftest@example.invalid",
            }
            proc = subprocess.run(
                ["git", *args],
                cwd=str(repo_dir),
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if proc.returncode != 0:
                raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.strip() or proc.stdout.strip()}")
            return proc.stdout.strip()

        def _chk_substrate() -> tuple[str, str, str, str, str]:
            _git("init", "-q")
            (repo_dir / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
            _git("add", "app.py")
            _git("commit", "-q", "-m", "init")
            head_sha = _git("rev-parse", "HEAD")

            ledger = Ledger(db_path=db_path, runs_root=hflow_dir / "runs")
            comms = EventComms(ledger, hc_wakeup_fn=lambda _tid, _ptr: False)
            mem = SharedMemory(ledger, comms)

            spec = ExecutionSpec(
                task_id="selftest-task",
                project="selftest",
                repo_path=str(repo_dir),
                title="Sandbox E2E check",
                description="Verify WAL ledger, comms, and shared memory",
                formation="decompose",
            )
            run = ledger.create_run(spec, base_sha=head_sha, target_ref="HEAD", resolved_mode="decompose")
            run_id = run["run_id"]
            mem.create_board(
                run_id,
                [
                    BoardTask(id="t1", title="Part 1", allowed_paths=["app.py"]),
                    BoardTask(id="t2", title="Part 2", depends_on=["t1"], allowed_paths=["app.py"]),
                ],
            )
            runnable = [t.id for t in mem.runnable_tasks(run_id)]
            if runnable != ["t1"]:
                return "FAIL", f"Expected runnable ['t1'], got {runnable}", "", "memory", ""

            ledger.register_attempt(
                run_id, "t1", "att-1", runner="mock", role="worker", work_dir=str(repo_dir), branch="HEAD",
            )
            comms.publish_briefing(
                Briefing(run_id, "t1", "att-1", "worker", "decompose", head_sha, "HEAD", "Sandbox objective")
            )
            sent = comms.send_mention(run_id, actor="t1", to="coordinator", text="ready", task_id="t1", attempt_id="att-1", wakeup=False)
            waited = comms.wait_for(run_id, for_event="mention", to="coordinator", timeout_secs=1.0, poll_interval=0.01)
            if waited.status != "matched" or not waited.events:
                return "FAIL", f"Comms wait_for failed: {waited.status}", "", "comms", ""
            comms.ack_mention(run_id, sent.event_id, actor="coordinator")

            snap_sha = memory.freeze_git_snapshot(str(repo_dir))
            if len(snap_sha) < 12:
                return "FAIL", f"Invalid git snapshot SHA: {snap_sha}", "", "memory", ""

            ckpt = NextCheckpoint(
                checkpoint_id="next-selftest-1",
                run_id=run_id,
                task_id="t1",
                attempt_id="att-1",
                base_sha=head_sha,
                snapshot_sha=snap_sha,
                branch="HEAD",
                runner="mock",
                completed=["step-1"],
                remaining=["step-2"],
                verify_passed=True,
            )
            mem.publish_next(ckpt)
            mem.resume_from_next(ckpt.checkpoint_id, "att-2")
            try:
                mem.resume_from_next(ckpt.checkpoint_id, "att-3")
                return "FAIL", "Double Next consume did not raise conflict", "", "memory", ""
            except LedgerConflictError:
                pass

            v_main = AuditVerdict(
                passed=True, verify_passed=True, auditor_runner="mock", summary="mainline ok",
                run_id=run_id, task_id="t1", attempt_id="att-1", subject_sha=snap_sha, kind="mainline",
                model_family="openai",
            )
            v_aud = AuditVerdict(
                passed=True, verify_passed=True, auditor_runner="claude", summary="audit ok",
                run_id=run_id, task_id="t1", attempt_id="att-1", subject_sha=snap_sha, kind="independent_audit",
                model_family="claude",
            )
            mem.submit_verdict(v_main)
            mem.submit_verdict(v_aud)
            cmp = mem.compare_run_verdict(run_id, v_aud.verdict_id, v_main.verdict_id)
            if cmp.outcome != "match_pass":
                return "FAIL", f"Verdict comparison mismatch: {cmp.outcome}", "", "memory", ""

            state["ledger"] = ledger
            state["run_id"] = run_id
            state["head_sha"] = head_sha
            return "PASS", "WAL Ledger + Comms + SharedMemory (snapshot/Next CAS/verdict) verified", "", "", ""

        def _chk_mock_verify() -> tuple[str, str, str, str, str]:
            ledger = state.get("ledger")
            run_id = state.get("run_id")
            head_sha = state.get("head_sha")
            if not ledger or not run_id:
                return "SKIP", "Skipped because substrate check failed", "", "", ""
            rm = ResourceManager(ledger)
            vr = rm.run_verification(
                f"{sys.executable} -c \"print('selftest-verify-ok')\"",
                str(repo_dir),
                subject_sha=head_sha,
                run_id=run_id,
                task_id="t1",
                attempt_id="att-1",
                log_dir=hflow_dir / "logs",
            )
            saved = ledger.list_verify_results(run_id, subject_sha=head_sha)
            if not vr.passed or "selftest-verify-ok" not in vr.output_tail or not saved:
                return "FAIL", f"Mock verification failed: status={vr.status}", vr.output_tail, "verify", ""
            return "PASS", "Mock runner verification & ledger persistence verified", "", "", ""

        def _chk_graph_renders() -> tuple[str, str, str, str, str]:
            run_id = state.get("run_id")
            if not run_id:
                return "SKIP", "Skipped because substrate check failed", "", "", ""
            snap = graph.build_run_graph(db_path, run_id, live=False)
            if snap.get("schema_version") != GRAPH_SCHEMA_VERSION or not snap.get("nodes"):
                return "FAIL", "Invalid GraphSnapshot projection", "", "graph", ""
            uni = viz_tui.render_graph_snapshot(snap, fmt="unicode", width=90)
            js_text = viz_tui.render_graph_snapshot(snap, fmt="json")
            mmd = viz_tui.render_graph_snapshot(snap, fmt="mermaid")
            html_text = viz_web.render_standalone_html(snap, api_token="must-not-leak-token")
            parsed = json.loads(js_text)
            if not uni.strip() or parsed["scope"]["id"] != run_id or "flowchart LR" not in mmd:
                return "FAIL", "Graph renderer output invalid", "", "viz", ""
            if "<!doctype html>" not in html_text.lower() or "must-not-leak-token" in html_text:
                return "FAIL", "Standalone HTML render invalid or leaked api_token", "", "viz", ""
            return "PASS", f"Graph renders OK ({len(snap['nodes'])} nodes, unicode/json/mermaid/html)", "", "", ""

        def _chk_viz_web() -> tuple[str, str, str, str, str]:
            run_id = state.get("run_id")
            if not run_id:
                return "SKIP", "Skipped because substrate check failed", "", "", ""
            server = viz_web.create_viz_server(
                db_path=db_path, run_id=run_id, repo_path=str(repo_dir), port=0, focus_enabled=False,
            )
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
            thread.start()
            try:
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                with opener.open(f"{server.origin}/api/health", timeout=5) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                with opener.open(f"{server.origin}/api/snapshot", timeout=5) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                if not health.get("ok") or payload.get("scope", {}).get("id") != run_id:
                    return "FAIL", "viz_web loopback API returned unexpected payload", "", "viz_web", ""
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)
            return "PASS", f"Loopback viz_web /api/health & /api/snapshot verified (port={server.server_port})", "", "", ""

        def _chk_worker_guard_subproc() -> tuple[str, str, str, str, str]:
            cmd, extra_env = _find_self_invocation()
            env = {
                **os.environ,
                **extra_env,
                "HFLOW_WORKER": "1",
                "HFLOW_HOME": str(hflow_dir),
                "HFLOW_LEDGER_DB": str(db_path),
            }
            proc = subprocess.run(
                [*cmd, "spawn"],
                cwd=str(repo_dir),
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if proc.returncode != EXIT_FORBIDDEN:
                return (
                    "FAIL",
                    f"Expected HFLOW_WORKER=1 spawn exit {EXIT_FORBIDDEN}, got {proc.returncode}",
                    _combined_text(proc),
                    "worker_guard",
                    "",
                )
            return "PASS", f"Subprocess HFLOW_WORKER=1 guard verified (exit={EXIT_FORBIDDEN})", "", "", ""

        for cid, fn in (
            ("l1.ledger_comms_memory", _chk_substrate),
            ("l1.mock_verify", _chk_mock_verify),
            ("l1.graph_renders", _chk_graph_renders),
            ("l1.viz_web_loopback", _chk_viz_web),
            ("l1.worker_guard_subprocess", _chk_worker_guard_subproc),
        ):
            results.append(_timed_check(cid, "l1", fn))
    return results


# ---------------------------------------------------------------------------
# L2: Parallel live environment, CLI adapter contract & live model catalog probes
# ---------------------------------------------------------------------------


def _find_binary(binary: str, which_fn: Callable[[str], str | None], *, is_custom_which: bool) -> str | None:
    found = which_fn(binary)
    if found:
        return found
    if is_custom_which:
        return None
    if binary == "hc":
        cand = Path.home() / ".local" / "bin" / "hc"
        return str(cand) if cand.is_file() else None
    if binary == "herdr-app":
        cand = Path("/Applications/Herdr.app/Contents/MacOS/Herdr")
        return str(cand) if cand.is_file() else None
    return None


def _load_cli_manifest(binary: str) -> Any:
    try:
        return executor_manifest.get_executor_manifest(binary, config=load_user_config())
    except Exception:
        return None


def _flag_advertised(flag: str, advertised: set[str]) -> bool:
    aliases = _FLAG_ALIASES.get(flag, (flag,))
    return any(alias in advertised for alias in aliases)


def _missing_flags(required: Sequence[str], advertised: set[str]) -> list[str]:
    return sorted(flag for flag in required if not _flag_advertised(flag, advertised))


def _deprecated_flags_near_help(help_text: str, flags: Sequence[str]) -> list[str]:
    hits: list[str] = []
    blob = help_text or ""
    for flag in flags:
        if not flag:
            continue
        for match in re.finditer(re.escape(flag), blob):
            window = blob[max(0, match.start() - 96) : match.end() + 96]
            if re.search(r"deprecated", window, re.IGNORECASE):
                hits.append(flag)
                break
    return hits


def _expected_headless_flags(binary: str, *, unified_cursor: bool) -> set[str]:
    runner = _CLI_PRIMARY_RUNNER.get(binary, binary)
    supports_ro = binary in {"codex", "claude", "agy"} or (binary == "cursor-agent" and not unified_cursor)
    profile = RunnerProfile(
        id=runner,
        adapter="headless",
        binary=binary,
        model_id="placeholder",
        model_family="unknown",
        supports_add_dir=binary != "grok" and not unified_cursor,
        supports_readonly=supports_ro,
    )
    opts = list(ResourceManager._headless_options(profile, False))
    if supports_ro:
        opts.extend(ResourceManager._headless_options(profile, True))
    flags = {arg.split("=", 1)[0] for arg in opts if arg.startswith("-")}
    flags.add("--model")
    return flags


@contextmanager
def _l2_shadow_probe_env(binary: str, sandbox_mode: str) -> Iterator[tuple[dict[str, str] | None, Path | None]]:
    if _normalize_sandbox_mode(sandbox_mode) != "shadow":
        yield None, None
        return
    with tempfile.TemporaryDirectory(prefix=f"hflow-l2-{binary}-") as probe_dir:
        probe_path = Path(probe_dir)
        yield shadow_sandbox.build_shadow_env(binary, probe_path), probe_path


def _is_real_subprocess_runner(run_cmd: Callable[..., subprocess.CompletedProcess[Any]]) -> bool:
    return run_cmd is subprocess.run


def _l2_kernel_write_guard_active(
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    sandbox_mode: str,
) -> bool:
    return (
        _normalize_sandbox_mode(sandbox_mode) == "shadow"
        and _is_real_subprocess_runner(run_cmd)
        and shadow_sandbox.is_sandbox_exec_available()
    )


def _snapshot_all_host_cli_homes() -> dict[str, Any]:
    snap = getattr(shadow_sandbox, "snapshot_all_host_cli_homes_meta", None)
    if callable(snap):
        result = snap()
    else:
        result = shadow_sandbox.snapshot_host_cli_home_meta(None)
    return result if isinstance(result, dict) else {}


def _compare_host_cli_homes(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    compare_fn = getattr(shadow_sandbox, "compare_host_cli_home_meta", None)
    if callable(compare_fn):
        result = compare_fn(before, after)
        if isinstance(result, dict):
            truncated = bool(result.get("truncated"))
            host_untouched = bool(result.get("host_untouched")) and not truncated
            verified = bool(result.get("verified")) and not truncated
            return {
                "host_untouched": host_untouched,
                "verified": verified,
                "truncated": truncated,
            }
    truncated_fn = getattr(shadow_sandbox, "_snapshot_truncated", None)
    if callable(truncated_fn):
        truncated = bool(truncated_fn(before) or truncated_fn(after))
    else:
        truncated = bool((before or {}).get("truncated") or (after or {}).get("truncated"))
        for snap in (before, after):
            homes = (snap or {}).get("homes")
            if isinstance(homes, dict) and any(
                isinstance(item, dict) and item.get("truncated") for item in homes.values()
            ):
                truncated = True
    untouched = False
    untouched_fn = getattr(shadow_sandbox, "host_cli_home_untouched", None)
    if callable(untouched_fn) and not truncated:
        try:
            untouched = bool(untouched_fn(before, after))
        except Exception:
            untouched = False
    return {
        "host_untouched": bool(untouched) and not truncated,
        "verified": bool(untouched) and not truncated,
        "truncated": truncated,
    }


def _host_cli_home_change_reason(before: dict[str, Any], after: dict[str, Any]) -> str:
    comparison = _compare_host_cli_homes(before, after)
    if comparison.get("truncated"):
        return "host_cli_home_truncated"
    if not comparison.get("host_untouched"):
        return "host_cli_home_mutated"
    return ""


def _cli_name_from_cmd(cmd: Sequence[str] | None) -> str:
    if not cmd:
        return "cli"
    name = Path(str(cmd[0])).name
    if name.endswith(".exe"):
        name = name[:-4]
    return name or "cli"


def _wrap_shadow_discovery_run_cmd(
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    sandbox_mode: str,
    *,
    kernel_enforced: bool = False,
    bin_to_cli: Mapping[str, str] | None = None,
    guard_state: dict[str, str] | None = None,
) -> Callable[..., subprocess.CompletedProcess[Any]]:
    if _normalize_sandbox_mode(sandbox_mode) != "shadow":
        def _passthrough(cmd: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[Any]:
            kwargs.setdefault("stdin", subprocess.DEVNULL)
            return run_cmd(cmd, **kwargs)

        return _passthrough

    def _wrapped(cmd: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[Any]:
        kwargs.setdefault("stdin", subprocess.DEVNULL)
        raw_exe = str(cmd[0]).strip() if cmd else ""
        exe_name = _cli_name_from_cmd(cmd)
        binary = (
            (bin_to_cli.get(raw_exe) or bin_to_cli.get(exe_name) or exe_name)
            if bin_to_cli
            else exe_name
        )
        with tempfile.TemporaryDirectory(prefix=f"hflow-l2-disc-{binary}-") as probe_dir:
            probe_path = Path(probe_dir)
            base_env = kwargs.get("env")
            if kernel_enforced:
                wrapped_cmd, used, _ = shadow_sandbox.wrap_sandbox_exec_cmd(
                    cmd, probe_path, allow_network=True, base_env=base_env,
                )
                if used:
                    kwargs["env"] = shadow_sandbox.build_shadow_discovery_env(
                        binary, probe_path, base_env=base_env
                    )
                    return run_cmd(wrapped_cmd, **kwargs)
                # Kernel write guard unavailable at wrap time (TOCTOU): fail safe to isolated
                # shadow env + before/after host CLI home snapshots instead of running unwrapped
                # against real HOME with zero snapshot verification.
                if executor_manifest.canonical_cli_name(binary) == "omp":
                    kwargs["env"] = shadow_sandbox.build_shadow_discovery_env(
                        binary, probe_path, base_env=base_env
                    )
                else:
                    kwargs["env"] = shadow_sandbox.build_shadow_env(binary, probe_path, base_env=base_env)
                before_fb = _snapshot_all_host_cli_homes()
                try:
                    return run_cmd(cmd, **kwargs)
                finally:
                    after_fb = _snapshot_all_host_cli_homes()
                    fb_reason = _host_cli_home_change_reason(before_fb, after_fb)
                    if fb_reason and guard_state is not None and not guard_state.get("host_reason"):
                        guard_state["host_reason"] = fb_reason
            if executor_manifest.canonical_cli_name(binary) == "omp":
                kwargs["env"] = shadow_sandbox.build_shadow_discovery_env(
                    binary, probe_path, base_env=base_env
                )
            else:
                kwargs["env"] = shadow_sandbox.build_shadow_env(binary, probe_path, base_env=base_env)
            return run_cmd(cmd, **kwargs)

    return _wrapped


def _probe_single_cli(
    binary: str,
    bin_path: str | None,
    *,
    required: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    sandbox_mode: str = "shadow",
) -> tuple[CheckResult, dict[str, Any]]:
    started = time.monotonic()
    meta: dict[str, Any] = {
        "binary": binary,
        "installed": bool(bin_path),
        "path": bin_path or "",
        "version": "",
        "unified_cursor": False,
        "healthy": False,
    }
    if not bin_path:
        dur = int((time.monotonic() - started) * 1000)
        if required:
            return (
                CheckResult(
                    id=f"l2.cli.{binary}",
                    tier="l2",
                    status="FAIL",
                    duration_ms=dur,
                    summary=f"{binary}: required CLI not installed",
                    failure_domain="missing_cli",
                    remediation=f"Install '{binary}' on PATH or remove it from --require-cli.",
                ),
                meta,
            )
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="SKIP",
                duration_ms=dur,
                summary=f"{binary}: not installed",
            ),
            meta,
        )

    kernel_enforced = _l2_kernel_write_guard_active(run_cmd, sandbox_mode)
    with _l2_shadow_probe_env(binary, sandbox_mode) as (probe_env, probe_root):
        return _probe_single_cli_installed(
            binary,
            bin_path,
            required=required,
            run_cmd=run_cmd,
            started=started,
            meta=meta,
            probe_env=probe_env,
            probe_root=probe_root,
            kernel_enforced=kernel_enforced,
        )


def _probe_single_cli_installed(
    binary: str,
    bin_path: str,
    *,
    required: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    started: float,
    meta: dict[str, Any],
    probe_env: dict[str, str] | None,
    probe_root: Path | None = None,
    kernel_enforced: bool = False,
) -> tuple[CheckResult, dict[str, Any]]:
    before_host = {} if kernel_enforced else _snapshot_all_host_cli_homes()
    result: tuple[CheckResult, dict[str, Any]] | None = None
    host_reason = ""
    guard_state: dict[str, str] = {}
    body_exc: Exception | None = None
    try:
        result = _probe_single_cli_installed_body(
            binary,
            bin_path,
            required=required,
            run_cmd=run_cmd,
            started=started,
            meta=meta,
            probe_env=probe_env,
            probe_root=probe_root,
            kernel_enforced=kernel_enforced,
            guard_state=guard_state,
        )
    except Exception as exc:
        body_exc = exc
    finally:
        if not kernel_enforced:
            after_host = _snapshot_all_host_cli_homes()
            host_reason = _host_cli_home_change_reason(before_host, after_host)
    if not host_reason and guard_state.get("host_reason"):
        host_reason = guard_state["host_reason"]
    if host_reason:
        meta["healthy"] = False
        dur = int((time.monotonic() - started) * 1000)
        label = "truncated" if host_reason == "host_cli_home_truncated" else "mutated"
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"{binary}: host CLI home {label} during version/help probe ({host_reason})",
                detail=host_reason,
                failure_domain=host_reason,
                remediation="Re-run L2 probes in shadow mode and inspect host coding-CLI home directories.",
            ),
            meta,
        )
    if body_exc is not None:
        if isinstance(body_exc, (OSError, UnicodeError, ValueError)):
            meta["healthy"] = False
            dur = int((time.monotonic() - started) * 1000)
            return (
                CheckResult(
                    id=f"l2.cli.{binary}",
                    tier="l2",
                    status="FAIL",
                    duration_ms=dur,
                    summary=f"{binary}: version/help probe failed ({body_exc.__class__.__name__}: {body_exc})",
                    detail=str(body_exc),
                    failure_domain="cli_compat",
                    remediation=f"Check '{binary} --help' output encoding and executable health.",
                ),
                meta,
            )
        raise body_exc
    assert result is not None
    return result


def _probe_single_cli_installed_body(
    binary: str,
    bin_path: str,
    *,
    required: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    started: float,
    meta: dict[str, Any],
    probe_env: dict[str, str] | None,
    probe_root: Path | None = None,
    kernel_enforced: bool = False,
    guard_state: dict[str, str] | None = None,
) -> tuple[CheckResult, dict[str, Any]]:
    def _run_probe(cmd: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[Any]:
        if probe_env is not None:
            kwargs["env"] = probe_env
        kwargs.setdefault("stdin", subprocess.DEVNULL)
        if kernel_enforced and probe_root is not None:
            wrapped_cmd, used, _ = shadow_sandbox.wrap_sandbox_exec_cmd(
                cmd, probe_root, allow_network=False
            )
            if used:
                return run_cmd(wrapped_cmd, **kwargs)
            before_fb = _snapshot_all_host_cli_homes()
            try:
                return run_cmd(cmd, **kwargs)
            finally:
                after_fb = _snapshot_all_host_cli_homes()
                fb_reason = _host_cli_home_change_reason(before_fb, after_fb)
                if fb_reason and guard_state is not None and not guard_state.get("host_reason"):
                    guard_state["host_reason"] = fb_reason
        return run_cmd(cmd, **kwargs)

    manifest = _load_cli_manifest(binary)
    help_argv = list(manifest.help_argv) if manifest is not None and manifest.help_argv else ["--help"]
    try:
        help_proc = _run_probe(
            [bin_path, *help_argv],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=10,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        dur = int((time.monotonic() - started) * 1000)
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"{binary} --help timed out",
                detail=str(exc),
                failure_domain="probe_timeout",
                remediation=f"Check why '{binary} --help' hung or took >10s.",
            ),
            meta,
        )
    except OSError as exc:
        dur = int((time.monotonic() - started) * 1000)
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"{binary} failed to execute: {exc}",
                detail=str(exc),
                failure_domain="cli_compat",
            ),
            meta,
        )

    help_text = _combined_text(help_proc)
    if help_proc.returncode != 0:
        dur = int((time.monotonic() - started) * 1000)
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"{binary} --help exited {help_proc.returncode}",
                detail=help_text[:400],
                failure_domain="cli_compat",
                remediation=f"Reinstall or repair '{binary}'; --help returned exit {help_proc.returncode}.",
            ),
            meta,
        )

    advertised = set(resources._HELP_FLAGS.findall(help_text))
    unified_cursor = binary == "cursor-agent" and ("--always-approve" in advertised and "--permission-mode" in advertised)
    meta["unified_cursor"] = unified_cursor
    if binary == "cursor-agent":
        meta["supports_reasoning_effort"] = "--reasoning-effort" in advertised

    # Best-effort version probe
    try:
        version_argv = list(manifest.version_argv) if manifest is not None and manifest.version_argv else ["--version"]
        ver_proc = _run_probe(
            [bin_path, *version_argv],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=5,
            check=False,
        )
        if ver_proc.returncode == 0:
            meta["version"] = _extract_version_line(ver_proc)
    except Exception:
        pass

    # Interactive flags: prefer executor_manifest, keep unified-cursor dialect overlay.
    if unified_cursor:
        interactive_req = set(_UNIFIED_CURSOR_INTERACTIVE_FLAGS)
    elif manifest is not None and manifest.capability_probes.required_flags:
        interactive_req = set(manifest.capability_probes.required_flags)
    else:
        interactive_req = set(v1_driver.CLI_FLAG_PROBES.get(binary, ()))
    missing_interactive = _missing_flags(sorted(interactive_req), advertised)

    # Headless flags (for codex, headless flags live on `codex exec --help`)
    headless_advertised = advertised
    headless_help_text = help_text
    if binary == "codex":
        try:
            exec_proc = _run_probe(
                [bin_path, "exec", "--help"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=10,
                check=False,
            )
            if exec_proc.returncode != 0:
                dur = int((time.monotonic() - started) * 1000)
                return (
                    CheckResult(
                        id=f"l2.cli.{binary}",
                        tier="l2",
                        status="FAIL",
                        duration_ms=dur,
                        summary=f"codex exec --help exited {exec_proc.returncode}",
                        detail=_combined_text(exec_proc)[:400],
                        failure_domain="cli_compat",
                    ),
                    meta,
                )
            headless_help_text = _combined_text(exec_proc)
            headless_advertised = set(resources._HELP_FLAGS.findall(headless_help_text))
        except subprocess.TimeoutExpired as exc:
            dur = int((time.monotonic() - started) * 1000)
            return (
                CheckResult(
                    id=f"l2.cli.{binary}",
                    tier="l2",
                    status="FAIL",
                    duration_ms=dur,
                    summary="codex exec --help timed out",
                    detail=str(exc),
                    failure_domain="probe_timeout",
                ),
                meta,
            )

    if unified_cursor:
        headless_req = _expected_headless_flags(binary, unified_cursor=True)
    elif manifest is not None and manifest.capability_probes.headless_required_flags:
        headless_req = set(manifest.capability_probes.headless_required_flags)
    else:
        headless_req = _expected_headless_flags(binary, unified_cursor=unified_cursor)
    missing_headless = _missing_flags(sorted(headless_req), headless_advertised)
    if binary == "codex" and not _flag_advertised("--ask-for-approval", advertised):
        missing_headless = sorted({*missing_headless, "--ask-for-approval"})

    policy_notes: list[str] = []
    if binary == "grok":
        if "--add-dir" in interactive_req or "--add-dir" in headless_req:
            missing_interactive.append("policy:grok-must-omit---add-dir")
        else:
            policy_notes.append("grok cwd-only policy (--add-dir omitted)")
    if binary == "cursor-agent":
        policy_notes.append("mode=" + ("unified" if unified_cursor else "legacy"))

    dur = int((time.monotonic() - started) * 1000)
    if missing_interactive or missing_headless:
        parts: list[str] = []
        if missing_interactive:
            parts.append(f"interactive missing: {', '.join(missing_interactive)}")
        if missing_headless:
            parts.append(f"headless missing: {', '.join(missing_headless)}")
        detail = f"{binary} --help is missing flags ({'; '.join(parts)})"
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"{binary} CLI flag drift: {'; '.join(parts)}",
                detail=detail,
                failure_domain="cli_compat",
                remediation=(
                    f"Update CLI_FLAG_PROBES / ResourceManager._headless_options for {binary}, "
                    "then run 'hflow evolve export-fixture'."
                ),
            ),
            meta,
        )

    meta["healthy"] = True
    ver_tag = f" ({meta['version']})" if meta["version"] else ""
    note_tag = f" [{', '.join(policy_notes)}]" if policy_notes else ""
    deprecated = tuple(manifest.capability_probes.deprecated_flags) if manifest is not None else ()
    dep_hits = _deprecated_flags_near_help(help_text + "\n" + headless_help_text, deprecated)
    if dep_hits:
        return (
            CheckResult(
                id=f"l2.cli.{binary}",
                tier="l2",
                status="WARN",
                duration_ms=dur,
                summary=(
                    f"{binary}{ver_tag}: flags verified with cli_flag_deprecation "
                    f"({', '.join(dep_hits)}){note_tag}"
                ),
                detail=f"cli_flag_deprecation: {', '.join(dep_hits)} marked Deprecated near help text",
                failure_domain="cli_flag_deprecation",
                remediation=_RESOLUTION_HINTS["cli_flag_deprecation"],
            ),
            meta,
        )
    return (
        CheckResult(
            id=f"l2.cli.{binary}",
            tier="l2",
            status="PASS",
            duration_ms=dur,
            summary=(
                f"{binary}{ver_tag}: {len(interactive_req)} interactive + "
                f"{len(headless_req)} headless flags verified{note_tag}"
            ),
            detail=f"path={bin_path}",
        ),
        meta,
    )


def _probe_hc(
    bin_path: str | None,
    *,
    required: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
) -> CheckResult:
    started = time.monotonic()
    if not bin_path:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id="l2.core.hc",
            tier="l2",
            status="FAIL" if required else "SKIP",
            duration_ms=dur,
            summary="hc not installed" if not required else "hc required but not installed",
            failure_domain="missing_cli" if required else "",
        )
    try:
        ver_proc = run_cmd([bin_path, "--version"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5, check=False)
        help_proc = run_cmd([bin_path, "--help"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5, check=False)
        help_text = _combined_text(help_proc)
        missing_subs = [
            sub for sub in _HC_REQUIRED_SUBCOMMANDS
            if not re.search(rf"(?<![\w-]){re.escape(sub)}(?![\w-])", help_text)
        ]
        if help_proc.returncode != 0 or missing_subs:
            dur = int((time.monotonic() - started) * 1000)
            return CheckResult(
                id="l2.core.hc",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"hc subcommand drift: missing {', '.join(missing_subs) or 'non-zero --help'}",
                detail=f"hc --help is missing subcommands: {', '.join(missing_subs)}",
                failure_domain="cli_compat",
                remediation="Upgrade/reinstall herdr-core (hc) or update hflow hc invocation contract.",
            )
        ls_proc = run_cmd([bin_path, "ls", "--json"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5, check=False)
        ver = _extract_version_line(ver_proc)
        dur = int((time.monotonic() - started) * 1000)
        if ls_proc.returncode != 0:
            return CheckResult(
                id="l2.core.hc",
                tier="l2",
                status="WARN",
                duration_ms=dur,
                summary=f"hc {ver} flags OK, but 'hc ls --json' unavailable (daemon down?)",
                detail=_combined_text(ls_proc)[:300],
            )
        try:
            raw_hc = json.loads((ls_proc.stdout or "").strip() or "[]")
            tlist = raw_hc.get("terminals", []) if isinstance(raw_hc, dict) else (raw_hc if isinstance(raw_hc, list) else [])
            hf_cnt = sum(1 for tm in tlist if isinstance(tm, dict) and str(tm.get("name") or "").startswith("hf-"))
        except ValueError as exc:
            return CheckResult(
                id="l2.core.hc",
                tier="l2",
                status="WARN",
                duration_ms=dur,
                summary=f"hc {ver} 'hc ls --json' returned invalid JSON: {exc}",
                detail=_combined_text(ls_proc)[:300],
            )
        ver_label = ver if ver.lower().startswith("hc") else (f"hc {ver}" if ver else "hc")
        return CheckResult(
            id="l2.core.hc",
            tier="l2",
            status="PASS",
            duration_ms=dur,
            summary=f"{ver_label}: subcommands & JSON verified (live hf-*={hf_cnt})",
            detail=f"live_hf_terminals={hf_cnt}",
        )
    except subprocess.TimeoutExpired as exc:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id="l2.core.hc",
            tier="l2",
            status="FAIL",
            duration_ms=dur,
            summary="hc probe timed out",
            detail=str(exc),
            failure_domain="probe_timeout",
        )
    except OSError as exc:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id="l2.core.hc",
            tier="l2",
            status="FAIL",
            duration_ms=dur,
            summary=f"hc execution failed: {exc}",
            failure_domain="cli_compat",
        )


def _orphan_live_hf(terminals: list[Any]) -> tuple[int, list[str]]:
    """Count live ``hf-*`` terminals owned by a dead coordinator or a finished run.

    ``reconcile_dead_runs(..., apply=False)`` is read-only. A missing ledger or
    any lookup error yields no warning rather than a failed doctor check.
    """
    if not terminals:
        return 0, []
    try:
        from .contracts import default_ledger_path
        from .ledger import Ledger
        from .prune import _HFLOW_RUN_ID_RE, _lookup_keys, _terminal_command_text, _terminal_idents
        from . import worktree_gc

        db_path = default_ledger_path()
        if db_path.is_symlink() or not db_path.is_file():
            return 0, []
        runs_root = db_path.parent / "runs"
        ledger = Ledger(db_path, runs_root, read_only=True)
        dead = {
            str(run_id)
            for run_id in (
                worktree_gc.reconcile_dead_runs(
                    ledger, [runs_root], apply=False,
                ).get("reconciled_runs") or []
            )
            if str(run_id)
        }
        runs = ledger.list_runs(limit=2**63 - 1)
    except Exception:
        return 0, []

    finished: set[str] = set()
    tid_owner: dict[str, str] = {}
    for run in runs or []:
        if not isinstance(run, dict):
            continue
        run_id = str(run.get("run_id") or "").strip()
        if not run_id:
            continue
        if str(run.get("status") or "").strip().lower() in _ORPHAN_RUN_STATUSES:
            finished.add(run_id)
        try:
            attempts = ledger.list_attempts(run_id)
        except Exception:
            continue
        for attempt in attempts or []:
            if not isinstance(attempt, dict):
                continue
            tid = str(attempt.get("terminal_id") or "").strip()
            if tid and tid not in tid_owner:
                tid_owner[tid] = run_id

    owned: list[str] = []
    count = 0
    for term in terminals:
        if not isinstance(term, dict):
            continue
        owners = [
            match.group(1).strip()
            for match in _HFLOW_RUN_ID_RE.finditer(_terminal_command_text(term))
            if match.group(1).strip()
        ]
        owner = next((run_id for run_id in owners if run_id in dead or run_id in finished), "")
        if not owner:
            for ident in _terminal_idents(term):
                for key in _lookup_keys(ident):
                    candidate = tid_owner.get(key, "")
                    if candidate and (candidate in dead or candidate in finished):
                        owner = candidate
                        break
                if owner:
                    break
        if not owner:
            continue
        count += 1
        if owner not in owned:
            owned.append(owner)
    return count, owned


def _probe_shell_hygiene(
    hc_path: str | None,
    *,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    is_posix: bool | None = None,
    inventory_fn: Callable[[], Any] | None = None,
) -> CheckResult:
    """Count shell processes and finished Herdr terminals without modifying either.

    Finished terminals come from Herdr's on-disk inventory for the session
    ``hc rm`` would use (``HC_SOCKET`` when set, otherwise ``HC_SESSION``).
    The probe does not execute ``hc ls`` and does not start Herdr core.
    A readable inventory is counted even when ``hc`` is not on ``PATH``.
    ``inventory_fn`` overrides that read in tests. A missing inventory counts
    as zero terminals; an unreadable or invalid one omits the terminal counts.
    """
    started = time.monotonic()
    counts: dict[str, int] = {}

    def capture(cmd: list[str]) -> str | None:
        try:
            proc = run_cmd(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=5,
                check=False,
            )
        except (OSError, subprocess.SubprocessError, UnicodeError, KeyError, AssertionError):
            # Injected runners may reject commands their fixtures do not cover.
            return None
        if getattr(proc, "returncode", None) != 0:
            return None
        stdout = getattr(proc, "stdout", None)
        return stdout if isinstance(stdout, str) else None

    if is_posix is None:
        is_posix = os.name == "posix"
    process_table = capture(["ps", "-eo", "pid=,ppid=,comm="]) if is_posix else None
    if process_table is not None:
        total_zsh = orphan_zsh = gitstatusd = 0
        has_process_rows = False
        for row in process_table.splitlines():
            columns = row.strip().split(maxsplit=2)
            if len(columns) != 3:
                continue
            pid, ppid, comm = columns
            try:
                parent_pid = int(ppid)
                if int(pid) < 0 or parent_pid < 0:
                    continue
            except ValueError:
                continue
            has_process_rows = True
            name = os.path.basename(comm).lstrip("-")
            if name == "zsh":
                total_zsh += 1
                orphan_zsh += int(parent_pid == 1)
            elif name.startswith("gitstatusd"):
                gitstatusd += 1
        if has_process_rows or not process_table.strip():
            counts.update(total_zsh=total_zsh, orphan_zsh=orphan_zsh, gitstatusd=gitstatusd)

    # ``hc_path`` is only the discovered binary. Inventory stays available when it is missing.
    _ = hc_path
    try:
        if inventory_fn is not None:
            terminals = inventory_fn()
        else:
            from .prune import read_terminal_inventory
            terminals = read_terminal_inventory()
    except (OSError, ValueError, TypeError, RecursionError, json.JSONDecodeError):
        terminals = None
    if isinstance(terminals, dict):
        terminals = terminals.get("terminals")
    if isinstance(terminals, list):
        finished = [
            row for row in terminals
            if isinstance(row, dict) and str(row.get("state") or "").strip().lower() == "finished"
        ]
        counts.update(
            finished_hc=len(finished),
            finished_hf=sum(str(row.get("name") or "").strip().startswith("hf-") for row in finished),
        )

    orphan_live = 0
    orphan_runs: list[str] = []
    if isinstance(terminals, list):
        live_hf = [
            row for row in terminals
            if isinstance(row, dict)
            and str(row.get("state") or "").strip().lower() == "live"
            and str(row.get("name") or "").strip().startswith("hf-")
        ]
        if live_hf:
            orphan_live, orphan_runs = _orphan_live_hf(live_hf)
            if orphan_live:
                counts["orphan_live_hf"] = orphan_live

    warnings = [
        f"{label} ({counts[key]})"
        for key, label, threshold in (
            ("orphan_zsh", "orphaned zsh", SHELL_ORPHAN_ZSH_WARN_THRESHOLD),
            ("total_zsh", "total zsh", SHELL_TOTAL_ZSH_WARN_THRESHOLD),
            ("gitstatusd", "gitstatusd", SHELL_GITSTATUSD_WARN_THRESHOLD),
        )
        if counts.get(key, 0) >= threshold
    ]
    remedies = []
    if warnings:
        remedies.append(
            "In ~/.zshrc, skip heavy prompts such as Powerlevel10k (gitstatusd) when "
            "$HC_TERMINAL_ID is set and lazy-load shell managers."
        )
    if counts.get("finished_hc", 0) >= HC_FINISHED_TERMINALS_WARN_THRESHOLD:
        warnings.append(f"finished Herdr terminals ({counts['finished_hc']})")
        remedies.append(
            "Preview cleanup with `hflow prune`, then run `hflow prune --apply` for finished hf-* terminals. "
            "Use `hflow prune --all-finished-terminals --apply` to include other finished terminals."
        )
    if orphan_live:
        warnings.append(f"orphaned live hf-* terminals ({orphan_live})")
        named = ", ".join(orphan_runs) if orphan_runs else "<id>"
        remedies.append(
            "hflow prune --apply / hflow stop --run <id> --apply"
            f" ({orphan_live} orphaned live hf-* terminal(s): {named})"
        )

    if warnings:
        status, summary = "WARN", "High counts for " + ", ".join(warnings)
    elif counts:
        status, summary = "PASS", "Available counts below shell hygiene thresholds"
    else:
        status, summary = "SKIP", "Neither the process table nor the Herdr terminal list is available"
    return CheckResult(
        id="l2.core.shell_hygiene",
        tier="l2",
        status=status,
        duration_ms=int((time.monotonic() - started) * 1000),
        summary=summary,
        detail=" ".join(f"{key}={count}" for key, count in counts.items()),
        failure_domain="shell_hygiene" if warnings else "",
        remediation=" ".join(remedies),
    )


_HERDR_BUNDLED_MODS = ("hflow-graph", "hflow-workers")


def _probe_herdr_app(
    bin_path: str | None,
    *,
    required: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
) -> CheckResult:
    started = time.monotonic()
    if not bin_path:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id="l2.core.herdr_app",
            tier="l2",
            status="FAIL" if required else "SKIP",
            duration_ms=dur,
            summary="herdr-app not installed" if not required else "herdr-app required but not installed",
            failure_domain="missing_cli" if required else "",
        )
    try:
        ver_proc = run_cmd([bin_path, "--version"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5, check=False)
        help_proc = run_cmd([bin_path, "--help"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=5, check=False)
        help_text = _combined_text(help_proc)
        missing_subs = [
            sub for sub in _HERDR_APP_REQUIRED_SUBCOMMANDS
            if not re.search(rf"(?<![\w-]){re.escape(sub)}(?![\w-])", help_text)
        ]
        if help_proc.returncode != 0 or missing_subs:
            dur = int((time.monotonic() - started) * 1000)
            return CheckResult(
                id="l2.core.herdr_app",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"herdr-app subcommand drift: missing {', '.join(missing_subs) or 'non-zero --help'}",
                detail=f"herdr-app --help is missing subcommands: {', '.join(missing_subs)}",
                failure_domain="cli_compat",
            )
        ver = _extract_version_line(ver_proc)
        mod_note = ""
        # Optional herdr-app check on each bundled Mod (installed copy preferred, else repo copy)
        app_home = Path(os.environ.get("HERDR_APP_HOME") or "~/.config/herdr-app").expanduser()
        try:
            repo_mods = Path(__file__).resolve().parents[2] / "mods"
        except Exception:
            repo_mods = None
        checked_mods: list[str] = []
        for mod_name in _HERDR_BUNDLED_MODS:
            candidates = [app_home / "mods" / mod_name]
            if repo_mods is not None:
                candidates.append(repo_mods / mod_name)
            for mod_dir in candidates:
                if not (mod_dir.is_dir() and (mod_dir / "mod.json").is_file()):
                    continue
                chk_proc = run_cmd(
                    [bin_path, "check", str(mod_dir)],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    timeout=15,
                    check=False,
                )
                if chk_proc.returncode != 0:
                    dur = int((time.monotonic() - started) * 1000)
                    return CheckResult(
                        id="l2.core.herdr_app",
                        tier="l2",
                        status="WARN",
                        duration_ms=dur,
                        summary=f"herdr-app {ver} ok, but 'herdr-app check' failed on {mod_name} mod",
                        detail=_combined_text(chk_proc)[:300],
                    )
                checked_mods.append(mod_name)
                break
        if checked_mods:
            mod_note = f", {' & '.join(checked_mods)} mod check OK"
        dur = int((time.monotonic() - started) * 1000)
        ver_label = ver if ver.lower().startswith("herdr") else (f"herdr-app {ver}" if ver else "herdr-app")
        return CheckResult(
            id="l2.core.herdr_app",
            tier="l2",
            status="PASS",
            duration_ms=dur,
            summary=f"{ver_label}: subcommands verified{mod_note}",
        )
    except subprocess.TimeoutExpired as exc:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id="l2.core.herdr_app",
            tier="l2",
            status="FAIL",
            duration_ms=dur,
            summary="herdr-app probe timed out",
            detail=str(exc),
            failure_domain="probe_timeout",
        )
    except OSError as exc:
        dur = int((time.monotonic() - started) * 1000)
        return CheckResult(
            id="l2.core.herdr_app",
            tier="l2",
            status="FAIL",
            duration_ms=dur,
            summary=f"herdr-app execution failed: {exc}",
            failure_domain="cli_compat",
        )


def _fail_models_catalog_if_host_changed(
    before_host: dict[str, Any],
    after_host: dict[str, Any],
    started: float,
) -> list[CheckResult] | None:
    reason = _host_cli_home_change_reason(before_host, after_host)
    if not reason:
        return None
    label = "truncated" if reason == "host_cli_home_truncated" else "mutated"
    return [
        CheckResult(
            id="l2.models.catalog",
            tier="l2",
            status="FAIL",
            duration_ms=int((time.monotonic() - started) * 1000),
            summary=f"Host CLI home {label} during model discovery ({reason})",
            detail=reason,
            failure_domain=reason,
            remediation="Re-run model discovery in shadow mode and inspect host coding-CLI home directories.",
        )
    ]


def _probe_models_with_stack(
    cli_metas: dict[str, dict[str, Any]],
    *,
    ledger: Ledger | None,
    record_incidents_flag: bool,
    which_fn: Callable[[str], str | None],
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    sandbox_mode: str = "shadow",
    discovered_catalog_out: dict[str, Any] | None = None,
    bin_to_cli: Mapping[str, str] | None = None,
) -> list[CheckResult]:
    """Validate live model catalogs using model_stack when available."""
    results: list[CheckResult] = []
    started = time.monotonic()
    installed_clis = [b for b, m in cli_metas.items() if m.get("installed")]
    if not installed_clis:
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="SKIP",
                duration_ms=0,
                summary="No coding CLIs installed; skipping live model catalog sanity",
            )
        ]

    discover_fn = getattr(model_stack, "discover_all_clis", None)
    stack_cls = getattr(model_stack, "ModelStack", None)
    if not callable(discover_fn) or stack_cls is None:
        return _probe_models_fallback(
            cli_metas,
            ledger=ledger,
            record_incidents_flag=record_incidents_flag,
            run_cmd=run_cmd,
            sandbox_mode=sandbox_mode,
        )

    kernel_enforced = _l2_kernel_write_guard_active(run_cmd, sandbox_mode)
    guard_state: dict[str, str] = {}
    discovery_run = _wrap_shadow_discovery_run_cmd(
        run_cmd, sandbox_mode, kernel_enforced=kernel_enforced, bin_to_cli=bin_to_cli, guard_state=guard_state,
    )
    before_host = {} if kernel_enforced else _snapshot_all_host_cli_homes()
    catalog = None
    discover_error: Exception | None = None
    try:
        catalog = discover_fn(clis=installed_clis, which=which_fn, run_cmd=discovery_run)
        if catalog is not None and discovered_catalog_out is not None:
            discovered_catalog_out["catalog"] = catalog
    except TypeError:
        try:
            catalog = discover_fn(clis=installed_clis)
            if catalog is not None and discovered_catalog_out is not None:
                discovered_catalog_out["catalog"] = catalog
        except Exception as exc:
            discover_error = exc
    except Exception as exc:
        discover_error = exc
    finally:
        after_host = {} if kernel_enforced else _snapshot_all_host_cli_homes()
    if not kernel_enforced:
        host_fail = _fail_models_catalog_if_host_changed(before_host, after_host, started)
        if host_fail is not None:
            return host_fail
    elif guard_state.get("host_reason"):
        fb_reason = guard_state["host_reason"]
        label = "truncated" if fb_reason == "host_cli_home_truncated" else "mutated"
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="FAIL",
                duration_ms=int((time.monotonic() - started) * 1000),
                summary=f"host CLI home {label} during live model discovery ({fb_reason})",
                detail=fb_reason,
                failure_domain=fb_reason,
                remediation="Re-run L2 model discovery in shadow mode and verify host coding-CLI directories.",
            )
        ]
    if discover_error is not None:
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="WARN",
                duration_ms=int((time.monotonic() - started) * 1000),
                summary=f"model_stack live discovery failed: {discover_error}",
                detail=str(discover_error),
            )
        ]
    try:
        stack = stack_cls(catalog=catalog)
        resolved = stack.resolve_all()
    except TypeError:
        stack = stack_cls()
        resolved = stack.resolve_all()
    except Exception as exc:
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="WARN",
                duration_ms=int((time.monotonic() - started) * 1000),
                summary=f"model_stack resolution failed: {exc}",
                detail=str(exc),
            )
        ]

    catalog_clis = getattr(catalog, "clis", None) or {}
    contains_fn = getattr(model_stack, "_catalog_contains_model", None)

    def _entry_has_model(entry: Any, mid: str) -> bool:
        if entry is None:
            return True
        models_list = entry.get("models", []) if isinstance(entry, dict) else getattr(entry, "models", ())
        default_m = entry.get("default_model", "") if isinstance(entry, dict) else getattr(entry, "default_model", "")
        if not models_list and not default_m:
            return True
        if callable(contains_fn) and not isinstance(entry, dict):
            return bool(contains_fn(entry, mid))
        low = mid.strip().lower()
        if str(default_m).strip().lower() == low:
            return True
        for item in models_list:
            cand = str(item.get("model_id") or item.get("id") or "" if isinstance(item, dict) else getattr(item, "model_id", getattr(item, "id", ""))).strip().lower()
            if cand == low or (cand.endswith("/" + low)):
                return True
        return False

    missing_slots: list[str] = []
    banned_slots: list[str] = []
    pin_warnings: list[str] = []
    checked_count = 0

    for rs in resolved:
        slot = str(getattr(rs, "slot", ""))
        cli_name = str(getattr(rs, "cli", ""))
        mid = str(getattr(rs, "model_id", "") or "")
        warning = str(getattr(rs, "warning", "") or "")
        if cli_name not in cli_metas or not cli_metas[cli_name].get("installed"):
            continue
        checked_count += 1
        if warning:
            pin_warnings.append(f"{slot}: {warning}")
        if mid and _BANNED_MODELS_RE.match(mid):
            banned_slots.append(f"{slot}={mid}")
        entry = catalog_clis.get(cli_name) if isinstance(catalog_clis, dict) else None
        if mid and entry is not None and not _entry_has_model(entry, mid):
            missing_slots.append(f"{slot}->{mid}")
            if record_incidents_flag and ledger is not None:
                record_incident(
                    ledger,
                    text=f"{cli_name} --list-models does not contain {mid} (slot {slot})",
                    runner_id=slot,
                    binary=cli_name,
                    model_id=mid,
                    cli_version=cli_metas[cli_name].get("version", ""),
                    source="l2_probe",
                    failure_domain="model_not_found",
                )

    for cli_name in installed_clis:
        entry = catalog_clis.get(cli_name) if isinstance(catalog_clis, dict) else None
        if entry is None:
            continue
        entry_ok = entry.get("ok", True) if isinstance(entry, dict) else getattr(entry, "ok", True)
        entry_models = entry.get("models", ()) if isinstance(entry, dict) else getattr(entry, "models", ())
        entry_default = str(
            (entry.get("default_model", "") if isinstance(entry, dict) else getattr(entry, "default_model", "")) or ""
        ).strip()
        entry_err = str(
            (entry.get("error", "") if isinstance(entry, dict) else getattr(entry, "error", "")) or ""
        ).strip()
        if not entry_ok and not entry_models and entry_err:
            pin_warnings.append(f"{cli_name} discovery failed: {entry_err}")
        elif not entry_models and not entry_default:
            pin_warnings.append(f"{cli_name} discovery returned 0 models")

    dur = int((time.monotonic() - started) * 1000)
    if missing_slots or banned_slots:
        detail_parts = []
        if missing_slots:
            detail_parts.append("missing in live catalog: " + ", ".join(missing_slots))
        if banned_slots:
            detail_parts.append("banned model selected: " + ", ".join(banned_slots))
        results.append(
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"Model catalog drift ({'; '.join(detail_parts)})",
                detail="; ".join(detail_parts),
                failure_domain="model_not_found",
                remediation="Run 'hflow models refresh' or 'hflow evolve apply' to roll forward.",
            )
        )
    elif pin_warnings:
        results.append(
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="WARN",
                duration_ms=dur,
                summary=f"{checked_count} slots resolved with {len(pin_warnings)} pin warning(s)",
                detail="; ".join(pin_warnings),
                remediation="Update or unpin stale slots via 'hflow models unpin <slot>'.",
            )
        )
    else:
        if record_incidents_flag and ledger is not None and isinstance(catalog_clis, dict):
            for cli_name, entry in catalog_clis.items():
                models_list = entry.get("models", []) if isinstance(entry, dict) else getattr(entry, "models", ())
                if models_list:
                    ledger.resolve_incidents_for_binary(str(cli_name), ("model_not_found",))
        results.append(
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="PASS",
                duration_ms=dur,
                summary=f"Live model catalog OK ({checked_count} slots verified via model_stack)",
            )
        )
    return results


def _probe_models_fallback(
    cli_metas: dict[str, dict[str, Any]],
    *,
    ledger: Ledger | None,
    record_incidents_flag: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    sandbox_mode: str = "shadow",
) -> list[CheckResult]:
    """Fallback live model catalog probe when model_stack is not yet loaded."""
    cursor_meta = cli_metas.get("cursor-agent") or {}
    if not cursor_meta.get("installed"):
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="SKIP",
                duration_ms=0,
                summary="cursor-agent not installed; skipping fallback live model catalog check",
            )
        ]

    started = time.monotonic()
    bin_path = str(cursor_meta["path"])
    kernel_enforced = _l2_kernel_write_guard_active(run_cmd, sandbox_mode)
    guard_state: dict[str, str] = {}
    discovery_run = _wrap_shadow_discovery_run_cmd(
        run_cmd, sandbox_mode, kernel_enforced=kernel_enforced, guard_state=guard_state,
    )
    before_host = {} if kernel_enforced else _snapshot_all_host_cli_homes()
    proc: subprocess.CompletedProcess[Any] | None = None
    timeout_exc: subprocess.TimeoutExpired | None = None
    run_exc: Exception | None = None
    try:
        try:
            proc = discovery_run(
                [bin_path, "--list-models"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=15,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            timeout_exc = exc
        except Exception as exc:
            run_exc = exc
    finally:
        after_host = {} if kernel_enforced else _snapshot_all_host_cli_homes()
    if not kernel_enforced:
        host_fail = _fail_models_catalog_if_host_changed(before_host, after_host, started)
        if host_fail is not None:
            return host_fail
    elif guard_state.get("host_reason"):
        fb_reason = guard_state["host_reason"]
        label = "truncated" if fb_reason == "host_cli_home_truncated" else "mutated"
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="FAIL",
                duration_ms=int((time.monotonic() - started) * 1000),
                summary=f"host CLI home {label} during live model discovery ({fb_reason})",
                detail=fb_reason,
                failure_domain=fb_reason,
                remediation="Re-run L2 model discovery in shadow mode and verify host coding-CLI directories.",
            )
        ]
    if run_exc is not None:
        if isinstance(run_exc, (OSError, UnicodeError, ValueError)):
            return [
                CheckResult(
                    id="l2.models.catalog",
                    tier="l2",
                    status="FAIL",
                    duration_ms=int((time.monotonic() - started) * 1000),
                    summary=f"cursor-agent --list-models probe failed: {run_exc}",
                    detail=str(run_exc),
                    failure_domain="cli_compat",
                    remediation="Verify cursor-agent executable and output encoding.",
                )
            ]
        raise run_exc
    if timeout_exc is not None:
        dur = int((time.monotonic() - started) * 1000)
        if record_incidents_flag and ledger is not None:
            record_incident(
                ledger,
                text=f"cursor-agent --list-models probe timeout: {timeout_exc}",
                runner_id="cursor-mid",
                binary="cursor-agent",
                source="l2_probe",
                failure_domain="probe_timeout",
            )
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary="cursor-agent --list-models timed out",
                detail=str(timeout_exc),
                failure_domain="probe_timeout",
            )
        ]
    assert proc is not None

    if proc.returncode != 0:
        dur = int((time.monotonic() - started) * 1000)
        out = _combined_text(proc)
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"cursor-agent --list-models exited {proc.returncode}",
                detail=out[:400],
                failure_domain="cli_compat",
            )
        ]

    live_models = _parse_cursor_models_fallback(_combined_text(proc))
    unified = bool(cursor_meta.get("unified_cursor"))
    tier_map = v1_driver.effective_cursor_tier_models(unified=unified)
    missing: list[str] = []
    banned: list[str] = []

    for tier_name, mid in tier_map.items():
        if _BANNED_MODELS_RE.match(mid):
            banned.append(f"{tier_name}={mid}")
            continue
        if live_models and mid not in live_models:
            missing.append(f"{tier_name}->{mid}")
            if record_incidents_flag and ledger is not None:
                record_incident(
                    ledger,
                    text=f"cursor-agent --list-models does not contain {mid} (tier {tier_name})",
                    runner_id=tier_name,
                    binary="cursor-agent",
                    model_id=mid,
                    cli_version=str(cursor_meta.get("version", "")),
                    source="l2_probe",
                    failure_domain="model_not_found",
                )

    # Check optional user pins in config.json
    pin_warnings: list[str] = []
    cfg = load_user_config()
    ms_cfg = cfg.get("model_stack") if isinstance(cfg.get("model_stack"), dict) else {}
    pins = ms_cfg.get("pins") if isinstance(ms_cfg.get("pins"), dict) else {}
    for slot, pinned_mid in pins.items():
        if str(slot).startswith("cursor-") and live_models and str(pinned_mid) not in live_models:
            pin_warnings.append(f"{slot}={pinned_mid} not in live cursor catalog")

    dur = int((time.monotonic() - started) * 1000)
    if missing or banned:
        parts = []
        if missing:
            parts.append("missing: " + ", ".join(missing))
        if banned:
            parts.append("banned: " + ", ".join(banned))
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"Cursor model catalog drift ({'; '.join(parts)})",
                detail="; ".join(parts),
                failure_domain="model_not_found",
                remediation="Run 'hflow models refresh' or update cursor_models in $HFLOW_HOME/config.json.",
            )
        ]

    if record_incidents_flag and ledger is not None and live_models:
        ledger.resolve_incidents_for_binary("cursor-agent", ("model_not_found",))

    if pin_warnings:
        return [
            CheckResult(
                id="l2.models.catalog",
                tier="l2",
                status="WARN",
                duration_ms=dur,
                summary=f"Cursor catalog OK ({len(live_models)} models), but {len(pin_warnings)} stale pin(s)",
                detail="; ".join(pin_warnings),
            )
        ]
    return [
        CheckResult(
            id="l2.models.catalog",
            tier="l2",
            status="PASS",
            duration_ms=dur,
            summary=f"Cursor live model catalog OK ({len(tier_map)} tiers verified against {len(live_models)} models)",
        )
    ]


def _proc_stream_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value or "")


def _normalize_smoke_text(text: str) -> str:
    cleaned = v1_driver.strip_ansi(text or "")
    return re.sub(r"\s+", " ", cleaned).strip()


def _looks_like_json_payload(text: str) -> bool:
    stripped = (text or "").strip()
    if not stripped:
        return False
    if stripped[0] in "{[":
        return True
    for line in stripped.splitlines():
        item = line.strip()
        if item[:1] in "{[":
            return True
    return False


def _smoke_content_to_text(content: Any) -> str:
    parts: list[str] = []
    stack: list[Any] = [content]
    while stack:
        current = stack.pop()
        if isinstance(current, str):
            if current:
                parts.append(current)
        elif isinstance(current, list):
            for item in reversed(current):
                if isinstance(item, str):
                    stack.append(item)
                elif isinstance(item, dict):
                    if isinstance(item.get("text"), str):
                        stack.append(item["text"])
                    elif "content" in item:
                        stack.append(item.get("content"))
        elif isinstance(current, dict):
            if isinstance(current.get("text"), str):
                parts.append(current["text"])
            elif "content" in current:
                stack.append(current.get("content"))
            elif "message" in current:
                stack.append(current.get("message"))
    return "\n".join(parts)


def _iter_json_values(text: str) -> list[Any]:
    values: list[Any] = []
    seen: set[str] = set()
    candidates = [(text or "").strip()]
    candidates.extend(line.strip() for line in (text or "").splitlines() if line.strip())
    for raw in candidates:
        if not raw or raw in seen or raw[0] not in "{[":
            continue
        seen.add(raw)
        try:
            parsed = json.loads(raw)
        except (ValueError, RecursionError):
            continue
        if isinstance(parsed, (dict, list)):
            values.append(parsed)
    return values


def _flatten_json_dicts(value: Any, out: list[dict[str, Any]]) -> None:
    stack: list[Any] = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            out.append(current)
        elif isinstance(current, list):
            for item in reversed(current):
                if isinstance(item, (dict, list)):
                    stack.append(item)


def _iter_json_objects(text: str) -> list[dict[str, Any]]:
    objects: list[dict[str, Any]] = []
    for parsed in _iter_json_values(text):
        _flatten_json_dicts(parsed, objects)
    return objects


def _json_error_value_nonempty(value: Any) -> bool:
    if value is None or value is False:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict, set)):
        return bool(value)
    return True


def _json_value_is_error(value: Any) -> bool:
    stack: list[Any] = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            if current.get("is_error") is True:
                return True
            if str(current.get("type") or "").strip().lower() == "error":
                return True
            if _json_error_value_nonempty(current.get("error")):
                return True
            for nested in current.values():
                if isinstance(nested, (dict, list, tuple)):
                    stack.append(nested)
        elif isinstance(current, (list, tuple)):
            for item in current:
                if isinstance(item, (dict, list, tuple)):
                    stack.append(item)
    return False


def _json_object_is_error(event: dict[str, Any]) -> bool:
    return _json_value_is_error(event)


def _json_stream_has_error(text: str) -> bool:
    return any(_json_value_is_error(value) for value in _iter_json_values(text))


def _extract_codex_jsonl_assistant(stdout: str) -> tuple[str, bool]:
    if _json_stream_has_error(stdout):
        return "", False
    messages: list[str] = []
    saw_json = False
    for event in _iter_json_objects(stdout):
        saw_json = True
        if event.get("type") != "item.completed":
            continue
        item = event.get("item")
        if isinstance(item, dict) and item.get("type") == "agent_message" and isinstance(item.get("text"), str):
            messages.append(item["text"])
    if messages:
        return messages[-1], True
    return "", False if saw_json or _looks_like_json_payload(stdout) else False


def _collapse_assistant_and_result_texts(
    assistant_texts: list[str],
    result_texts: list[str],
    other_texts: list[str] = (),
) -> str:
    asst = [part for part in assistant_texts if part]
    res = [part for part in result_texts if part]
    other = [part for part in other_texts if part]
    if asst and res:
        asst_join = "\n".join(asst).strip()
        asst_concat = "".join(asst).strip()
        res_last = res[-1].strip()
        if res_last and all(r.strip() in (asst_join, asst_concat) for r in res):
            combined = [res_last]
        else:
            combined = [*asst, *res]
    else:
        combined = [*asst, *res]
    if other:
        base_set = {part.strip() for part in combined if part.strip()}
        for part in other:
            if part.strip() not in base_set:
                combined.append(part)
    return "\n".join(part for part in combined if part)


def _extract_json_assistant_channels(stdout: str) -> tuple[str, bool]:
    if _json_stream_has_error(stdout):
        return "", False
    assistant_texts: list[str] = []
    result_texts: list[str] = []
    other_texts: list[str] = []
    saw_channel = False
    for event in _iter_json_objects(stdout):
        ev_type = str(event.get("type") or "")
        if ev_type == "assistant":
            saw_channel = True
            message = event.get("message")
            txt = _smoke_content_to_text(message) or _smoke_content_to_text(event.get("content"))
            if txt:
                assistant_texts.append(txt)
        if ev_type == "result":
            saw_channel = True
            txt = _smoke_content_to_text(event.get("result"))
            if txt:
                result_texts.append(txt)
        if "structured_output" in event:
            saw_channel = True
            structured = event.get("structured_output")
            if isinstance(structured, str) and structured:
                other_texts.append(structured)
            elif structured is not None:
                other_texts.append(json.dumps(structured, ensure_ascii=False))
        assistant = event.get("assistant")
        if isinstance(assistant, dict):
            saw_channel = True
            txt = _smoke_content_to_text(assistant.get("message") or assistant.get("content") or assistant)
            if txt:
                assistant_texts.append(txt)
    joined = _collapse_assistant_and_result_texts(assistant_texts, result_texts, other_texts)
    if saw_channel:
        return joined, True
    return "", False


def _extract_omp_jsonl_assistant(stdout: str) -> tuple[str, bool]:
    if _json_stream_has_error(stdout):
        return "", False
    assistant_texts: list[str] = []
    result_texts: list[str] = []
    other_texts: list[str] = []
    saw_channel = False
    for event in _iter_json_objects(stdout):
        ev_type = str(event.get("type") or "")
        message = event.get("message")
        has_assistant_msg = isinstance(message, dict) and str(message.get("role") or "") == "assistant"
        if ev_type == "result":
            saw_channel = True
            res_txt = _smoke_content_to_text(event.get("result"))
            msg_txt = _smoke_content_to_text(message.get("content")) if has_assistant_msg else ""
            if res_txt:
                result_texts.append(res_txt)
            if msg_txt and msg_txt.strip() != res_txt.strip():
                result_texts.append(msg_txt)
        elif has_assistant_msg:
            saw_channel = True
            txt = _smoke_content_to_text(message.get("content"))
            if txt:
                assistant_texts.append(txt)
        elif ev_type == "assistant":
            saw_channel = True
            txt = _smoke_content_to_text(message) or _smoke_content_to_text(event.get("content"))
            if txt:
                assistant_texts.append(txt)
        if "structured_output" in event:
            saw_channel = True
            structured = event.get("structured_output")
            if isinstance(structured, str) and structured:
                other_texts.append(structured)
            elif structured is not None:
                other_texts.append(json.dumps(structured, ensure_ascii=False))
    joined = _collapse_assistant_and_result_texts(assistant_texts, result_texts, other_texts)
    if saw_channel:
        return joined, True
    return "", False


_PROMPT_ECHO_RE = re.compile(
    r"Reply with exactly the token:\s*HFLOW_SMOKE_[0-9a-fA-F]{8}",
    re.IGNORECASE,
)
_ARGV_DUMP_RE = re.compile(
    r"^(?:Usage:|argv\b|sys\.argv\b|command(?:\s+line)?:)|(?:--single=|--print=).+HFLOW_SMOKE_",
    re.IGNORECASE,
)


_SMOKE_QUOTE_PAIRS: tuple[tuple[str, str], ...] = (
    ('"', '"'),
    ("'", "'"),
    ("`", "`"),
    ("“", "”"),
    ("‘", "’"),
)
_PROMPT_PREFIX_RE = re.compile(r"^reply with exactly the token:?\s*", re.IGNORECASE)


def _strip_wrapping_quotes(text: str) -> str:
    cleaned = (text or "").strip()
    changed = True
    while cleaned and changed:
        changed = False
        for left, right in _SMOKE_QUOTE_PAIRS:
            if len(cleaned) >= len(left) + len(right) and cleaned.startswith(left) and cleaned.endswith(right):
                cleaned = cleaned[len(left) : len(cleaned) - len(right)].strip()
                changed = True
                break
    return cleaned


def _normalize_smoke_echo_text(text: str) -> str:
    return _strip_wrapping_quotes(_normalize_smoke_text(text))


def _prompt_echo_candidates(prompt: str) -> list[str]:
    raw = (prompt or "").strip()
    if not raw:
        return []
    lines = [raw]
    lines.extend(line.strip() for line in raw.splitlines() if line.strip())
    seen: set[str] = set()
    out: list[str] = []
    for item in lines:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
        quoted = _strip_wrapping_quotes(item)
        if quoted and quoted not in seen:
            seen.add(quoted)
            out.append(quoted)
    return out


def _is_prompt_echo_line(stripped: str, prompt: str) -> bool:
    candidate = _strip_wrapping_quotes(stripped)
    if _PROMPT_ECHO_RE.search(stripped) or _PROMPT_ECHO_RE.search(candidate):
        return True
    if _PROMPT_PREFIX_RE.match(candidate):
        return True
    norm = _normalize_smoke_echo_text(stripped)
    for echo in _prompt_echo_candidates(prompt):
        echo_norm = _normalize_smoke_echo_text(echo)
        if stripped == echo or candidate == echo or norm == echo_norm:
            return True
        if stripped.startswith(echo) or candidate.startswith(echo) or echo.startswith(stripped) or echo_norm.startswith(norm):
            return True
    return False


def _plain_stdout_is_prompt_echo(stdout: str, prompt: str) -> bool:
    norm_out = _normalize_smoke_echo_text(stdout)
    if not norm_out:
        return False
    if _PROMPT_ECHO_RE.fullmatch(norm_out):
        return True
    if _PROMPT_PREFIX_RE.match(norm_out):
        return True
    prompt_norm = _normalize_smoke_echo_text(prompt) if prompt else ""
    if prompt_norm and (norm_out == prompt_norm or prompt_norm in norm_out):
        return True
    for echo in _prompt_echo_candidates(prompt):
        echo_norm = _normalize_smoke_echo_text(echo)
        if echo_norm and (norm_out == echo_norm or echo_norm in norm_out):
            return True
    return False


def _extract_plain_smoke_text(stdout: str, stderr: str = "", *, prompt: str = "") -> tuple[str, bool]:
    del stderr  # plaintext fallback must never treat stderr as assistant text
    if not (stdout or "").strip():
        return "", False
    if _plain_stdout_is_prompt_echo(stdout, prompt):
        return "", False
    kept: list[str] = []
    for line in (stdout or "").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if _is_prompt_echo_line(stripped, prompt):
            continue
        if _ARGV_DUMP_RE.search(stripped):
            continue
        if stripped.startswith("[") and "HFLOW_SMOKE_" in stripped and "--" in stripped:
            continue
        kept.append(stripped)
    leftover = "\n".join(kept)
    if not leftover.strip():
        return "", False
    if _plain_stdout_is_prompt_echo(leftover, prompt):
        return "", False
    leftover_norm = _normalize_smoke_echo_text(leftover)
    prompt_norm = _normalize_smoke_echo_text(prompt) if prompt else ""
    if prompt_norm and leftover_norm and leftover_norm in prompt_norm and _normalize_smoke_echo_text(stdout) != leftover_norm:
        # leftover is only a fragment of the original prompt (e.g. colon-wrapped nonce)
        return "", False
    return leftover, True


def _resolve_smoke_envelope(cli: str, envelope: str) -> str:
    if envelope:
        return envelope.strip()
    manifest = _load_cli_manifest(cli) if cli else None
    if manifest is not None:
        return str(manifest.output.json_envelope or "text")
    return "text"


def extract_assistant_smoke_text(
    stdout: str,
    stderr: str,
    *,
    cli: str = "",
    envelope: str = "",
    prompt: str = "",
) -> tuple[str, bool]:
    """Extract the final assistant smoke reply using the executor_manifest output envelope."""
    env = _resolve_smoke_envelope(cli, envelope).lower()
    out = stdout or ""
    err = stderr or ""
    if env == "codex-jsonl":
        if _json_stream_has_error(out) or _json_stream_has_error(err):
            return "", False
        text, ok = _extract_codex_jsonl_assistant(out)
        return (text, True) if ok else ("", False)
    if env in {"claude-json", "stream-json", "json", "jsonl"}:
        if _json_stream_has_error(out) or _json_stream_has_error(err):
            return "", False
        text, ok = _extract_json_assistant_channels(out)
        if ok:
            return text, True
        if not _looks_like_json_payload(out):
            return _extract_plain_smoke_text(out, err, prompt=prompt)
        return "", False
    if env == "omp-jsonl":
        if _json_stream_has_error(out) or _json_stream_has_error(err):
            return "", False
        text, ok = _extract_omp_jsonl_assistant(out)
        if ok:
            return text, True
        if not _looks_like_json_payload(out):
            return _extract_plain_smoke_text(out, err, prompt=prompt)
        return "", False
    return _extract_plain_smoke_text(out, err, prompt=prompt)


def _resolve_shadow_claude_alias(slug: str) -> str:
    raw = str(slug or "").strip()
    if not raw or model_stack is None:
        return raw
    try:
        alias = model_stack._claude_rolling_alias(raw)
        if not alias:
            return raw
        bound = str(model_stack.claude_alias_targets().get(alias) or "").strip()
        if not bound:
            return raw
        suffix_match = re.search(r"(\[\d+[km]\])$", raw, flags=re.IGNORECASE)
        if suffix_match:
            base_bound = re.sub(r"\[\d+[km]\]$", "", bound, flags=re.IGNORECASE).strip() or bound
            return f"{base_bound}{suffix_match.group(1)}"
        return bound
    except Exception:
        return raw


def _smoke_model_slug(smoke_model: str | None, *, cli: str = "") -> str:
    raw = str(smoke_model or "").strip()
    if not raw:
        return ""
    if ":" in raw:
        prefix, slug = raw.split(":", 1)
        pref_low = prefix.strip().lower()
        if pref_low and "/" not in pref_low:
            known_prefixes = {
                "codex", "claude", "cursor", "cursor-agent", "grok", "omp", "agy", "mock",
                *(k.lower() for k in v1_driver.RUNNERS),
            }
            if cli:
                known_prefixes.add(cli.strip().lower())
                known_prefixes.add(executor_manifest.canonical_cli_name(cli).lower())
            recognized = pref_low in known_prefixes or (
                executor_manifest.canonical_cli_name(pref_low) != pref_low
            )
            if not recognized and model_stack is not None:
                try:
                    slot_aliases = getattr(model_stack, "SLOT_ALIASES", {}) or {}
                    if pref_low in {k.lower() for k in slot_aliases}:
                        recognized = True
                    elif pref_low in {k.lower() for k in model_stack.DEFAULT_SLOT_RULES}:
                        recognized = True
                    else:
                        st = model_stack.ModelStack()
                        if (
                            pref_low in {k.lower() for k in st.executors()}
                            or pref_low in {k.lower() for k in st.rules()}
                            or st.runner_executor(raw) is not None
                        ):
                            recognized = True
                except Exception:
                    pass
            if recognized:
                return slug.strip() or raw
    return raw


def _override_cmd_model(cmd: Sequence[str], slug: str, model_flag: str = "--model") -> list[str]:
    out = [str(part) for part in cmd]
    flag = str(model_flag or "").strip()
    if not slug or not flag:
        return out
    sep = out.index("--") if "--" in out else None
    scan_end = sep if sep is not None else len(out)
    for idx in range(scan_end):
        token = out[idx]
        if token == flag and idx + 1 < scan_end and not out[idx + 1].startswith("-"):
            out[idx + 1] = slug
            return out
        if token.startswith(flag + "="):
            out[idx] = f"{flag}={slug}"
            return out
    if sep is not None:
        return [*out[:sep], flag, slug, *out[sep:]]
    if out:
        last = out[-1]
        return [*out[:-1], flag, slug, last]
    return [flag, slug]


def _normalize_sandbox_mode(sandbox_mode: str | None) -> str:
    mode = str(sandbox_mode or "shadow").strip().lower()
    return mode if mode in {"shadow", "host"} else "shadow"


def _smoke_model_policy_reason(
    cli: str,
    model_id: str,
    *,
    catalog: Any = None,
) -> tuple[str, str]:
    """Return (reason, failure_domain) when smoke_model is blocked by policy."""
    target = str(model_id or "").strip()
    if not target or model_stack is None:
        return "", ""
    canon = executor_manifest.canonical_cli_name(cli)
    if catalog is not None and canon not in CODING_CLI_BINARIES:
        cat_clis = getattr(catalog, "clis", None)
        if isinstance(cat_clis, dict):
            for cli_key, entry in cat_clis.items():
                entry_bin = str(getattr(entry, "binary", "") or "").strip()
                if entry_bin and (entry_bin == str(cli).strip() or Path(entry_bin).name == Path(str(cli).strip()).name):
                    canon = executor_manifest.canonical_cli_name(cli_key)
                    break
    stack_cls = getattr(model_stack, "ModelStack", None)
    reason = ""
    stack_policy_ready = False
    if callable(stack_cls):
        try:
            stack = stack_cls(catalog=catalog) if catalog is not None else stack_cls()
        except TypeError:
            try:
                stack = stack_cls()
            except Exception:
                stack = None
        except Exception:
            stack = None
        if stack is not None:
            if canon not in CODING_CLI_BINARIES:
                execs_fn = getattr(stack, "executors", None)
                if callable(execs_fn):
                    try:
                        for cli_key, meta in (execs_fn() or {}).items():
                            cfg_bin = str((meta or {}).get("bin") or "").strip()
                            if cfg_bin and (cfg_bin == str(cli).strip() or Path(cfg_bin).name == Path(str(cli).strip()).name):
                                canon = executor_manifest.canonical_cli_name(cli_key)
                                break
                    except Exception:
                        pass
            try:
                disabled_fn = getattr(stack, "disabled_model_reason", None)
                if callable(disabled_fn):
                    reason = str(disabled_fn(canon or cli, target) or "")
                    stack_policy_ready = True
            except Exception:
                reason = ""
                stack_policy_ready = False
    cursor_banned = False
    banned_fn = getattr(model_stack, "is_banned_cursor_model", None)
    if canon == "cursor-agent" and callable(banned_fn):
        try:
            cursor_banned = bool(banned_fn(target))
        except Exception:
            cursor_banned = False
    grok_blocked = False
    if stack_policy_ready and canon == "grok" and not reason:
        # Catalog-backed ModelStack is authoritative for grok smoke models.
        if not cursor_banned:
            return "", ""
    elif not stack_policy_ready:
        grok_fn = getattr(model_stack, "is_disallowed_grok_model", None)
        if canon == "grok" and callable(grok_fn):
            try:
                grok_blocked = bool(grok_fn(target))
            except Exception:
                grok_blocked = False
    if not reason and cursor_banned:
        reason = f"Cursor model '{target}' is blocked by policy (auto/composer)"
    if not reason and grok_blocked:
        reason = (
            "Grok CLI requires a non-fast Grok model with at least 500k context; "
            f"model '{target}' is not allowed"
        )
    if not reason:
        return "", ""
    domain = "model_not_found" if "not found" in reason.lower() else "policy_blocked"
    return reason, domain


def _assistant_matches_nonce(assistant_text: str, nonce: str) -> bool:
    stripped = (assistant_text or "").strip()
    if stripped == nonce:
        return True
    if _normalize_smoke_text(assistant_text) == nonce:
        return True
    lines = [line.strip() for line in (assistant_text or "").splitlines() if line.strip()]
    return len(lines) == 1 and (lines[0] == nonce or _normalize_smoke_text(lines[0]) == nonce)


def _sandbox_meta_text(
    sandbox_mode: str,
    host_untouched: bool,
    sandbox_exec_used: bool | None = None,
) -> str:
    text = f"sandbox_mode={sandbox_mode}; host_untouched={str(bool(host_untouched)).lower()}"
    if sandbox_exec_used is not None:
        text += f"; sandbox_exec_used={str(bool(sandbox_exec_used)).lower()}"
    return text


def _annotate_live_smoke_result(
    result: CheckResult,
    *,
    sandbox_mode: str,
    host_untouched: bool,
    sandbox_exec_used: bool | None = None,
) -> CheckResult:
    meta = _sandbox_meta_text(sandbox_mode, host_untouched, sandbox_exec_used)
    summary = result.summary if meta in result.summary else f"{result.summary}; {meta}"
    detail = result.detail if meta in (result.detail or "") else (f"{result.detail}; {meta}" if result.detail else meta)
    return CheckResult(
        id=result.id,
        tier=result.tier,
        status=result.status,
        duration_ms=result.duration_ms,
        summary=summary,
        detail=detail,
        failure_domain=result.failure_domain,
        remediation=result.remediation,
    )


def _open_readonly_ledger() -> Ledger | None:
    """Open the persistent ledger in strict read-only mode if it already exists on disk."""
    from .contracts import default_ledger_path

    db_path = default_ledger_path()
    if not db_path.is_file():
        return None
    try:
        return Ledger(db_path=db_path, read_only=True)
    except Exception:
        return None


def _run_live_smoke(
    cli_metas: dict[str, dict[str, Any]],
    *,
    smoke_runner: str,
    ledger: Ledger | None,
    record_incidents_flag: bool,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]],
    smoke_model: str | None = None,
    sandbox_mode: str = "shadow",
    custom_run_cmd: bool = False,
    catalog: Any = None,
) -> CheckResult:
    started = time.monotonic()
    selected = smoke_runner.strip()
    if not selected:
        for cand in _SMOKE_PRIORITY:
            binary = v1_driver.RUNNERS.get(cand, {}).get("bin", cand)
            if cli_metas.get(binary, {}).get("healthy"):
                selected = cand
                break
    mode = _normalize_sandbox_mode(sandbox_mode)
    host_untouched = True
    if not selected:
        return _annotate_live_smoke_result(
            CheckResult(
                id="l2.live_smoke",
                tier="l2",
                status="SKIP",
                duration_ms=int((time.monotonic() - started) * 1000),
                summary="No healthy coding CLI installed for live smoke test",
            ),
            sandbox_mode=mode,
            host_untouched=host_untouched,
        )

    runner_id = resources._runner_id(selected)
    base_slot = runner_id.split(":", 1)[0]
    base_bin = v1_driver.RUNNERS.get(base_slot, {}).get("bin", base_slot)
    if model_stack is not None:
        stack_cls_probe = getattr(model_stack, "ModelStack", None)
        if callable(stack_cls_probe):
            try:
                ex = stack_cls_probe().runner_executor(runner_id)
                if ex is not None and ex[0] in cli_metas:
                    base_bin = ex[0]
            except Exception:
                pass
    if not cli_metas.get(base_bin, {}).get("installed"):
        return _annotate_live_smoke_result(
            CheckResult(
                id="l2.live_smoke",
                tier="l2",
                status="FAIL",
                duration_ms=int((time.monotonic() - started) * 1000),
                summary=f"Requested smoke runner '{selected}' ({base_bin}) is not installed",
                failure_domain="missing_cli",
            ),
            sandbox_mode=mode,
            host_untouched=host_untouched,
        )

    with tempfile.TemporaryDirectory(prefix="hflow-smoke-") as tmp_dir:
        read_ledger: Ledger | None = ledger if ledger is not None else _open_readonly_ledger()
        tmp_ledger = read_ledger or Ledger(db_path=Path(tmp_dir) / "smoke.db")
        write_ledger = ledger if (ledger is not None and record_incidents_flag) else None
        discovered_catalog = catalog
        stack_inst = None
        if discovered_catalog is not None and model_stack is not None:
            stack_cls = getattr(model_stack, "ModelStack", None)
            if callable(stack_cls):
                try:
                    stack_inst = stack_cls(catalog=discovered_catalog)
                except Exception:
                    stack_inst = None
        cursor_meta = cli_metas.get("cursor-agent") if isinstance(cli_metas.get("cursor-agent"), dict) else None
        unified_override = (
            bool(cursor_meta.get("unified_cursor"))
            if cursor_meta is not None and "unified_cursor" in cursor_meta
            else None
        )
        effort_override = (
            bool(cursor_meta.get("supports_reasoning_effort"))
            if cursor_meta is not None and "supports_reasoning_effort" in cursor_meta
            else None
        )
        rm = ResourceManager(
            tmp_ledger,
            model_stack_instance=stack_inst,
            unified_cursor_override=unified_override,
            cursor_supports_effort_override=effort_override,
        )
        canonical_cli = ""
        executor = None
        try:
            executor = rm._stack().runner_executor(runner_id)
            if executor is not None:
                canonical_cli = str(executor[0] or "").strip()
        except Exception:
            canonical_cli = ""
        profile = rm._profile(runner_id)
        if not canonical_cli and profile is not None:
            canonical_cli = executor_manifest.canonical_cli_name(profile.binary)
        probe_cli = canonical_cli or (profile.binary if profile is not None else "")
        raw_model_slug = _smoke_model_slug(smoke_model, cli=probe_cli)
        model_slug = raw_model_slug
        if mode == "shadow" and probe_cli == "claude" and model_slug:
            model_slug = _resolve_shadow_claude_alias(model_slug)
        if probe_cli:
            for policy_target in dict.fromkeys(x for x in (raw_model_slug, model_slug) if x):
                policy_reason, policy_domain = _smoke_model_policy_reason(
                    probe_cli,
                    policy_target,
                    catalog=discovered_catalog,
                )
                if policy_reason:
                    return _annotate_live_smoke_result(
                        CheckResult(
                            id="l2.live_smoke",
                            tier="l2",
                            status="FAIL",
                            duration_ms=int((time.monotonic() - started) * 1000),
                            summary=f"Live smoke blocked for {runner_id}: {policy_reason}",
                            detail=policy_reason,
                            failure_domain=policy_domain or "policy_blocked",
                        ),
                        sandbox_mode=mode,
                        host_untouched=host_untouched,
                    )
        effective_runner_id = (
            f"{probe_cli}:{model_slug}"
            if (model_slug and probe_cli and runner_id != "mock")
            else runner_id
        )
        if profile is None and effective_runner_id != runner_id:
            profile = rm._profile(effective_runner_id)
        if profile is None:
            dom_missing = "policy_blocked" if executor is not None else ""
            msg_missing = (
                f"Live smoke blocked for {selected}: no eligible model meets slot/executor policy"
                if executor is not None
                else f"Unknown smoke runner: {selected}"
            )
            return _annotate_live_smoke_result(
                CheckResult(
                    id="l2.live_smoke",
                    tier="l2",
                    status="FAIL",
                    duration_ms=int((time.monotonic() - started) * 1000),
                    summary=msg_missing,
                    failure_domain=dom_missing,
                ),
                sandbox_mode=mode,
                host_untouched=host_untouched,
            )
        nonce = f"HFLOW_SMOKE_{secrets.token_hex(4)}"
        prompt = f"Reply with exactly the token: {nonce}"
        effective_profile = (
            rm._profile(effective_runner_id)
            if effective_runner_id != runner_id
            else profile
        ) or profile
        if model_slug and runner_id != "mock":
            chk_cli = canonical_cli or profile.binary
            for mkey in v1_driver.model_backoff_keys(rm._stack(), chk_cli, model_slug):
                try:
                    mhealth = tmp_ledger.get_runner_health(mkey, host_id="local")
                except Exception:
                    mhealth = None
                if v1_driver.is_health_in_active_backoff(mhealth):
                    msg = f"Model '{mkey}' is currently in backoff"
                    return _annotate_live_smoke_result(
                        CheckResult(
                            id="l2.live_smoke",
                            tier="l2",
                            status="FAIL",
                            duration_ms=int((time.monotonic() - started) * 1000),
                            summary=f"Live smoke blocked for {effective_runner_id}: {msg}",
                            detail=msg,
                            failure_domain="quota_exhausted",
                        ),
                        sandbox_mode=mode,
                        host_untouched=host_untouched,
                    )
        smoke_meta: dict[str, Any] = {}
        try:
            cmd = rm.build_headless_cmd(
                effective_runner_id,
                prompt,
                readonly=effective_profile.supports_readonly,
                telemetry_out=smoke_meta,
            )
        except ValueError as exc:
            msg = str(exc)
            if "backoff" in msg.lower() or not model_slug or effective_runner_id == runner_id:
                dom = "quota_exhausted" if "backoff" in msg.lower() else "policy_blocked"
                return _annotate_live_smoke_result(
                    CheckResult(
                        id="l2.live_smoke",
                        tier="l2",
                        status="FAIL",
                        duration_ms=int((time.monotonic() - started) * 1000),
                        summary=f"Live smoke blocked for {effective_runner_id}: {msg}",
                        detail=msg,
                        failure_domain=dom,
                    ),
                    sandbox_mode=mode,
                    host_untouched=host_untouched,
                )
            # `_smoke_model_policy_reason` already validated `model_slug`; allow caller-approved
            # `--model` override to build base CLI flags when static slot rules reject the slug.
            try:
                cmd = rm.build_headless_cmd(
                    runner_id,
                    prompt,
                    readonly=profile.supports_readonly,
                    telemetry_out=smoke_meta,
                )
            except ValueError as exc2:
                msg2 = str(exc2)
                dom2 = "quota_exhausted" if "backoff" in msg2.lower() else "policy_blocked"
                return _annotate_live_smoke_result(
                    CheckResult(
                        id="l2.live_smoke",
                        tier="l2",
                        status="FAIL",
                        duration_ms=int((time.monotonic() - started) * 1000),
                        summary=f"Live smoke blocked for {effective_runner_id}: {msg2}",
                        detail=msg2,
                        failure_domain=dom2,
                    ),
                    sandbox_mode=mode,
                    host_untouched=host_untouched,
                )
        smoke_binary = str(smoke_meta.get("binary") or effective_profile.binary or "")
        incident_binary = str(canonical_cli or smoke_binary or "")
        smoke_model = str(model_slug or smoke_meta.get("model_id") or effective_profile.model_id or "")
        smoke_policy = "explicit" if model_slug else str(smoke_meta.get("policy") or "")
        target_cmd_model = model_slug or (smoke_model if (mode == "shadow" and runner_id != "mock") else "")
        if mode == "shadow" and (canonical_cli or profile.binary) == "claude" and target_cmd_model and not model_slug:
            resolved_shadow_model = _resolve_shadow_claude_alias(target_cmd_model)
            if resolved_shadow_model != target_cmd_model:
                policy_reason, policy_domain = _smoke_model_policy_reason(
                    canonical_cli or profile.binary,
                    resolved_shadow_model,
                    catalog=discovered_catalog,
                )
                if policy_reason:
                    return _annotate_live_smoke_result(
                        CheckResult(
                            id="l2.live_smoke",
                            tier="l2",
                            status="FAIL",
                            duration_ms=int((time.monotonic() - started) * 1000),
                            summary=f"Live smoke blocked for {runner_id}: {policy_reason}",
                            detail=policy_reason,
                            failure_domain=policy_domain or "policy_blocked",
                        ),
                        sandbox_mode=mode,
                        host_untouched=host_untouched,
                    )
                for mkey in v1_driver.model_backoff_keys(rm._stack(), canonical_cli or profile.binary, resolved_shadow_model):
                    try:
                        mhealth = tmp_ledger.get_runner_health(mkey, host_id="local")
                    except Exception:
                        mhealth = None
                    if v1_driver.is_health_in_active_backoff(mhealth):
                        msg = f"Model '{mkey}' is currently in backoff"
                        return _annotate_live_smoke_result(
                            CheckResult(
                                id="l2.live_smoke",
                                tier="l2",
                                status="FAIL",
                                duration_ms=int((time.monotonic() - started) * 1000),
                                summary=f"Live smoke blocked for {effective_runner_id}: {msg}",
                                detail=msg,
                                failure_domain="quota_exhausted",
                            ),
                            sandbox_mode=mode,
                            host_untouched=host_untouched,
                        )
                target_cmd_model = resolved_shadow_model
                smoke_model = resolved_shadow_model
        exec_info = rm._stack().runner_executor(effective_runner_id)
        if exec_info is not None:
            effective_model_flag = str(exec_info[1].get("model_flag") or "").strip()
        else:
            manifest = _load_cli_manifest(canonical_cli or effective_profile.binary)
            effective_model_flag = str(manifest.argv.model_flag or "").strip() if manifest is not None else "--model"
        if runner_id != "mock" and not effective_model_flag:
            if model_slug or ":" in runner_id:
                req_target = model_slug or runner_id.partition(":")[2]
                msg = (
                    f"Cannot target requested smoke model '{req_target}' for '{runner_id}' "
                    "because executor model_flag is empty"
                )
                return _annotate_live_smoke_result(
                    CheckResult(
                        id="l2.live_smoke",
                        tier="l2",
                        status="FAIL",
                        duration_ms=int((time.monotonic() - started) * 1000),
                        summary=f"Live smoke blocked for {effective_runner_id}: {msg}",
                        detail=msg,
                        failure_domain="policy_blocked",
                    ),
                    sandbox_mode=mode,
                    host_untouched=host_untouched,
                )
            if mode == "shadow":
                msg = (
                    f"Cannot verify native model for '{effective_runner_id}' in isolated shadow sandbox "
                    "when model_flag is empty (re-run with --sandbox-mode host or configure model_flag)"
                )
                return _annotate_live_smoke_result(
                    CheckResult(
                        id="l2.live_smoke",
                        tier="l2",
                        status="FAIL",
                        duration_ms=int((time.monotonic() - started) * 1000),
                        summary=f"Live smoke blocked for {effective_runner_id}: {msg}",
                        detail=msg,
                        failure_domain="policy_blocked",
                    ),
                    sandbox_mode=mode,
                    host_untouched=host_untouched,
                )
        if target_cmd_model and effective_model_flag:
            cmd = _override_cmd_model(cmd, target_cmd_model, model_flag=effective_model_flag)
        proc: subprocess.CompletedProcess[Any]
        sandbox_exec_used = False
        probe_reason = ""
        host_change_reason = ""
        class _ShadowProbeRuntimeError(ValueError):
            """Internal wrapper preserving original exception text from run_shadow_probe."""

        try:
            if mode == "shadow":
                use_sandbox_exec = not custom_run_cmd
                probe = shadow_sandbox.run_shadow_probe(
                    canonical_cli or profile.binary,
                    cmd,
                    model_id=smoke_model,
                    nonce=nonce,
                    timeout_secs=30.0,
                    use_sandbox_exec=use_sandbox_exec,
                    allow_network=True,
                    run_cmd=run_cmd if custom_run_cmd else None,
                )
                host_untouched = bool(probe.host_untouched)
                sandbox_exec_used = bool(probe.sandbox_exec_used)
                probe_reason = str(probe.reason or "")
                raw_probe_err_reason = str(probe.details.get("probe_error_reason") or probe_reason)
                if probe_reason in {"host_cli_home_mutated", "host_cli_home_truncated"}:
                    host_untouched = False
                    host_change_reason = probe_reason
                if probe.reason == "timeout" or raw_probe_err_reason == "timeout":
                    raise subprocess.TimeoutExpired(cmd=cmd, timeout=30)
                if raw_probe_err_reason.startswith(("os_error:", "probe_error:")):
                    err_detail = str(probe.details.get("error") or raw_probe_err_reason)
                    raise _ShadowProbeRuntimeError(err_detail)
                proc = subprocess.CompletedProcess(
                    args=list(probe.details.get("cmd") or cmd),
                    returncode=int(probe.returncode) if probe.returncode is not None else 1,
                    stdout=str(probe.details.get("stdout") or ""),
                    stderr=str(probe.details.get("stderr") or ""),
                )
            else:
                before_host = _snapshot_all_host_cli_homes()
                try:
                    proc = run_cmd(
                        cmd,
                        cwd=tmp_dir,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        timeout=30,
                        check=False,
                    )
                finally:
                    after_host = _snapshot_all_host_cli_homes()
                    comparison = _compare_host_cli_homes(before_host, after_host)
                    host_untouched = bool(comparison.get("host_untouched")) and not bool(comparison.get("truncated"))
                    host_change_reason = _host_cli_home_change_reason(before_host, after_host)
                    if host_change_reason:
                        host_untouched = False
                        probe_reason = host_change_reason
        except subprocess.TimeoutExpired as exc:
            dur = int((time.monotonic() - started) * 1000)
            if not host_untouched or probe_reason in {"host_cli_home_mutated", "host_cli_home_truncated"}:
                host_dom = probe_reason if probe_reason in {"host_cli_home_mutated", "host_cli_home_truncated"} else "host_cli_home_mutated"
                if write_ledger is not None:
                    rm.record_runtime_failure(
                        effective_runner_id,
                        f"live smoke timeout ({host_dom}): {exc}",
                        binary=smoke_binary,
                        model_id=smoke_model,
                        policy=smoke_policy or None,
                        record_incident=False,
                    )
                    record_incident(
                        write_ledger,
                        text=f"Live smoke for {effective_runner_id} timed out and violated host isolation ({host_dom}): {exc}",
                        runner_id=effective_runner_id,
                        binary=incident_binary,
                        model_id=smoke_model,
                        source="live_smoke",
                        failure_domain=host_dom,
                    )
                return _annotate_live_smoke_result(
                    CheckResult(
                        id="l2.live_smoke",
                        tier="l2",
                        status="FAIL",
                        duration_ms=dur,
                        summary=f"Live smoke for {runner_id} timed out and violated host isolation ({host_dom})",
                        detail=str(exc),
                        failure_domain=host_dom,
                    ),
                    sandbox_mode=mode,
                    host_untouched=False,
                    sandbox_exec_used=sandbox_exec_used if mode == "shadow" else None,
                )
            if write_ledger is not None:
                rm.record_runtime_failure(
                    effective_runner_id,
                    f"live smoke timeout: {exc}",
                    binary=smoke_binary,
                    model_id=smoke_model,
                    policy=smoke_policy or None,
                    record_incident=False,
                )
                record_incident(
                    write_ledger,
                    text=f"Live smoke timed out for {effective_runner_id}: {exc}",
                    runner_id=effective_runner_id,
                    binary=incident_binary,
                    model_id=smoke_model,
                    source="live_smoke",
                    failure_domain="probe_timeout",
                )
            return _annotate_live_smoke_result(
                CheckResult(
                    id="l2.live_smoke",
                    tier="l2",
                    status="FAIL",
                    duration_ms=dur,
                    summary=f"Live smoke timed out for {runner_id} (30s)",
                    detail=str(exc),
                    failure_domain="probe_timeout",
                ),
                sandbox_mode=mode,
                host_untouched=host_untouched,
                sandbox_exec_used=sandbox_exec_used if mode == "shadow" else None,
            )
        except (OSError, UnicodeError, ValueError) as exc:
            dur = int((time.monotonic() - started) * 1000)
            err_label = str(exc) if isinstance(exc, _ShadowProbeRuntimeError) else f"{exc.__class__.__name__}: {exc}"
            if not host_untouched or probe_reason in {"host_cli_home_mutated", "host_cli_home_truncated"}:
                host_dom = probe_reason if probe_reason in {"host_cli_home_mutated", "host_cli_home_truncated"} else "host_cli_home_mutated"
                if write_ledger is not None:
                    rm.record_runtime_failure(
                        effective_runner_id,
                        f"live smoke error ({host_dom}): {err_label}",
                        binary=smoke_binary,
                        model_id=smoke_model,
                        policy=smoke_policy or None,
                        record_incident=False,
                    )
                    record_incident(
                        write_ledger,
                        text=f"Live smoke for {effective_runner_id} failed and violated host isolation ({host_dom}): {err_label}",
                        runner_id=effective_runner_id,
                        binary=incident_binary,
                        model_id=smoke_model,
                        source="live_smoke",
                        failure_domain=host_dom,
                    )
                return _annotate_live_smoke_result(
                    CheckResult(
                        id="l2.live_smoke",
                        tier="l2",
                        status="FAIL",
                        duration_ms=dur,
                        summary=f"Live smoke for {runner_id} failed and violated host isolation ({host_dom})",
                        detail=err_label,
                        failure_domain=host_dom,
                    ),
                    sandbox_mode=mode,
                    host_untouched=False,
                    sandbox_exec_used=sandbox_exec_used if mode == "shadow" else None,
                )
            if write_ledger is not None:
                rm.record_runtime_failure(
                    effective_runner_id,
                    f"live smoke error ({err_label})",
                    binary=smoke_binary,
                    model_id=smoke_model,
                    policy=smoke_policy or None,
                    record_incident=False,
                )
                record_incident(
                    write_ledger,
                    text=f"Live smoke for {effective_runner_id} failed ({err_label})",
                    runner_id=effective_runner_id,
                    binary=incident_binary,
                    model_id=smoke_model,
                    source="live_smoke",
                    failure_domain="cli_compat",
                )
            return _annotate_live_smoke_result(
                CheckResult(
                    id="l2.live_smoke",
                    tier="l2",
                    status="FAIL",
                    duration_ms=dur,
                    summary=f"Live smoke for {runner_id} failed ({err_label})",
                    detail=err_label,
                    failure_domain="cli_compat",
                ),
                sandbox_mode=mode,
                host_untouched=host_untouched,
                sandbox_exec_used=sandbox_exec_used if mode == "shadow" else None,
            )

        stdout = _proc_stream_text(proc.stdout)
        stderr = _proc_stream_text(proc.stderr)
        out = _combined_text(proc)
        dur = int((time.monotonic() - started) * 1000)
        assistant_text, parsed_ok = extract_assistant_smoke_text(
            stdout, stderr, cli=canonical_cli or profile.binary, prompt=prompt,
        )
        raw_norm = _normalize_smoke_text(out)
        nonce_in_assistant = _assistant_matches_nonce(assistant_text, nonce)
        nonce_in_raw = nonce in raw_norm
        sandbox_supported = bool(shadow_sandbox.is_sandbox_exec_available())
        sandbox_missing = (
            mode == "shadow"
            and not custom_run_cmd
            and sandbox_supported
            and not sandbox_exec_used
        )
        if (
            proc.returncode == 0
            and parsed_ok
            and nonce_in_assistant
            and host_untouched
            and not sandbox_missing
            and probe_reason not in {"protected_host_cli_home", "host_cli_home_mutated", "host_cli_home_truncated"}
        ):
            if write_ledger is not None and hasattr(write_ledger, "resolve_incidents_for_binary"):
                for bin_key in dict.fromkeys(b for b in (incident_binary, smoke_binary) if b):
                    write_ledger.resolve_incidents_for_binary(bin_key, ("cli_flag_drift", "cli_flag_deprecation"))
            return _annotate_live_smoke_result(
                CheckResult(
                    id="l2.live_smoke",
                    tier="l2",
                    status="PASS",
                    duration_ms=dur,
                    summary=f"Live smoke passed for {runner_id} ({dur}ms)",
                ),
                sandbox_mode=mode,
                host_untouched=host_untouched,
                sandbox_exec_used=sandbox_exec_used if mode == "shadow" else None,
            )
        diag = "live_smoke"
        if (
            not host_untouched
            or probe_reason in {"host_cli_home_mutated", "host_cli_home_truncated"}
            or host_change_reason in {"host_cli_home_mutated", "host_cli_home_truncated"}
        ):
            if probe_reason == "host_cli_home_truncated" or host_change_reason == "host_cli_home_truncated":
                diag = "host_cli_home_truncated"
            else:
                diag = "host_cli_home_mutated"
        elif probe_reason == "protected_host_cli_home":
            diag = "protected_host_cli_home"
        elif sandbox_missing:
            diag = "sandbox_exec_unused"
        elif nonce_in_raw and not nonce_in_assistant:
            diag = "smoke_echo_only"
        elif not parsed_ok:
            diag = "smoke_parse_error"
        elif proc.returncode == 0 and not nonce_in_assistant:
            diag = "smoke_echo_only" if nonce_in_raw else "smoke_parse_error"
        _HOST_AND_SANDBOX_DOMAINS = {
            "host_cli_home_mutated",
            "host_cli_home_truncated",
            "protected_host_cli_home",
            "sandbox_exec_unused",
        }
        if write_ledger is not None:
            health = rm.record_runtime_failure(
                effective_runner_id,
                out or f"exit={proc.returncode}",
                binary=smoke_binary,
                model_id=smoke_model,
                policy=smoke_policy or None,
                record_incident=False,
            )
            dom = diag if diag in _HOST_AND_SANDBOX_DOMAINS else (health.failure_domain or diag)
            record_incident(
                write_ledger,
                text=out or f"live smoke exited {proc.returncode} without assistant nonce ({diag})",
                runner_id=effective_runner_id,
                binary=incident_binary,
                model_id=smoke_model,
                source="live_smoke",
                failure_domain=dom,
            )
        return _annotate_live_smoke_result(
            CheckResult(
                id="l2.live_smoke",
                tier="l2",
                status="FAIL",
                duration_ms=dur,
                summary=f"Live smoke failed for {runner_id} (exit={proc.returncode}, {diag})",
                detail=f"{diag}: {redact_incident_text(out)}",
                failure_domain=(
                    diag
                    if diag in (
                        _HOST_AND_SANDBOX_DOMAINS
                        | {"smoke_echo_only", "smoke_parse_error", "policy_blocked", "model_not_found"}
                    )
                    else "live_smoke"
                ),
            ),
            sandbox_mode=mode,
            host_untouched=host_untouched,
            sandbox_exec_used=sandbox_exec_used if mode == "shadow" else None,
        )


def run_l2_probes(
    *,
    ledger: Ledger | None = None,
    require_clis: Sequence[str] = (),
    live_smoke: bool = False,
    smoke_runner: str = "",
    smoke_model: str | None = None,
    record_incidents: bool = True,
    which: Callable[[str], str | None] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]] | None = None,
    sandbox_mode: str = "shadow",
) -> list[CheckResult]:
    """Run parallel live host, CLI adapter contract, and model catalog probes."""
    which_fn = which or shutil.which
    is_custom_which = which is not None
    run_fn = run_cmd or subprocess.run
    mode = _normalize_sandbox_mode(sandbox_mode)

    require_binaries: set[str] = set()
    for name in require_clis:
        raw = str(name).strip().lower()
        if not raw:
            continue
        mapped = v1_driver.RUNNERS.get(raw, {}).get("bin", raw)
        require_binaries.add(mapped)

    results: list[CheckResult] = []

    # Core Python check
    def _chk_python() -> tuple[str, str, str, str, str]:
        ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
        if sys.version_info < (3, 10):
            return "FAIL", f"Python {ver} < 3.10 required", "", "python_version", "Upgrade to Python 3.10+."
        return "PASS", f"Python {ver} (>= 3.10)", "", "", ""

    def _chk_git() -> tuple[str, str, str, str, str]:
        git_path = which_fn("git")
        if not git_path:
            return "FAIL", "git executable not found", "", "missing_cli", "Install git on PATH."
        proc = run_fn(
            [git_path, "--version"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=5,
            check=False,
        )
        if proc.returncode != 0:
            return "FAIL", f"git --version exited {proc.returncode}", _combined_text(proc), "cli_compat", ""
        return "PASS", _extract_version_line(proc) or "git available", "", "", ""

    results.append(_timed_check("l2.core.python", "l2", _chk_python))
    results.append(_timed_check("l2.core.git", "l2", _chk_git))

    # Parallel probes: hc, herdr-app, shell hygiene, and each unique coding CLI binary once.
    cli_checks: dict[str, CheckResult] = {}
    cli_metas: dict[str, dict[str, Any]] = {}

    configured_bins: dict[str, str] = {}
    if model_stack is not None:
        stack_cls_l2 = getattr(model_stack, "ModelStack", None)
        if callable(stack_cls_l2):
            try:
                for cli_key, meta_cfg in (stack_cls_l2().executors() or {}).items():
                    cfg_bin = str((meta_cfg or {}).get("bin") or "").strip()
                    if cfg_bin and cfg_bin != cli_key:
                        configured_bins[cli_key] = cfg_bin
            except Exception:
                pass

    used_configured_bin: dict[str, bool] = {}

    def _find_cli_binary(binary: str) -> str | None:
        cfg_bin = configured_bins.get(binary)
        if cfg_bin:
            found_cfg = _find_binary(cfg_bin, which_fn, is_custom_which=is_custom_which)
            if found_cfg:
                used_configured_bin[binary] = True
                return found_cfg
            if not is_custom_which:
                p = Path(cfg_bin).expanduser()
                if p.is_file() and os.access(p, os.X_OK):
                    used_configured_bin[binary] = True
                    return str(p)
            used_configured_bin[binary] = False
            return _find_binary(binary, which_fn, is_custom_which=is_custom_which)
        used_configured_bin[binary] = True
        return _find_binary(binary, which_fn, is_custom_which=is_custom_which)

    hc_path = _find_binary("hc", which_fn, is_custom_which=is_custom_which)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        hc_fut = pool.submit(
            _probe_hc,
            hc_path,
            required=("hc" in require_binaries),
            run_cmd=run_fn,
        )
        app_fut = pool.submit(
            _probe_herdr_app,
            _find_binary("herdr-app", which_fn, is_custom_which=is_custom_which),
            required=("herdr-app" in require_binaries),
            run_cmd=run_fn,
        )
        shell_hygiene_fut = pool.submit(_probe_shell_hygiene, hc_path, run_cmd=run_fn)
        cli_futs = {
            pool.submit(
                _probe_single_cli,
                binary,
                _find_cli_binary(binary),
                required=(binary in require_binaries),
                run_cmd=run_fn,
                sandbox_mode=mode,
            ): binary
            for binary in CODING_CLI_BINARIES
        }
        hc_res = hc_fut.result()
        app_res = app_fut.result()
        shell_hygiene_res = shell_hygiene_fut.result()
        for fut in concurrent.futures.as_completed(cli_futs):
            binary = cli_futs[fut]
            chk, meta = fut.result()
            cli_checks[binary] = chk
            cli_metas[binary] = meta

    results.append(hc_res)
    results.append(app_res)
    results.append(shell_hygiene_res)

    # Record/auto-resolve incidents for hc, herdr-app, and coding CLIs
    if record_incidents and ledger is not None:
        for core_bin, core_res in (("hc", hc_res), ("herdr-app", app_res)):
            if core_res.status == "FAIL" and core_res.failure_domain in ("cli_compat", "probe_timeout"):
                record_incident(
                    ledger,
                    text=core_res.detail or core_res.summary,
                    binary=core_bin,
                    source="l2_probe",
                    failure_domain=core_res.failure_domain,
                )
            elif core_res.status == "PASS":
                ledger.resolve_incidents_for_binary(core_bin, ("cli_flag_drift",))

    installed_names: list[str] = []
    healthy_families: set[str] = set()
    for binary in CODING_CLI_BINARIES:
        chk = cli_checks[binary]
        meta = cli_metas[binary]
        results.append(chk)
        if meta.get("installed"):
            installed_names.append(binary)
        if meta.get("healthy"):
            healthy_families.update(_CLI_FAMILIES.get(binary, ()))
        if record_incidents and ledger is not None:
            if chk.status == "FAIL" and chk.failure_domain in ("cli_compat", "probe_timeout"):
                record_incident(
                    ledger,
                    text=chk.detail or chk.summary,
                    runner_id=_CLI_PRIMARY_RUNNER.get(binary, binary),
                    binary=binary,
                    cli_version=str(meta.get("version", "")),
                    source="l2_probe",
                    failure_domain=chk.failure_domain,
                )
            elif chk.status == "WARN" and chk.failure_domain == "cli_flag_deprecation":
                record_incident(
                    ledger,
                    text=chk.detail or chk.summary,
                    runner_id=_CLI_PRIMARY_RUNNER.get(binary, binary),
                    binary=binary,
                    cli_version=str(meta.get("version", "")),
                    source="l2_probe",
                    failure_domain="cli_flag_deprecation",
                )
            elif chk.status == "PASS":
                cfg_bin_val = configured_bins.get(binary, "")
                if cfg_bin_val:
                    # Only auto-resolve when L2 actually probed the configured wrapper binary,
                    # never when it fell back to a different binary on PATH.
                    if used_configured_bin.get(binary, False):
                        probed_path = str(meta.get("path") or "").strip()
                        for bin_key in dict.fromkeys(b for b in (binary, cfg_bin_val, probed_path) if b):
                            ledger.resolve_incidents_for_binary(bin_key, ("cli_flag_drift", "cli_flag_deprecation"))
                else:
                    ledger.resolve_incidents_for_binary(binary, ("cli_flag_drift", "cli_flag_deprecation"))

    if not installed_names:
        results.append(
            CheckResult(
                id="l2.cli.availability",
                tier="l2",
                status="WARN",
                duration_ms=0,
                summary="0 coding CLIs installed on host (offline/mock mode only)",
                remediation="Install at least one coding CLI (codex, claude, cursor-agent, grok, omp, agy) for live runs.",
            )
        )
    else:
        results.append(
            CheckResult(
                id="l2.cli.availability",
                tier="l2",
                status="PASS",
                duration_ms=0,
                summary=f"{len(installed_names)}/{len(CODING_CLI_BINARIES)} coding CLIs installed: {', '.join(installed_names)}",
            )
        )

    # Live model catalog sanity (once per listable CLI)
    discovered_catalog_box: dict[str, Any] = {}
    bin_to_cli: dict[str, str] = {}
    for cli_key, cfg_bin in configured_bins.items():
        bin_to_cli[cfg_bin] = cli_key
        bin_to_cli[Path(cfg_bin).name] = cli_key
    for cli_key, meta_item in cli_metas.items():
        resolved_path = str((meta_item or {}).get("path") or "").strip()
        if resolved_path:
            bin_to_cli[resolved_path] = cli_key
            bin_to_cli[Path(resolved_path).name] = cli_key
    discovery_which = (
        (lambda name: _find_cli_binary(name) if name in configured_bins else which_fn(name))
        if configured_bins
        else which_fn
    )
    if model_stack is not None:
        results.extend(
            _probe_models_with_stack(
                cli_metas,
                ledger=ledger,
                record_incidents_flag=record_incidents,
                which_fn=discovery_which,
                run_cmd=run_fn,
                sandbox_mode=mode,
                discovered_catalog_out=discovered_catalog_box,
                bin_to_cli=bin_to_cli,
            )
        )
    else:
        results.extend(
            _probe_models_fallback(
                cli_metas,
                ledger=ledger,
                record_incidents_flag=record_incidents,
                run_cmd=run_fn,
                sandbox_mode=mode,
            )
        )

    # Cross-family heterogeneity check
    if not installed_names:
        results.append(
            CheckResult(
                id="l2.models.heterogeneity",
                tier="l2",
                status="SKIP",
                duration_ms=0,
                summary="No coding CLIs installed; heterogeneity check skipped",
            )
        )
    elif len(healthy_families) >= 2:
        results.append(
            CheckResult(
                id="l2.models.heterogeneity",
                tier="l2",
                status="PASS",
                duration_ms=0,
                summary=f"Cross-family heterogeneity OK ({len(healthy_families)} families: {', '.join(sorted(healthy_families))})",
            )
        )
    else:
        results.append(
            CheckResult(
                id="l2.models.heterogeneity",
                tier="l2",
                status="WARN",
                duration_ms=0,
                summary=f"Only {len(healthy_families)} healthy model family ({', '.join(sorted(healthy_families)) or 'none'}); race/audit diversity limited",
                remediation="Install/repair a second CLI from a different model family for heterogeneous race & audit.",
            )
        )

    # Optional opt-in live smoke round-trip
    if live_smoke:
        results.append(
            _run_live_smoke(
                cli_metas,
                smoke_runner=smoke_runner,
                ledger=ledger,
                record_incidents_flag=record_incidents,
                run_cmd=run_fn,
                smoke_model=smoke_model,
                sandbox_mode=mode,
                custom_run_cmd=run_cmd is not None,
                catalog=discovered_catalog_box.get("catalog"),
            )
        )

    return results


# ---------------------------------------------------------------------------
# L3: Self-Strengthening Incident Audit, Fixture Export & Safe Local Apply
# ---------------------------------------------------------------------------


def _recommend_for_group(
    category: str,
    binary: str,
    incidents: list[dict[str, Any]],
) -> dict[str, Any]:
    total_count = sum(int(i.get("count", 1)) for i in incidents)
    primary = incidents[0]
    inc_id = str(primary["incident_id"])
    runner_id = str(primary.get("runner_id") or binary or "")
    cli_ver = str(primary.get("cli_version") or "")
    priority = "high" if (category in ("cli_flag_drift", "model_not_found", "model_retirement") or total_count >= 2) else "medium"

    if category == "model_not_found":
        summary = f"Model not found on {binary or runner_id} ({total_count}x): {primary.get('model_id') or primary.get('excerpt_redacted', '')[:80]}"
        action = "Refresh local model catalog and roll forward to the strongest live candidate."
        command = "hflow models refresh && hflow evolve apply"
    elif category == "model_retirement":
        summary = f"Retired model on {binary or runner_id} ({total_count}x): {primary.get('model_id') or primary.get('excerpt_redacted', '')[:80]}"
        action = "Refresh the local catalog (read-only) and re-probe L2; do not pin or update host CLIs."
        command = "hflow models refresh && hflow selftest --tier l2"
    elif category == "model_drift":
        summary = f"Model drift on {binary or runner_id} ({total_count}x)"
        action = "Re-run the read-only model catalog probe and compare live IDs against current pins."
        command = "hflow models show && hflow selftest --tier l2"
    elif category == "cli_flag_deprecation":
        summary = f"Deprecated CLI flag on {binary or runner_id} ({total_count}x)"
        action = "Re-read CLI --help (stdout+stderr) and record deprecation warnings; do not update the host CLI."
        command = "hflow selftest --tier l2"
    elif category == "cli_flag_drift":
        ver_note = f" v{cli_ver}" if cli_ver else ""
        summary = f"CLI flag drift on {binary or runner_id}{ver_note} ({total_count}x)"
        action = "Export a redacted regression fixture and update CLI_FLAG_PROBES/_headless_options."
        command = f"hflow evolve export-fixture --id {inc_id}"
    elif category == "compaction_stall":
        summary = f"Compaction / idle-without-ready stall on {runner_id or binary} ({total_count}x)"
        action = "Export screen fixture to harden infer_screen_activity and consider tuning idle_nudge_sec."
        command = f"hflow evolve export-fixture --id {inc_id}"
    elif category == "auth_or_quota":
        summary = f"Auth or quota failure on {runner_id or binary} ({total_count}x)"
        action = "Renew CLI login session / API key or balance workload to an alternative runner."
        command = "hflow selftest --tier l2"
    elif category == "repeated_qa_error":
        summary = f"Repeated QA verification error ({total_count}x)"
        action = "Inspect recurring QA error fingerprint and escalate formation (pair/race) or switch runner."
        command = f"hflow evolve export-fixture --id {inc_id}"
    else:
        summary = f"{category} on {runner_id or binary or 'hflow'} ({total_count}x)"
        action = str(primary.get("resolution_hint") or _RESOLUTION_HINTS.get(category, _RESOLUTION_HINTS["unknown"]))
        command = f"hflow evolve export-fixture --id {inc_id}"

    return {
        "id": f"rec-{primary['fingerprint'][:8]}",
        "category": category,
        "priority": priority,
        "binary": binary,
        "runner_id": runner_id,
        "incident_ids": [str(i["incident_id"]) for i in incidents],
        "count": total_count,
        "summary": summary,
        "action": action,
        "command": command,
    }


def run_l3_audit(ledger: Ledger | None) -> tuple[list[CheckResult], list[dict[str, Any]]]:
    """Analyze open local incidents and telemetry to produce actionable evolution recommendations."""
    started = time.monotonic()
    open_incidents = ledger.list_incidents(status="open", limit=200) if ledger is not None else []
    all_incidents = ledger.list_incidents(status=None, limit=200) if ledger is not None else []

    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for inc in open_incidents:
        key = (str(inc["category"]), str(inc.get("binary", "")), str(inc["fingerprint"]))
        grouped.setdefault(key, []).append(inc)

    recommendations: list[dict[str, Any]] = []
    for (category, binary, _fp), group in grouped.items():
        recommendations.append(_recommend_for_group(category, binary, group))
    recommendations.sort(key=lambda r: (0 if r["priority"] == "high" else 1, -int(r["count"]), r["category"]))

    # Check telemetry for empirically degraded runners
    degraded_runners: list[str] = []
    summarize_fn = getattr(ledger, "summarize_runner_telemetry", None)
    if callable(summarize_fn):
        try:
            stats = summarize_fn(group_by="runner")
            for runner_key, st in sorted(stats.items()):
                if getattr(st, "degraded", False):
                    degraded_runners.append(f"{runner_key} (reliability={st.reliability:.2f}, recent_failures={st.recent_failures})")
                    recommendations.append(
                        {
                            "id": f"rec-telemetry-{runner_key}",
                            "category": "telemetry_degraded",
                            "priority": "medium",
                            "binary": st.cli,
                            "runner_id": runner_key,
                            "incident_ids": [],
                            "count": st.recent_failures,
                            "summary": f"Runner {runner_key} is empirically degraded (reliability={st.reliability:.2f})",
                            "action": "Run L2 probe or switch default slot / refresh models.",
                            "command": "hflow selftest --tier l2",
                        }
                    )
        except Exception:
            pass

    # Verify stored excerpts are privacy-clean
    privacy_leaks: list[str] = []
    for inc in all_incidents:
        leaks = assert_privacy_clean(str(inc.get("excerpt_redacted", "")), strict=True, allow_test_placeholders=False)
        if leaks:
            privacy_leaks.append(f"{inc['incident_id']}: {leaks[0]}")

    dur = int((time.monotonic() - started) * 1000)
    checks: list[CheckResult] = []
    if open_incidents:
        checks.append(
            CheckResult(
                id="l3.incidents.open",
                tier="l3",
                status="WARN",
                duration_ms=dur,
                summary=f"{len(open_incidents)} open incident(s) across {len(grouped)} signature(s); {len(recommendations)} recommendation(s)",
                detail="; ".join(r["summary"] for r in recommendations[:5]),
                remediation="Run 'hflow evolve recommend' or 'hflow evolve apply'.",
            )
        )
    else:
        checks.append(
            CheckResult(
                id="l3.incidents.open",
                tier="l3",
                status="PASS",
                duration_ms=dur,
                summary=f"0 open incidents ({len(all_incidents)} total historical record(s))",
            )
        )

    if privacy_leaks:
        checks.append(
            CheckResult(
                id="l3.incidents.privacy",
                tier="l3",
                status="FAIL",
                duration_ms=0,
                summary=f"Unredacted sensitive data detected in {len(privacy_leaks)} stored incident(s)",
                detail="; ".join(privacy_leaks[:5]),
                failure_domain="privacy",
            )
        )
    else:
        checks.append(
            CheckResult(
                id="l3.incidents.privacy",
                tier="l3",
                status="PASS",
                duration_ms=0,
                summary=f"All {len(all_incidents)} stored incident excerpt(s) passed strict privacy check",
            )
        )

    if degraded_runners:
        checks.append(
            CheckResult(
                id="l3.telemetry.health",
                tier="l3",
                status="WARN",
                duration_ms=0,
                summary=f"{len(degraded_runners)} empirically degraded runner(s): {', '.join(degraded_runners)}",
            )
        )
    else:
        checks.append(
            CheckResult(
                id="l3.telemetry.health",
                tier="l3",
                status="PASS",
                duration_ms=0,
                summary="No empirically degraded runners in recent telemetry window",
            )
        )

    return checks, recommendations


def recommend_evolutions(ledger: Ledger) -> list[dict[str, Any]]:
    """Return actionable read-only/probe evolution recommendations from the L3 audit."""
    _checks, recommendations = run_l3_audit(ledger)
    return recommendations


def export_incident_fixture(
    ledger: Ledger,
    incident_id: str,
    out_dir: Path | str,
) -> Path:
    """Export one incident as a strictly redacted L0 regression fixture JSON.

    Aborts with ValueError (without writing) if any forbidden privacy pattern matches!
    """
    inc = ledger.get_incident(incident_id)
    if inc is None:
        raise ValueError(f"Unknown incident ID: {incident_id}")

    category = str(inc.get("category") or "unknown")
    expected_domain, expected_detector = _CATEGORY_FIXTURE_MAP.get(category, ("unknown", "classify_incident"))
    excerpt = redact_incident_text(str(inc.get("excerpt_redacted") or ""))

    fixture: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "incident_id": str(inc["incident_id"]),
        "category": category,
        "fingerprint": str(inc["fingerprint"]),
        "binary": str(inc.get("binary") or ""),
        "runner_id": str(inc.get("runner_id") or ""),
        "cli_version": str(inc.get("cli_version") or ""),
        "excerpt_redacted": excerpt,
        "expected_category": category,
        "expected_domain": expected_domain,
        "expected_detector": expected_detector,
    }
    serialized = json.dumps(fixture, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    violations = assert_privacy_clean(serialized, strict=True, allow_test_placeholders=False)
    if violations:
        raise ValueError(f"Privacy gate blocked fixture export ({len(violations)} violation(s)): {', '.join(violations[:5])}")

    dest_dir = Path(out_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    slug = re.sub(r"[^a-z0-9_-]+", "-", f"{category}-{inc.get('binary') or 'cli'}-{inc['fingerprint'][:8]}".lower()).strip("-")
    dest_path = dest_dir / f"{slug}.json"
    dest_path.write_text(serialized, encoding="utf-8")
    ledger.update_incident_status(incident_id, "exported")
    return dest_path


def apply_local_evolution(
    ledger: Ledger,
    *,
    which: Callable[[str], str | None] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]] | None = None,
    source_model_family: str = "",
    target_model_family: str = "",
    sim_home: Path | None = None,
) -> dict[str, Any]:
    """Perform safe local-only remediation: refresh model catalog, re-probe L2, clear recovered health."""
    if str(source_model_family or "").strip():
        from .ledger import HarnessMigrationBlocked, guard_cross_model_migration

        try:
            guard_cross_model_migration(
                source_model_family=source_model_family,
                target_model_family=target_model_family,
                home=sim_home,
            )
        except HarnessMigrationBlocked as exc:
            return {
                "ok": False,
                "exit_code": exc.exit_code,
                "blocked": True,
                "event": exc.event.get("type", "harness_edit.blocked"),
                "error": str(exc),
                "catalog_refreshed": False,
                "catalog_error": "",
                "resolved_incidents": 0,
                "remaining_open_incidents": len(ledger.list_incidents(status="open", limit=500)),
                "cleared_runners": [],
                "l2_counts": {"PASS": 0, "WARN": 0, "FAIL": 0, "SKIP": 0},
            }
    open_before = len(ledger.list_incidents(status="open", limit=500))
    catalog_refreshed = False
    catalog_error = ""

    if model_stack is not None and callable(getattr(model_stack, "refresh_catalog", None)):
        try:
            refresh_fn = getattr(model_stack, "refresh_catalog")
            try:
                refresh_fn(which=which, run_cmd=run_cmd)
            except TypeError:
                refresh_fn()
            catalog_refreshed = True
        except Exception as exc:
            catalog_error = str(exc)

    l2_checks = run_l2_probes(
        ledger=ledger,
        record_incidents=True,
        which=which,
        run_cmd=run_cmd,
    )

    passed_binaries = {
        chk.id.removeprefix("l2.cli.")
        for chk in l2_checks
        if chk.id.startswith("l2.cli.") and chk.status in ("PASS", "WARN")
    }
    models_ok = any(chk.id == "l2.models.catalog" and chk.status in ("PASS", "SKIP") for chk in l2_checks)

    cleared_runners: list[str] = []
    rm = ResourceManager(ledger)
    now = time.time()
    for health in ledger.list_runner_health():
        if health.status == "healthy":
            continue
        profile = rm._profile(health.runner_id)
        if profile is None:
            continue
        domain = str(health.failure_domain or "").strip().lower()
        retry_after = float(health.retry_after or 0.0)
        retry_expired = retry_after <= now
        # Keep quota backoff intact; only clear cli_compat / probe_timeout / expired retry_after.
        if domain == "quota_exhausted" and not retry_expired:
            continue
        if not retry_expired and domain not in ("cli_compat", "probe_timeout"):
            continue
        if profile.binary in passed_binaries and (profile.binary != "cursor-agent" or models_ok):
            ledger.upsert_runner_health(
                RunnerHealth(
                    runner_id=health.runner_id,
                    host_id=health.host_id,
                    status="healthy",
                    failure_domain="none",
                    reason="Cleared by hflow evolve apply after L2 verification",
                    checked_at=time.time(),
                    retry_after=0.0,
                    binary_version=health.binary_version,
                )
            )
            cleared_runners.append(f"{health.runner_id}@{health.host_id}")

    open_after = len(ledger.list_incidents(status="open", limit=500))
    l2_counts = _count_checks(l2_checks)
    ok = l2_counts["FAIL"] == 0
    return {
        "ok": ok,
        "exit_code": 0 if ok else 1,
        "blocked": False,
        "catalog_refreshed": catalog_refreshed,
        "catalog_error": catalog_error,
        "resolved_incidents": max(0, open_before - open_after),
        "remaining_open_incidents": open_after,
        "cleared_runners": cleared_runners,
        "l2_counts": l2_counts,
    }


# ---------------------------------------------------------------------------
# Top-level runner, exit code mapping & human formatting
# ---------------------------------------------------------------------------


def _count_checks(checks: Sequence[CheckResult]) -> dict[str, int]:
    counts = {"PASS": 0, "WARN": 0, "FAIL": 0, "SKIP": 0}
    for chk in checks:
        counts[chk.status] = counts.get(chk.status, 0) + 1
    return counts


def _run_repo_tests(tier: str) -> list[CheckResult]:
    try:
        repo_root = Path(__file__).resolve().parents[2]
        check_script = repo_root / "scripts" / "check.py"
    except Exception:
        check_script = Path("")
    if not check_script.is_file():
        return [
            CheckResult(
                id=f"{tier}.repo_tests",
                tier=tier,
                status="WARN",
                duration_ms=0,
                summary="scripts/check.py not found (standalone binary); falling back to built-in checks",
            )
        ]
    started = time.monotonic()
    cmd = [sys.executable, str(check_script), "--tier", tier, "--json"]
    if tier == "l1":
        cmd.extend(["--jobs", str(min(4, os.cpu_count() or 2))])
    proc = subprocess.run(
        cmd, cwd=str(repo_root), stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=180, check=False,
    )
    dur = int((time.monotonic() - started) * 1000)
    try:
        data = json.loads(proc.stdout)
    except ValueError:
        return [
            CheckResult(
                id=f"{tier}.repo_tests",
                tier=tier,
                status="FAIL",
                duration_ms=dur,
                summary=f"scripts/check.py --tier {tier} exited {proc.returncode} (non-JSON output)",
                detail=_combined_text(proc)[:500],
            )
        ]
    tier_info = (data.get("tiers") or {}).get(tier) or {}
    targets = tier_info.get("targets") or []
    out: list[CheckResult] = []
    for item in targets:
        ok = bool(item.get("ok"))
        out.append(
            CheckResult(
                id=f"{tier}.repo.{item.get('target', 'unknown')}",
                tier=tier,
                status="PASS" if ok else "FAIL",
                duration_ms=int(item.get("duration_ms", 0)),
                summary=(
                    f"{item.get('target')}: {item.get('tests', 0)} test(s) "
                    + ("OK" if ok else f"FAILED (fail={item.get('failures', 0)}, err={item.get('errors', 0)})")
                ),
                detail=str(item.get("output", ""))[:500] if not ok else "",
            )
        )
    if not out:
        out.append(
            CheckResult(
                id=f"{tier}.repo_tests",
                tier=tier,
                status="PASS" if data.get("ok") else "FAIL",
                duration_ms=dur,
                summary=f"Repo {tier.upper()} tests: {data.get('total_tests', 0)} test(s)",
            )
        )
    return out


def run_selftest(
    tier: str = "l0",
    *,
    repo_tests: bool = False,
    require_clis: Sequence[str] = (),
    live_smoke: bool = False,
    smoke_runner: str = "",
    smoke_model: str | None = None,
    record_incidents: bool = True,
    ledger: Ledger | None = None,
    which: Callable[[str], str | None] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[Any]] | None = None,
    sandbox_mode: str = "shadow",
) -> SelftestReport:
    """Run staircase selftest tier(s) and return a structured SelftestReport."""
    norm_tier = (tier or "l0").strip().lower()
    if norm_tier not in VALID_TIERS:
        raise ValueError(f"Invalid selftest tier: {tier!r}. Valid: {', '.join(VALID_TIERS)}")

    started_at = utc_now_iso()
    started = time.monotonic()
    checks: list[CheckResult] = []
    recommendations: list[dict[str, Any]] = []

    def _run_l0() -> list[CheckResult]:
        if repo_tests:
            repo_res = _run_repo_tests("l0")
            if len(repo_res) == 1 and repo_res[0].status == "WARN":
                return [*repo_res, *run_builtin_l0()]
            return repo_res
        return run_builtin_l0()

    def _run_l1() -> list[CheckResult]:
        if repo_tests:
            repo_res = _run_repo_tests("l1")
            if len(repo_res) == 1 and repo_res[0].status == "WARN":
                return [*repo_res, *run_builtin_l1()]
            return repo_res
        return run_builtin_l1()

    def _protected_hflow_home_failure(tier_name: str) -> CheckResult | None:
        from .contracts import default_ledger_path

        db_path = default_ledger_path()
        resolved_home = shadow_sandbox._resolved_hflow_home(None)
        if (
            shadow_sandbox.path_inside_protected_cli_home(resolved_home)
            or shadow_sandbox.path_inside_protected_cli_home(db_path.parent)
            or shadow_sandbox.path_inside_protected_cli_home(db_path)
        ):
            return CheckResult(
                id=f"{tier_name}.sandbox.hflow_home",
                tier=tier_name,
                status="FAIL",
                duration_ms=0,
                summary=f"HFLOW_HOME ({resolved_home}) lies inside a protected host CLI home directory",
                detail="protected_host_cli_home",
                failure_domain="protected_host_cli_home",
            )
        return None

    if norm_tier == "l0":
        checks.extend(_run_l0())
    elif norm_tier == "l1":
        checks.extend(_run_l1())
    elif norm_tier == "l2":
        guard_fail = _protected_hflow_home_failure("l2") if ledger is None else None
        if guard_fail is not None:
            checks.append(guard_fail)
        else:
            active_ledger = ledger if ledger is not None else (Ledger() if record_incidents else None)
            checks.extend(
                run_l2_probes(
                    ledger=active_ledger,
                    require_clis=require_clis,
                    live_smoke=live_smoke,
                    smoke_runner=smoke_runner,
                    smoke_model=smoke_model,
                    record_incidents=record_incidents,
                    which=which,
                    run_cmd=run_cmd,
                    sandbox_mode=sandbox_mode,
                )
            )
    elif norm_tier == "l3":
        guard_fail = _protected_hflow_home_failure("l3") if (ledger is None and record_incidents) else None
        if guard_fail is not None:
            checks.append(guard_fail)
        else:
            active_ledger = ledger if ledger is not None else (Ledger() if record_incidents else _open_readonly_ledger())
            l3_checks, recs = run_l3_audit(active_ledger)
            checks.extend(l3_checks)
            recommendations.extend(recs)
    elif norm_tier == "all-offline":
        l0_res = _run_l0()
        checks.extend(l0_res)
        if all(c.status != "FAIL" for c in l0_res):
            checks.extend(_run_l1())
    elif norm_tier == "all":
        l0_res = _run_l0()
        checks.extend(l0_res)
        if all(c.status != "FAIL" for c in l0_res):
            checks.extend(_run_l1())
            guard_fail = _protected_hflow_home_failure("l2") if ledger is None else None
            if guard_fail is not None:
                checks.append(guard_fail)
            else:
                active_ledger = ledger if ledger is not None else (Ledger() if record_incidents else None)
                checks.extend(
                    run_l2_probes(
                        ledger=active_ledger,
                        require_clis=require_clis,
                        live_smoke=live_smoke,
                        smoke_runner=smoke_runner,
                        smoke_model=smoke_model,
                        record_incidents=record_incidents,
                        which=which,
                        run_cmd=run_cmd,
                        sandbox_mode=sandbox_mode,
                    )
                )
                l3_ledger = active_ledger if active_ledger is not None else _open_readonly_ledger()
                l3_checks, recs = run_l3_audit(l3_ledger)
                checks.extend(l3_checks)
                recommendations.extend(recs)

    counts = _count_checks(checks)
    duration_ms = int((time.monotonic() - started) * 1000)
    return SelftestReport(
        tier=norm_tier,
        ok=(counts["FAIL"] == 0),
        version=HFLOW_VERSION,
        git_sha=_git_sha(),
        started_at=started_at,
        duration_ms=duration_ms,
        counts=counts,
        checks=checks,
        recommendations=recommendations,
    )


def exit_code_for_report(report: SelftestReport) -> int:
    """Map SelftestReport to frozen contracts.py exit codes (0, 1, or 5 on L2 compat drift)."""
    if report.ok:
        return EXIT_OK
    failed = [c for c in report.checks if c.status == "FAIL"]
    non_l2_fail = any(c.tier != "l2" for c in failed)
    if non_l2_fail:
        return EXIT_FAILED
    if any(c.failure_domain in ("cli_compat", "model_not_found") for c in failed):
        return EXIT_COMPAT_ERROR
    return EXIT_FAILED


def format_selftest_report(report: SelftestReport) -> str:
    """Render a clean human-readable staircase selftest summary."""
    lines = [
        f"=== hflow selftest (tier={report.tier}, v{report.version}, sha={report.git_sha}) ===",
    ]
    current_tier = ""
    for chk in report.checks:
        if chk.tier != current_tier:
            current_tier = chk.tier
            lines.append(f"\n[{current_tier.upper()}]")
        lines.append(f"  [{chk.status:<4}] {chk.id:<34} {chk.duration_ms:>5}ms  {chk.summary}")
        if chk.status in ("FAIL", "WARN") and chk.detail:
            first_line = chk.detail.splitlines()[0][:160]
            lines.append(f"         detail: {first_line}")
        if chk.status in ("FAIL", "WARN") and chk.remediation:
            lines.append(f"         fix:    {chk.remediation}")

    if report.recommendations:
        lines.append("\n[RECOMMENDATIONS]")
        for rec in report.recommendations:
            lines.append(f"  - [{rec.get('priority', 'medium').upper()}] {rec.get('summary')}")
            if rec.get("command"):
                lines.append(f"    run: {rec['command']}")

    c = report.counts
    verdict = "PASS" if report.ok else "FAIL"
    lines.append(
        f"\nSummary: {verdict} in {report.duration_ms}ms "
        f"(PASS={c.get('PASS', 0)}, WARN={c.get('WARN', 0)}, FAIL={c.get('FAIL', 0)}, SKIP={c.get('SKIP', 0)})"
    )
    return "\n".join(lines)


def format_doctor_report(checks: Sequence[CheckResult]) -> str:
    """Format L2 checks in backward-compatible `hflow doctor` layout."""
    counts = _count_checks(checks)
    lines = ["=== hflow doctor ==="]
    live_hf = 0
    for chk in checks:
        tag = {"PASS": "OK", "WARN": "WARN", "FAIL": "ERR", "SKIP": "SKIP"}.get(chk.status, chk.status)
        lines.append(f"  [{tag:<4}] {chk.id:<26} -> {chk.summary}")
        if chk.id == "l2.core.shell_hygiene" and chk.status == "WARN" and chk.remediation:
            lines.append(f"         fix: {chk.remediation}")
        if chk.id == "l2.core.hc" and "live_hf_terminals=" in chk.detail:
            try:
                live_hf = int(chk.detail.split("live_hf_terminals=", 1)[1].split()[0])
            except ValueError:
                pass
    lines.append(f"Live hf-* terminals: {live_hf}")
    issues = counts["FAIL"]
    lines.append(f"Doctor summary: {'ALL OK' if issues == 0 else f'{issues} issue(s) found'}")
    return "\n".join(lines)


__all__ = [
    "CODING_CLI_BINARIES",
    "CheckResult",
    "INCIDENT_CATEGORIES",
    "SelftestReport",
    "VALID_TIERS",
    "apply_local_evolution",
    "assert_privacy_clean",
    "classify_incident",
    "exit_code_for_report",
    "export_incident_fixture",
    "extract_assistant_smoke_text",
    "recommend_evolutions",
    "format_doctor_report",
    "format_selftest_report",
    "record_incident",
    "redact_incident_text",
    "run_builtin_l0",
    "run_builtin_l1",
    "run_l2_probes",
    "run_l3_audit",
    "run_selftest",
]
