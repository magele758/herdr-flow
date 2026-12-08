"""Runner admission, scheduling, and verification for L3 compute resources."""

from __future__ import annotations

import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tempfile
import time
from typing import TYPE_CHECKING, Any

from . import model_stack, v1_driver
from .contracts import FleetNode, RunnerHealth, RunnerProfile, VerifyResult

if TYPE_CHECKING:
    from .ledger import Ledger


_CURSOR_FAMILIES = {
    "cursor-high": "claude",
    "cursor-mid": "grok",
    "cursor-sonnet": "claude",
    "cursor-low": "grok",
    "cursor-glm": "glm",
}
_ALIASES = {
    "cursor": "cursor-mid",
    "cursor-agent": "cursor-mid",
    "cursor-opus": "cursor-high",
    "opus": "cursor-high",
    "sonnet": "cursor-sonnet",
    "grok-cli": "grok",
    "glm": "cursor-glm",
    "glm-5.2": "cursor-glm",
    "glm-5p3": "glm-5.3",
    "omp-glm": "glm-5.3",
    "glm-5.3-flash": "omp:zai-org/GLM-5.3-Flash",
}
# Tier, model, model family, quota bucket.
_BUILTINS = {
    "codex": ("high", "", "openai", "openai"),
    "claude": ("high", "", "claude", "anthropic"),
    "agy": ("high", "", "gemini", "google-agy"),
    "cursor-high": ("high", "", "claude", "cursor"),
    "grok": ("mid", "grok-4.7@500k", "grok", "xai-grok"),
    "cursor-mid": ("mid", "", "grok", "cursor"),
    "cursor-sonnet": ("mid", "", "claude", "cursor"),
    "omp": ("low", "grok-4.7", "grok", "xai-grok"),
    "cursor-low": ("low", "", "grok", "cursor"),
    "cursor-glm": ("low", "", "glm", "cursor"),
    "glm-5.3": ("low", "zai-org/GLM-5.3", "glm", "zai-glm"),
    "mock": ("low", "", "mock", "mock"),
}
_DYNAMIC_BASES = {"codex", "claude", "agy", "grok", "omp", *_CURSOR_FAMILIES}
_OMP_QUOTAS = {"grok": "xai-grok", "glm": "zai-glm", "claude": "anthropic", "openai": "openai"}
_MODEL_FAMILIES = (
    (r"claude|opus|sonnet|haiku|fable", "claude"),
    (r"grok", "grok"),
    (r"gemini", "gemini"),
    (r"glm", "glm"),
    (r"gpt|codex|o[134]", "openai"),
    (r"deepseek", "deepseek"),
    (r"qwen", "qwen"),
    (r"kimi", "kimi"),
    (r"llama", "llama"),
    (r"mistral|codestral|devstral|magistral", "mistral"),
    (r"minimax", "minimax"),
)
_FAILURE_RULES = (
    ("cli_compat", "blocked", 1800,
     r"\b(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)s?\b|plan\s+model\s+not\s+specified"),
    ("missing_key", "blocked", 1800, r"no\s+api\s+key\s+found|invalid\s+api\s+key"),
    ("auth", "blocked", 900,
     r"authentication\s+(?:required|failed)|session\s+(?:has\s+)?expired|"
     r"choose\s+a\s+sign[- ]in\s+method|\b401\b|\bsign_in_unrenewed\b"),
    ("rate_limit", "degraded", 180,
     r"\b429\b|rate[\s_-]+limit|quota\s+exceeded|too\s+many\s+requests"),
    ("network", "degraded", 30, r"connection\s+failed|\b(?:timeout|timed\s+out|reset|econnreset)\b"),
)
_HELP_FLAGS = re.compile(r"(?<![\w-])(--[\w][\w-]*|-[a-zA-Z])(?=[\s,=\]|>/]|$)")
_MODEL_ROW = re.compile(r"^\s*(?:[-*•]\s+)?([\w./:@=,\[\]-]+)(?:\s+.*)?$")


def _runner_id(value: str) -> str:
    name, sep, model = value.strip().partition(":")
    name = name.lower()
    if not sep:
        return _ALIASES.get(name, name)
    return f"{name}:{model.strip()}"


def _model_family(model: str) -> str:
    # Unified family detector in model_stack (evaluates leaf before provider prefix).
    return model_stack.detect_model_family(model)


def _output_bytes(value: bytes | str | None) -> bytes:
    return value.encode("utf-8", errors="replace") if isinstance(value, str) else value or b""


def _process_output(proc: subprocess.CompletedProcess | subprocess.TimeoutExpired) -> bytes:
    return _output_bytes(proc.stdout) + _output_bytes(proc.stderr)


def _write_verify_log(log_dir: Path, output: bytes) -> str:
    log_dir.mkdir(parents=True, exist_ok=True)
    log = tempfile.NamedTemporaryFile(dir=log_dir, prefix=".verify-", suffix=".tmp", delete=False)
    temporary = Path(log.name)
    path = log_dir / f"{temporary.stem[1:]}.log"
    try:
        with log:
            log.write(output)
            log.flush()
            os.fsync(log.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
    return str(path)


class ResourceManager:
    """Unified L3 compute resources manager with health-gated runner admission."""

    def __init__(
        self,
        ledger: Ledger,
        *,
        health_ttl_secs: float = 300.0,
        auto_adapt: bool = False,
        model_stack_instance: model_stack.ModelStack | None = None,
    ):
        self.ledger = ledger
        self.health_ttl_secs = health_ttl_secs
        self.auto_adapt = auto_adapt
        self._model_stack = model_stack_instance

    def _stack(self) -> model_stack.ModelStack:
        return self._model_stack if self._model_stack is not None else model_stack.ModelStack()

    def _telemetry(self, *, group_by: str = "runner") -> dict[str, Any]:
        summarize = getattr(self.ledger, "summarize_runner_telemetry", None)
        if not callable(summarize):
            return {}
        try:
            return summarize(group_by=group_by) or {}
        except Exception:
            return {}

    def _telemetry_rank_key(
        self,
        profile: RunnerProfile,
        index: int,
        telemetry: dict[str, Any],
    ) -> tuple[int, float, int]:
        stat = telemetry.get(profile.id)
        if stat is None and profile.model_id:
            stat = telemetry.get(f"{profile.binary}:{profile.model_id}") or telemetry.get(profile.model_id)
        if stat is None:
            return (0, -model_stack.DEFAULT_RELIABILITY_PRIOR, index)
        degraded = bool(getattr(stat, "degraded", False))
        reliability = float(getattr(stat, "reliability", model_stack.DEFAULT_RELIABILITY_PRIOR))
        return (1 if degraded else 0, -round(reliability, 4), index)

    def _profile(self, runner_id: str) -> RunnerProfile | None:
        stack = self._stack()
        return self._configured_profile(runner_id, stack, stack.runner_executor(runner_id))

    def _configured_profile(self, runner_id, stack, executor) -> RunnerProfile | None:
        name, explicit, model = runner_id.partition(":")
        base = "cursor-mid" if name in {"cursor", "cursor-agent"} else name
        if runner_id == "mock":
            return RunnerProfile(
                id=runner_id, adapter="mock", binary=v1_driver.RUNNERS["mock"]["bin"],
                model_id="", model_family="mock", tier="low", quota_bucket="mock",
                interactive=False, supports_add_dir=False, supports_readonly=True,
            )
        if executor is None or (explicit and (
            (base in _BUILTINS and base not in _DYNAMIC_BASES)
            or not model or model.startswith("-")
        )):
            return None
        cli, meta, rule = executor
        if not meta["enabled"]:
            return None
        if explicit and stack.disabled_model_reason(cli, model):
            return None
        tier, default_model, family, quota = _BUILTINS.get(
            base, ("mid", "", meta["default_family"], meta["quota_bucket"]),
        )
        if cli == "grok" and rule is not None and not explicit and rule.slot != "grok" and (
            (rule.family and rule.family not in ("grok", "unknown"))
            or (rule.fallback_model and model_stack.is_disallowed_grok_model(rule.fallback_model))
        ):
            return None
        configured_slot = rule is not None and rule != model_stack.DEFAULT_SLOT_RULES.get(rule.slot)
        if configured_slot and not explicit:
            tier, default_model, family, quota = rule.tier, rule.fallback_model, rule.family, rule.quota_bucket
        if family == "unknown":
            family = meta["default_family"]
        binary = str(meta["bin"] or cli)
        unified_cursor = cli == "cursor-agent" and v1_driver.cursor_agent_is_unified(binary)
        readonly = meta["supports_readonly"]
        if readonly is None:
            readonly = not unified_cursor if cli == "cursor-agent" else bool(rule and rule.readonly_capable)
        add_dir = meta["supports_add_dir"]
        if add_dir is None:
            add_dir = cli == "cursor-agent" and not unified_cursor
        if (self.auto_adapt or configured_slot) and not explicit and rule is not None:
            try:
                resolved = stack.resolve_slot(
                    base,
                    telemetry=self._telemetry(group_by="model"),
                    refresh=False,
                    unified_cursor=unified_cursor if cli == "cursor-agent" else None,
                )
                if configured_slot:
                    model = resolved.model_id
                elif cli == "cursor-agent":
                    model = resolved.model_id or v1_driver.resolve_cursor_model(base, unified=unified_cursor)
                else:
                    model = resolved.model_id or default_model
                if resolved.model_family and resolved.model_family != "unknown":
                    family = resolved.model_family
            except Exception:
                if cli == "cursor-agent" and not configured_slot:
                    model = v1_driver.resolve_cursor_model(base, unified=unified_cursor)
                else:
                    model = default_model
        elif cli == "cursor-agent" and not explicit:
            model = v1_driver.resolve_cursor_model(base, unified=unified_cursor)
        elif not explicit:
            model = os.environ.get("HFLOW_AGY_MODEL", "").strip() if cli == "agy" else default_model
        if cli == "grok" and not explicit:
            try:
                resolved_model = stack.resolve_slot(
                    base, telemetry=self._telemetry(group_by="model"), refresh=False,
                ).model_id
            except Exception:
                resolved_model = ""
            model = resolved_model or default_model or model_stack.GROK_CLI_FALLBACK_MODEL
        if cli == "grok" and model_stack.is_disallowed_grok_model(model):
            return None
        if base == "cursor-glm" and not explicit and not configured_slot and unified_cursor and _model_family(model) != "glm":
            # Keep the legacy GLM tier on a GLM family model.
            model = "glm-5.2-high"

        if explicit or (cli == "agy" and model):
            detected_family = _model_family(model)
            if detected_family != "unknown" or cli in {"cursor-agent", "omp", "grok"}:
                family = detected_family
        if base == "omp" and not configured_slot:
            quota = _OMP_QUOTAS.get(family, "omp")
        return RunnerProfile(
            id=runner_id,
            adapter="headless",
            binary=binary,
            model_id=model,
            model_family=family,
            tier=tier,
            quota_bucket=quota,
            structured_output=meta["builtin"],
            supports_add_dir=bool(add_dir),
            supports_readonly=bool(readonly),
        )

    def _runner_ids(self) -> list[str]:
        stack = self._stack()
        disabled = stack.disabled_slots()
        candidates = list(dict.fromkeys([
            *_BUILTINS,
            *map(_runner_id, stack.rules()),
            *map(_runner_id, stack.executors()),
        ]))
        return [
            rid for rid in candidates
            if rid == "mock" or ":" in rid or model_stack.canonical_slot(rid) not in disabled
        ]

    def builtin_profiles(self) -> dict[str, RunnerProfile]:
        return {runner_id: profile for runner_id in self._runner_ids()
                if (profile := self._profile(runner_id)) is not None}

    def _store_failure(
        self, runner_id: str, reason: str, host_id: str, domain: str, status: str, seconds: int,
    ) -> RunnerHealth:
        now = time.time()
        health = RunnerHealth(
            runner_id, host_id, status, domain, reason[-4000:], now, now + seconds if seconds else 0.0,
        )
        self.ledger.upsert_runner_health(health)
        return health

    def probe_runner_health(self, runner_id: str, *, force: bool = False) -> RunnerHealth:
        runner_id = _runner_id(runner_id)
        stack = self._stack()
        if ":" not in runner_id and runner_id != "mock" and model_stack.canonical_slot(runner_id) in stack.disabled_slots():
            return self._store_failure(
                runner_id, f"Slot {runner_id} disabled in config", "local", "config", "blocked", 0,
            )
        executor = stack.runner_executor(runner_id)
        if executor is not None and not executor[1]["enabled"]:
            return self._store_failure(
                runner_id, f"Executor {executor[0]} disabled in config", "local", "config", "blocked", 0,
            )
        if ":" in runner_id and executor is not None:
            disabled_reason = stack.disabled_model_reason(executor[0], runner_id.split(":", 1)[1])
            if disabled_reason:
                return self._store_failure(runner_id, disabled_reason, "local", "config", "blocked", 0)
        cached = self.ledger.get_runner_health(runner_id)
        now = time.time()
        if not force and cached is not None and cached.failure_domain != "config":
            if cached.retry_after > now:
                return cached
            retry_blocked = cached.status == "blocked" and cached.retry_after > 0
            if not retry_blocked and now - cached.checked_at < self.health_ttl_secs:
                return cached

        profile = self._configured_profile(runner_id, stack, executor)
        if profile is None and executor is not None and executor[0] == "grok":
            return self._store_failure(
                runner_id,
                f"Grok CLI is restricted to {model_stack.GROK_CLI_FALLBACK_MODEL} ({model_stack.GROK_CLI_DEFAULT_EFFORT})",
                "local", "config", "blocked", 0,
            )
        problem = ""
        if profile is None:
            problem = f"Unknown runner: {runner_id}"
        elif not (binary := shutil.which(profile.binary)):
            problem = f"Executable not found: {profile.binary}"
        else:
            try:
                problem = self._probe_cli(profile, binary, executor)
            except subprocess.TimeoutExpired as exc:
                return self.record_runtime_failure(runner_id, f"CLI probe timeout: {exc}")
            except OSError as exc:
                problem = str(exc)

        if problem:
            return self._store_failure(runner_id, problem, "local", "cli_compat", "blocked", 0)

        reason = ""
        if executor is not None and executor[0] == "agy" and not profile.model_id:
            reason = "No explicit AGY model. Set HFLOW_AGY_MODEL or use agy:<model> if the CLI default is unavailable."
        health = RunnerHealth(runner_id, status="healthy", reason=reason, checked_at=time.time())
        self.ledger.upsert_runner_health(health)
        return health

    def _probe_cli(self, profile: RunnerProfile, binary: str, executor) -> str:
        if profile.id == "mock":
            return ""
        cli, meta, _ = executor
        help_cmd = [binary, "exec", "--help"] if cli == "codex" else [binary, "--help"]
        proc = subprocess.run(help_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=10)
        help_text = v1_driver.strip_ansi(_process_output(proc).decode("utf-8", errors="replace"))
        if proc.returncode != 0:
            return f"{profile.binary} --help exited {proc.returncode}: {help_text.strip()}"

        # Check the options emitted by the L3 builder, including its explicit-model path.
        advertised = set(_HELP_FLAGS.findall(help_text))
        supports_effort = "--reasoning-effort" in advertised
        required = {meta["model_flag"], *self._configured_options(
            profile, False, cli, meta, supports_effort=supports_effort,
        )}
        if profile.supports_readonly:
            required.update(self._configured_options(profile, True, cli, meta, supports_effort=supports_effort))
        required = {arg.split("=", 1)[0] for arg in required if arg and arg.startswith("-")}
        missing = required - advertised
        if missing:
            return f"{profile.binary} --help is missing {', '.join(sorted(missing))}"

        if cli == "cursor-agent" and profile.model_id:
            proc = subprocess.run(
                [binary, "--list-models"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15,
            )
            models_text = v1_driver.strip_ansi(_process_output(proc).decode("utf-8", errors="replace"))
            if proc.returncode != 0:
                return f"{profile.binary} --list-models exited {proc.returncode}: {models_text.strip()}"
            unified = v1_driver.cursor_agent_is_unified(profile.binary)
            discovered, default_m = model_stack.parse_cursor_models(models_text, unified=unified)
            listed = {m.model_id for m in discovered}
            if default_m:
                listed.add(default_m)
            for line in models_text.splitlines():
                stripped = line.strip()
                if stripped.lower().startswith("default model:"):
                    dm = stripped.split(":", 1)[1].strip()
                    if dm:
                        listed.add(dm)
                elif (row := _MODEL_ROW.match(line)) is not None:
                    listed.add(row.group(1))
            if profile.model_id not in listed:
                if self.auto_adapt and ":" not in profile.id and discovered:
                    try:
                        live_cat = model_stack.CatalogSnapshot(
                            clis={
                                "cursor-agent": model_stack.CliCatalogEntry(
                                    binary="cursor-agent",
                                    unified=unified,
                                    ok=True,
                                    default_model=default_m,
                                    models=discovered,
                                )
                            }
                        )
                        adapted = model_stack.ModelStack(catalog=live_cat).resolve_slot(
                            profile.id,
                            telemetry=self._telemetry(group_by="model"),
                            refresh=False,
                            unified_cursor=unified,
                        )
                        if adapted.model_id and adapted.model_id in listed:
                            return ""
                    except Exception:
                        pass
                return f"{profile.binary} --list-models does not contain {profile.model_id}"
        return ""

    def probe_all_runners(self, *, force: bool = False) -> dict[str, RunnerHealth]:
        return {runner_id: self.probe_runner_health(runner_id, force=force) for runner_id in self._runner_ids()}

    def record_runtime_failure(
        self,
        runner_id: str,
        error_text: str,
        *,
        host_id: str = "local",
    ) -> RunnerHealth:
        """Classify a runtime failure and persist its host-specific backoff."""
        runner_id = _runner_id(runner_id)
        reason = v1_driver.strip_ansi(error_text).strip()
        health: RunnerHealth | None = None
        for domain, status, seconds, pattern in _FAILURE_RULES:
            if re.search(pattern, reason, re.IGNORECASE):
                health = self._store_failure(runner_id, reason, host_id, domain, status, seconds)
                break
        if health is None:
            health = self._store_failure(runner_id, reason, host_id, "", "degraded", 30)
        try:
            from . import selftest
            profile = self._profile(runner_id)
            selftest.record_incident(
                self.ledger,
                text=reason,
                runner_id=runner_id,
                binary=profile.binary if profile is not None else "",
                model_id=profile.model_id if profile is not None else "",
                host_id=host_id,
                source="runtime_failure",
                failure_domain=health.failure_domain,
            )
        except Exception:
            pass
        return health

    def _fleet_usable(self, profile: RunnerProfile, fleet_nodes: list[FleetNode]) -> bool:
        if profile.id == "mock":
            return any(node.online and node.is_local for node in fleet_nodes)
        for node in fleet_nodes:
            if not node.online or profile.binary not in node.available_clis:
                continue
            if node.is_local:
                if self.probe_runner_health(profile.id).is_usable():
                    return True
            else:
                health = self.ledger.get_runner_health(profile.id, node.id)
                if health is None or health.is_usable():
                    return True
                if health.retry_after > 0 and time.time() >= health.retry_after:
                    # The next attempt can recheck this runner on the remote host.
                    return True
        return False

    def healthy_runners(
        self,
        candidates: list[str] | None = None,
        *,
        require_readonly: bool = False,
        exclude_families: set[str] | None = None,
        fleet_nodes: list[FleetNode] | None = None,
    ) -> list[RunnerProfile]:
        ids = self._runner_ids() if candidates is None else dict.fromkeys(map(_runner_id, candidates))
        excluded = exclude_families or set()
        healthy = []
        for runner_id in ids:
            profile = self._profile(runner_id)
            if profile is None or profile.model_family in excluded:
                continue
            if require_readonly and not profile.supports_readonly:
                continue
            if fleet_nodes is None:
                usable = self.probe_runner_health(profile.id).is_usable()
            else:
                usable = self._fleet_usable(profile, fleet_nodes)
            if usable:
                healthy.append(profile)
        return healthy

    def select_heterogeneous_runner(
        self,
        primary_runner: str,
        *,
        candidates: list[str] | None = None,
        require_readonly: bool = False,
        strict_heterogeneous: bool = True,
    ) -> RunnerProfile | None:
        primary_id = _runner_id(primary_runner)
        primary = self._profile(primary_id)
        ids = candidates if candidates is not None else [name for name in self._runner_ids() if name != "mock"]
        healthy = self.healthy_runners(
            [name for name in ids if _runner_id(name) != primary_id], require_readonly=require_readonly,
        )
        telemetry = self._telemetry(group_by="runner")
        eligible = [
            (idx, profile)
            for idx, profile in enumerate(healthy)
            if primary and "unknown" not in (primary.model_family, profile.model_family)
            and profile.model_family != primary.model_family
        ]
        if eligible:
            eligible.sort(key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry))
            return eligible[0][1]
        if healthy and not strict_heterogeneous:
            ranked = sorted(
                enumerate(healthy),
                key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry),
            )
            return ranked[0][1]
        return None

    def select_race_runners(
        self,
        requested: list[str],
        *,
        count: int = 3,
        allow_same_family: bool = False,
    ) -> list[RunnerProfile]:
        if count < 2:
            return []
        ids = requested or [name for name in self._runner_ids() if name != "mock"]
        healthy = self.healthy_runners(ids)
        telemetry = self._telemetry(group_by="runner")
        by_family: dict[str, list[tuple[int, RunnerProfile]]] = {}
        fallback_items: list[tuple[int, RunnerProfile]] = []
        for idx, profile in enumerate(healthy):
            if profile.model_family == "unknown":
                fallback_items.append((idx, profile))
                continue
            by_family.setdefault(profile.model_family, []).append((idx, profile))
        unique_items: list[tuple[int, RunnerProfile]] = []
        for bucket in by_family.values():
            bucket.sort(key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry))
            unique_items.append(bucket[0])
            fallback_items.extend(bucket[1:])
        unique_items.sort(key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry))
        fallback_items.sort(key=lambda item: self._telemetry_rank_key(item[1], item[0], telemetry))
        unique = [profile for _, profile in unique_items]
        fallback = [profile for _, profile in fallback_items]
        selected = (unique + fallback if allow_same_family else unique)[:count]
        return selected if len(selected) >= 2 else []

    def run_verification(
        self,
        command: str,
        work_dir: str,
        *,
        subject_sha: str,
        run_id: str = "",
        task_id: str = "",
        attempt_id: str = "",
        check_id: str = "default",
        timeout_secs: int = 600,
        log_dir: Path | None = None,
    ) -> VerifyResult:
        """Execute verification and record its status, output and environment."""
        result = VerifyResult(
            check_id, command, subject_sha, status="not_run",
            env_fingerprint=f"Python {platform.python_version()} / "
                            f"{platform.system()} {platform.release()} {platform.machine()}",
        )
        if command.strip():
            started = time.monotonic()
            try:
                proc = subprocess.run(
                    ["/bin/sh", "-c", command], cwd=work_dir, timeout=timeout_secs,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                )
                result.exit_code = proc.returncode
                result.status = "pass" if proc.returncode == 0 else "fail"
                output = _process_output(proc)
            except subprocess.TimeoutExpired as exc:
                result.status = "timeout"
                output = _process_output(exc) or _output_bytes(str(exc))
            except Exception as exc:
                result.status = "error"
                output = _output_bytes(f"{type(exc).__name__}: {exc}")
            result.duration_ms = int((time.monotonic() - started) * 1000)

            if log_dir is not None:
                try:
                    result.log_ref = _write_verify_log(log_dir, output)
                except OSError as exc:
                    result.status = "error"
                    output += _output_bytes(f"\nCould not save verification log: {exc}")
            result.output_tail = output.decode("utf-8", errors="replace")[-4000:]

        if run_id:
            self.ledger.save_verify_result(run_id, task_id, attempt_id, result)
        return result

    @staticmethod
    def _headless_options(
        profile: RunnerProfile, readonly: bool, *, cli: str | None = None,
        unified_cursor: bool | None = None,
    ) -> list[str]:
        binary = cli or profile.binary
        if binary == "codex":
            return ["--sandbox", "read-only" if readonly else "workspace-write", "--json"]
        if binary == "claude":
            permissions = (
                ["--permission-mode", "plan", "--tools", "Read,Grep,Glob", "--strict-mcp-config"]
                if readonly else ["--dangerously-skip-permissions"]
            )
            return ["--print", *permissions]
        if binary == "agy":
            return ["--print", "--dangerously-skip-permissions"]
        if binary == "omp":
            return ["--print", "--auto-approve", "--approval-mode=yolo"]
        if binary == "grok":
            return ["--single", "--always-approve", "--permission-mode", "bypassPermissions",
                    "--sandbox", "disabled", "--no-plan", "--reasoning-effort", model_stack.GROK_CLI_DEFAULT_EFFORT]
        if binary == "cursor-agent" and (
            unified_cursor if unified_cursor is not None else not profile.supports_readonly
        ):
            return ["--single", "--always-approve", "--permission-mode", "bypassPermissions",
                    "--sandbox", "disabled", "--no-plan"]
        if readonly:
            return ["--print", "--trust", "--mode", "ask"]
        return ["--print", "--force", "--sandbox", "disabled", "--trust", "--approve-mcps"]

    def _configured_options(
        self, profile: RunnerProfile, readonly: bool, cli: str, meta: dict, *, supports_effort: bool | None = None,
    ) -> list[str]:
        unified_cursor = cli == "cursor-agent" and v1_driver.cursor_agent_is_unified(profile.binary)
        options = meta["headless_args"]
        if options is None:
            options = self._headless_options(profile, readonly, cli=cli, unified_cursor=unified_cursor)
            if cli == "grok" and any(
                a in ("--reasoning-effort", "--effort") or str(a).startswith(("--reasoning-effort=", "--effort="))
                for a in meta["extra_args"]
            ):
                options = [
                    a for i, a in enumerate(options)
                    if a != "--reasoning-effort" and not (i and options[i - 1] == "--reasoning-effort")
                ]
        options = [*options, *meta["extra_args"]]
        if unified_cursor:
            options.extend(v1_driver.cursor_agent_reasoning_effort_args(
                profile.binary, profile.model_id, options, supported=supports_effort,
            ))
        return options

    def build_headless_cmd(
        self,
        runner: str,
        prompt: str,
        *,
        readonly: bool = False,
    ) -> list[str]:
        """Build a real non-interactive invocation for the selected runner and model."""
        runner_id = _runner_id(runner)
        stack = self._stack()
        executor = stack.runner_executor(runner_id)
        if executor is not None and not executor[1]["enabled"]:
            raise ValueError(f"Executor {executor[0]} disabled in config")
        if ":" in runner_id and executor is not None:
            disabled_reason = stack.disabled_model_reason(executor[0], runner_id.split(":", 1)[1])
            if disabled_reason:
                raise ValueError(disabled_reason)
        profile = self._configured_profile(runner_id, stack, executor)
        if profile is None:
            raise ValueError(f"Unknown runner: {runner}")
        if readonly and not profile.supports_readonly:
            raise ValueError(f"Runner does not support read-only execution: {runner}")
        if profile.id == "mock":
            return [profile.binary, "-c", "import sys; print(sys.argv[1])", prompt]

        cli, meta, _ = executor
        options = self._configured_options(profile, readonly, cli, meta)
        binary = profile.binary
        if cli == "codex":
            prefix = [binary, "--ask-for-approval", "never", "exec"]
        else:
            prefix = [binary]
        model_flag = meta["model_flag"]
        model_args = [model_flag, profile.model_id] if model_flag and profile.model_id else []
        if "--single" in options:
            options.remove("--single")
            return [*prefix, *options, *model_args, f"--single={prompt}"]
        # AGY treats the next argv after bare --print as the prompt, so a
        # following --dangerously-skip-permissions would be swallowed.
        if cli == "agy" and "--print" in options:
            options.remove("--print")
            return [*prefix, *options, *model_args, f"--print={prompt}"]
        separator = ["--"] if cli == "claude" or prompt.startswith("-") else []
        return [*prefix, *options, *model_args, *separator, prompt]
