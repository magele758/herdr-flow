"""Remote Compute Pool for offloading heavy verify, build, sharded tests, and UI capture.

Pure stdlib Python 3.10+. Keeps AI coding CLIs and credentials on the local control host
while dispatching heavy execution to SSH / WSL2 compute nodes via incremental git bundles,
warm persistent workspace slots, capability routing, circuit breaking, and local fallback.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Sequence

from .contracts import (
    ComputeNodeStatus,
    ComputeRunResult,
    FleetNode,
    UiVerifyPolicy,
    VerifyResult,
    compute_pool_config,
)

RunCmd = Callable[..., Any]


def extract_failed_targets(output: str, *, max_targets: int = 16) -> list[str]:
    """Extract failing test identifiers/paths from unittest, pytest, jest/vitest, or playwright output."""
    _ = (output, max_targets)
    return []


def build_rerun_command(command: str, failed_targets: Sequence[str]) -> str | None:
    """Build a targeted fail-first rerun command for supported test runners, or None."""
    _ = (command, failed_targets)
    return None


def discover_shardable_targets(work_dir: str, command: str) -> tuple[str, list[str]]:
    """Inspect a verification command and return (runner_kind, target_list) when shardable."""
    _ = (work_dir, command)
    return ("", [])


def build_sharded_commands(
    work_dir: str,
    command: str,
    shard_count: int,
) -> list[tuple[str, str]]:
    """Split a shardable test command into balanced (shard_id, command) pairs."""
    _ = (work_dir, command, shard_count)
    return []


class ComputePool:
    """Slot-aware, capability-routed SSH/WSL2 compute pool with circuit breaking and fallback."""

    def __init__(
        self,
        *,
        config: dict[str, Any] | None = None,
        nodes: list[FleetNode] | None = None,
        run_cmd: RunCmd | None = None,
    ) -> None:
        self.config = compute_pool_config(config)
        self._nodes = list(nodes) if nodes is not None else None
        self._run_cmd = run_cmd

    def list_nodes(self, *, refresh: bool = False) -> list[ComputeNodeStatus]:
        """Return compute node statuses applying allow/exclude filters and slot caps."""
        _ = refresh
        return []

    def doctor(self) -> dict[str, Any]:
        """Probe configured compute nodes and report toolchains, capacity, and readiness."""
        return {"ok": False, "nodes": [], "summary": "stub"}

    def select_node(
        self,
        *,
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        exclude_hosts: Sequence[str] = (),
        repo_slug: str = "",
    ) -> ComputeNodeStatus | None:
        """Select the least-loaded eligible healthy compute node matching capabilities."""
        _ = (preferred_host, required_capabilities, exclude_hosts, repo_slug)
        return None

    def sync_workspace(
        self,
        node: ComputeNodeStatus | FleetNode,
        work_dir: str,
        *,
        subject_sha: str = "",
        slot: int = 0,
        timeout_secs: int = 120,
    ) -> dict[str, Any]:
        """Incrementally sync target commit into a warm remote workspace slot via git bundle."""
        _ = (node, work_dir, subject_sha, slot, timeout_secs)
        return {"ok": False, "error": "not implemented"}

    def run_command(
        self,
        command: str,
        work_dir: str,
        *,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        timeout_secs: int | None = None,
        env: dict[str, str] | None = None,
        fallback_local: bool | None = None,
        check_id: str = "default",
    ) -> ComputeRunResult:
        """Run a verification/build command on a remote compute slot with failover and optional local fallback."""
        _ = (command, work_dir, subject_sha, preferred_host, required_capabilities, timeout_secs, env, fallback_local, check_id)
        return ComputeRunResult(ok=False, status="error", failure_domain="remote_env_error", output_tail="stub")

    def run_sharded_verification(
        self,
        command: str,
        work_dir: str,
        *,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        max_shards: int = 0,
        timeout_secs: int | None = None,
        fallback_local: bool | None = None,
        check_id: str = "default",
    ) -> ComputeRunResult:
        """Distribute a shardable test suite across multiple healthy remote compute nodes in parallel."""
        return self.run_command(
            command,
            work_dir,
            subject_sha=subject_sha,
            preferred_host=preferred_host,
            required_capabilities=required_capabilities,
            timeout_secs=timeout_secs,
            fallback_local=fallback_local,
            check_id=check_id,
        )

    def run_remote_ui_capture(
        self,
        policy: UiVerifyPolicy,
        *,
        work_dir: str,
        output_dir: str | Path,
        subject_sha: str = "",
        preferred_host: str = "auto",
        required_capabilities: Sequence[str] = (),
        env: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Run UI capture (Mode A/B) on a remote compute node and pull compact media artifacts back locally."""
        _ = (policy, work_dir, output_dir, subject_sha, preferred_host, required_capabilities, env)
        return {"ok": False, "host": "", "reason": "not implemented"}

    def to_verify_result(self, run: ComputeRunResult, *, check_id: str, command: str, subject_sha: str) -> VerifyResult:
        """Convert ComputeRunResult to a VerifyResult record."""
        return VerifyResult(
            check_id=check_id,
            command=command,
            subject_sha=subject_sha,
            status=run.status,
            exit_code=run.exit_code,
            duration_ms=run.duration_ms,
            output_tail=run.output_tail,
            env_fingerprint=run.env_fingerprint,
            host=run.host,
            cached=run.cached,
            failure_domain=run.failure_domain,
            failed_targets=list(run.failed_targets),
        )
