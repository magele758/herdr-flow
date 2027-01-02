#!/usr/bin/env python3
"""Zero-dependency staircase test runner (L0 / L1 / build-verify) for herdr-flow."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import traceback
from typing import Any
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent

TIERS: dict[str, tuple[str, ...]] = {
    "l0": (
        "tests.test_comms",
        "tests.test_resources",
        "tests.test_skill_rules",
        "tests.test_readme_sync",
        "tests.test_v1_driver_wait",
        "tests.test_worker_view_focus",
        "tests.test_viz_auto",
        "tests.test_graph",
        "tests.test_ledger",
        "tests.test_p0_batch2_controls",
        "tests.test_viz_wiring",
        "tests.test_bundler_and_opc.OpcContractTests",
        "tests.test_cli.CliTests",
        "tests.test_executor_abort",
        "tests.test_formations.RoutingTests",
        "tests.test_formations.AdaptHookWiringTests",
        "tests.test_memory.ScopeAndBoardTests",
        "tests.test_memory.VerdictTests",
        "tests.test_memory.SharedMemoryTests",
        "tests.test_qa_closeout.QaLoopTests",
        "tests.test_viz_tui.RendererTests",
        "tests.test_viz_tui.WatchTests",
        "tests.test_viz_web.HtmlTests",
        "tests.test_fleet.PerMachineConcurrencyTests",
        "tests.test_fleet.ProbeAndCapabilitiesTests",
        "tests.test_compute_pool",
        "tests.test_sre_contracts",
        "tests.test_sre_bridge",
        "tests.test_compute_pool_sre",
        "tests.test_config_ui_sre",
        "tests.test_cli_sre",
        "tests.test_fleet.SshControlAndWslWrapTests",
        "tests.test_fleet.ProbeNodeWslFallbackTests",
        "tests.test_fleet.RemoteTmuxExecutorWslTests",
        "tests.test_fleet.SyncFleetPathAndWslTests",
        "tests.test_generalization_guard",
        "tests.test_selftest",
        "tests.test_executor_manifest",
        "tests.test_adapt_observer",
        "tests.test_shadow_sandbox",
        "tests.test_model_stack",
        "tests.test_model_register",
        "tests.test_model_register_cli_ui",
        "tests.test_repo_rules",
        "tests.test_delivery",
        "tests.test_config_ui",
        "tests.test_retro",
        "tests.test_evolve_loop",
        "tests.test_cli_evolve_loop",
        "tests.test_evolve_briefing_injection",
        "tests.test_notify_sound",
        "tests.test_cli_sound",
        "tests.test_config_ui_sound",
        "tests.test_ui_verify",
        "tests.test_ui_review",
        "tests.test_ui_pipeline",
        "tests.test_ui_viz_media",
        "tests.test_ui_config",
        "tests.test_ui_cli",
        "tests.test_skydive_contracts",
        "tests.test_skydive_driver",
        "tests.test_ui_review_skydive",
        "tests.test_ui_verify_skydive",
        "tests.test_koto_driver",
        "tests.test_ui_verify_koto",
        "tests.test_ui_review_koto",
        "tests.test_prune",
        "tests.test_prune_evolve",
        "tests.test_agy_discovery",
        "tests.test_agy_switch",
        "tests.test_agy_switch_cli",
        "tests.test_agy_switch_e2e.AgySwitchE2ETests",
        "tests.test_workspace_hydration",
        "tests.test_turbo_mode",
        "tests.test_formal_verification",
        "tests.test_research",
        "tests.test_route_a_audit_upgrade",
        "tests.test_route_b_modular_worktree_gc",
    ),
    "l1": (
        "tests.test_formations.FormationTests",
        "tests.test_bundler_and_opc.BundlerTests",
        "tests.test_e2e_bundle_formations",
        "tests.test_agy_switch_e2e.BundledAgySwitchE2ETests",
        "tests.test_qa_closeout.CloseoutTests",
        "tests.test_fleet.GitBranchHubTests",
        "tests.test_fleet.RemoteTmuxExecutorTests",
        "tests.test_fleet.SyncFleetTests",
        "tests.test_worker_cleanup",
        "tests.test_worktree_gc",
        "tests.test_memory.GitSnapshotTests",
        "tests.test_herdr_mod",
        "tests.test_herdr_workers_mod",
        "tests.test_cli.ExecutorTests",
        "tests.test_viz_web.WebTests",
        "tests.test_viz_tui.PtyTests",
        "tests.test_generalization_guard",
    ),
}

_RAN_RE = re.compile(r"Ran\s+(\d+)\s+test")
_COUNT_RE = re.compile(r"\b(failures|errors|skipped)=(\d+)\b")


def _hosted_cli_override(key: str) -> bool:
    """Worker sessions export Claude/Codex routing vars that must not leak into tests."""
    if key in {
        "ANTHROPIC_MODEL",
        "ANTHROPIC_BASE_URL",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_REASONING_MODEL",
        "CLAUDE_CODE_SUBAGENT_MODEL",
    }:
        return True
    return key.startswith("ANTHROPIC_DEFAULT_")


@contextmanager
def _isolated_test_environment():
    # The checks can run inside an active worker. A ledger override takes
    # precedence over HFLOW_HOME, and inherited session IDs can reach live panes.
    with TemporaryDirectory(prefix="hflow-check-") as test_home:
        env = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("HFLOW_", "HC_")) and not _hosted_cli_override(key)
        }
        env["HFLOW_HOME"] = test_home
        env["HFLOW_SOUND"] = "0"
        with patch.dict(os.environ, env, clear=True):
            yield


def _ensure_paths() -> None:
    for p in (str(ROOT / "src"), str(ROOT)):
        if p not in sys.path:
            sys.path.insert(0, p)


def _run_target_inprocess(target: str, *, fail_fast: bool = False) -> dict[str, Any]:
    _ensure_paths()
    started = time.monotonic()
    saved_cwd = os.getcwd()
    buf = io.StringIO()
    try:
        os.chdir(ROOT)
        loader = unittest.TestLoader()
        suite = loader.loadTestsFromName(target)
        runner = unittest.TextTestRunner(stream=buf, verbosity=1, failfast=fail_fast)
        with redirect_stdout(buf), redirect_stderr(buf):
            result = runner.run(suite)
        dur = int((time.monotonic() - started) * 1000)
        ok = result.wasSuccessful()
        return {
            "target": target,
            "ok": ok,
            "tests": result.testsRun,
            "failures": len(result.failures),
            "errors": len(result.errors),
            "skipped": len(result.skipped),
            "duration_ms": dur,
            "output": "" if ok else buf.getvalue()[-4000:],
        }
    except Exception:
        dur = int((time.monotonic() - started) * 1000)
        return {
            "target": target,
            "ok": False,
            "tests": 0,
            "failures": 0,
            "errors": 1,
            "skipped": 0,
            "duration_ms": dur,
            "output": traceback.format_exc()[-4000:],
        }
    finally:
        try:
            os.chdir(saved_cwd)
        except OSError:
            pass


def _run_target_subprocess(target: str, *, fail_fast: bool = False) -> dict[str, Any]:
    started = time.monotonic()
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    src_path = str(ROOT / "src")
    env["PYTHONPATH"] = f"{src_path}:{existing_pp}" if existing_pp else src_path
    cmd = [sys.executable, "-m", "unittest"]
    if fail_fast:
        cmd.append("-f")
    cmd.append(target)

    target_timeout = 300
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(ROOT),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=target_timeout,
            check=False,
        )
        out = proc.stdout or ""
        ok = proc.returncode == 0
    except subprocess.TimeoutExpired as exc:
        dur = int((time.monotonic() - started) * 1000)
        return {
            "target": target,
            "ok": False,
            "tests": 0,
            "failures": 0,
            "errors": 1,
            "skipped": 0,
            "duration_ms": dur,
            "output": f"Target timed out after {target_timeout}s: {exc}",
        }

    dur = int((time.monotonic() - started) * 1000)
    ran_m = _RAN_RE.search(out)
    tests = int(ran_m.group(1)) if ran_m else 0
    counts = {"failures": 0, "errors": 0, "skipped": 0}
    for key, val in _COUNT_RE.findall(out):
        counts[key] = int(val)
    if not ok and counts["failures"] == 0 and counts["errors"] == 0:
        counts["errors"] = 1

    return {
        "target": target,
        "ok": ok,
        "tests": tests,
        "failures": counts["failures"],
        "errors": counts["errors"],
        "skipped": counts["skipped"],
        "duration_ms": dur,
        "output": "" if ok else out[-4000:],
    }


def run_tier(tier: str, *, jobs: int = 1, fail_fast: bool = False) -> dict[str, Any]:
    """Run all unittest targets registered under `tier` (`l0` or `l1`)."""
    if tier not in TIERS:
        raise ValueError(f"Unknown tier: {tier!r}. Expected one of {sorted(TIERS)}")
    targets = TIERS[tier]
    started = time.monotonic()
    results_by_target: dict[str, dict[str, Any]] = {}

    if jobs <= 1:
        for target in targets:
            res = _run_target_inprocess(target, fail_fast=fail_fast)
            results_by_target[target] = res
            if fail_fast and not res["ok"]:
                break
    else:
        max_workers = max(1, min(jobs, len(targets)))
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = {pool.submit(_run_target_subprocess, t, fail_fast=fail_fast): t for t in targets}
            for fut in as_completed(futs):
                res = fut.result()
                results_by_target[res["target"]] = res
                if fail_fast and not res["ok"]:
                    for pending in futs:
                        pending.cancel()
                    break

    ordered = [results_by_target[t] for t in targets if t in results_by_target]
    duration_ms = int((time.monotonic() - started) * 1000)
    return {
        "tier": tier,
        "ok": all(r["ok"] for r in ordered) and len(ordered) == len(targets),
        "jobs": jobs,
        "duration_ms": duration_ms,
        "tests": sum(r["tests"] for r in ordered),
        "failures": sum(r["failures"] for r in ordered),
        "errors": sum(r["errors"] for r in ordered),
        "skipped": sum(r["skipped"] for r in ordered),
        "targets": ordered,
    }


def run_build_verify() -> dict[str, Any]:
    """Build standalone dist/hflow --verify and exercise its built-in offline selftest."""
    started = time.monotonic()
    dist_bin = ROOT / "dist" / "hflow"
    steps: list[dict[str, Any]] = []

    def _step(name: str, cmd: list[str], *, clean_env: bool = False) -> bool:
        t0 = time.monotonic()
        env = os.environ.copy()
        if clean_env:
            env.pop("PYTHONPATH", None)
            env.pop("PYTHONHOME", None)
        proc = subprocess.run(
            cmd,
            cwd=str(ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=60,
            check=False,
        )
        ok = proc.returncode == 0
        steps.append(
            {
                "step": name,
                "ok": ok,
                "returncode": proc.returncode,
                "duration_ms": int((time.monotonic() - t0) * 1000),
                "output": "" if ok else (proc.stdout or "")[-2000:],
            }
        )
        return ok

    ok = _step("build.py --verify", [sys.executable, str(ROOT / "scripts" / "build.py"), "--out", str(dist_bin), "--verify", "--json"])
    if ok:
        ok = _step("dist/hflow selftest --tier l0", [str(dist_bin), "selftest", "--tier", "l0", "--json"], clean_env=True)
    if ok:
        ok = _step("dist/hflow selftest --tier l1", [str(dist_bin), "selftest", "--tier", "l1", "--json"], clean_env=True)

    return {
        "ok": ok,
        "duration_ms": int((time.monotonic() - started) * 1000),
        "steps": steps,
    }


def _format_human(summary: dict[str, Any]) -> str:
    lines: list[str] = []
    for tier_name, tier_data in summary["tiers"].items():
        lines.append(
            f"=== Tier {tier_name.upper()} (jobs={tier_data['jobs']}, "
            f"{tier_data['tests']} tests in {tier_data['duration_ms']}ms) ==="
        )
        for item in tier_data["targets"]:
            tag = "PASS" if item["ok"] else "FAIL"
            skip_s = f", skip={item['skipped']}" if item["skipped"] else ""
            lines.append(
                f"  [{tag}] {item['target']:<48} {item['tests']:>3} tests  {item['duration_ms']:>5}ms{skip_s}"
            )
            if not item["ok"] and item.get("output"):
                lines.append("    --- output ---")
                for out_ln in item["output"].strip().splitlines()[-20:]:
                    lines.append(f"    {out_ln}")

    bv = summary.get("build_verify")
    if bv is not None:
        lines.append(f"=== Build Verify ({bv['duration_ms']}ms) ===")
        for st in bv["steps"]:
            tag = "PASS" if st["ok"] else "FAIL"
            lines.append(f"  [{tag}] {st['step']:<48} rc={st['returncode']}  {st['duration_ms']:>5}ms")
            if not st["ok"] and st.get("output"):
                for out_ln in st["output"].strip().splitlines()[-15:]:
                    lines.append(f"    {out_ln}")

    verdict = "PASS" if summary["ok"] else "FAIL"
    lines.append(
        f"\nStaircase Summary [{summary['tier']}]: {verdict} — "
        f"{summary['total_tests']} tests, {summary['total_failures']} failures, "
        f"{summary['total_errors']} errors, {summary['total_skipped']} skipped "
        f"in {summary['duration_ms']}ms"
    )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Staircase test runner for herdr-flow (L0 / L1)")
    parser.add_argument("--tier", choices=("l0", "l1", "all"), default="l0")
    parser.add_argument("--jobs", type=int, default=None, help="Worker count (default: 1 for L0, min(4, cpu) for L1)")
    parser.add_argument("--fail-fast", action="store_true", help="Stop immediately on first failing target/tier")
    parser.add_argument("--build-verify", action="store_true", help="Build dist/hflow --verify and run standalone offline selftests")
    parser.add_argument("--json", action="store_true", help="Emit machine-readable JSON report")
    args = parser.parse_args(argv)

    started = time.monotonic()
    tiers_to_run = ("l0", "l1") if args.tier == "all" else (args.tier,)
    tiers_out: dict[str, dict[str, Any]] = {}
    overall_ok = True

    build_verify_out: dict[str, Any] | None = None
    with _isolated_test_environment():
        for t in tiers_to_run:
            default_jobs = 1 if t == "l0" else min(4, os.cpu_count() or 2)
            jobs = args.jobs if args.jobs is not None else default_jobs
            res = run_tier(t, jobs=jobs, fail_fast=args.fail_fast)
            tiers_out[t] = res
            if not res["ok"]:
                overall_ok = False
                if args.fail_fast or args.tier == "all":
                    break

        if args.build_verify and (overall_ok or not args.fail_fast):
            build_verify_out = run_build_verify()
            if not build_verify_out["ok"]:
                overall_ok = False

    summary = {
        "ok": overall_ok,
        "tier": args.tier,
        "duration_ms": int((time.monotonic() - started) * 1000),
        "total_tests": sum(d["tests"] for d in tiers_out.values()),
        "total_failures": sum(d["failures"] for d in tiers_out.values()),
        "total_errors": sum(d["errors"] for d in tiers_out.values()),
        "total_skipped": sum(d["skipped"] for d in tiers_out.values()),
        "tiers": tiers_out,
        "build_verify": build_verify_out,
    }

    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print(_format_human(summary))
    return 0 if overall_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
