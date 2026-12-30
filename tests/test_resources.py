import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from hflow.contracts import (
    ComputeNodeStatus,
    ComputeRunResult,
    FleetNode,
    RunnerHealth,
    RunnerProfile,
    RunnerTelemetryStats,
)
from hflow.resources import (
    ResourceManager,
    _clean_git_tree_sha,
    _verify_cache_cwd_key,
    filter_quality_runners,
    runner_tier,
    spread_runners_by_bucket,
)
from hflow import v1_driver


class FakeLedger:
    def __init__(self):
        self.health = {}
        self.saved_checks = []

    def get_runner_health(self, runner_id, host_id="local"):
        return self.health.get((runner_id, host_id))

    def upsert_runner_health(self, health):
        self.health[health.runner_id, health.host_id] = health

    def save_verify_result(self, run_id, task_id, attempt_id, result):
        self.saved_checks.append((run_id, task_id, attempt_id, result))


class ResourceTestCase(unittest.TestCase):
    def setUp(self):
        self.ledger = FakeLedger()
        # Reset detection independently of local CLI installs, inheriting the
        # true resolver and tier mappings for both compatibility modes.
        unified_patch = patch.object(v1_driver, "cursor_agent_is_unified", return_value=False)
        self.unified = unified_patch.start()
        self.addCleanup(unified_patch.stop)
        temp_home = tempfile.TemporaryDirectory()
        self.addCleanup(temp_home.cleanup)
        env_patch = patch.dict(os.environ, {
            "HFLOW_HOME": temp_home.name,
            "HOME": temp_home.name,
        })
        env_patch.start()
        self.addCleanup(env_patch.stop)
        for key in (
            "HFLOW_AGY_MODEL",
            "HFLOW_CURSOR_MODELS_JSON",
            "HFLOW_CURSOR_UNIFIED_MODELS_JSON",
            "CLAUDE_CONFIG_DIR",
            "ANTHROPIC_MODEL",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_DEFAULT_OPUS_MODEL",
            "ANTHROPIC_DEFAULT_SONNET_MODEL",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL",
            "ANTHROPIC_DEFAULT_FABLE_MODEL",
            "ANTHROPIC_REASONING_MODEL",
            "ANTHROPIC_SMALL_FAST_MODEL",
            "CLAUDE_CODE_SUBAGENT_MODEL",
            "HFLOW_COMPUTE_POOL",
            "HFLOW_VERIFY_HOST",
            "HFLOW_UI_HOST",
        ):
            os.environ.pop(key, None)
        self.resources = ResourceManager(self.ledger)

    def seed_healthy(self, *runner_ids):
        for runner_id in runner_ids:
            self.ledger.upsert_runner_health(RunnerHealth(runner_id, status="healthy"))


class RunnerProfilesAndCommandsTests(ResourceTestCase):
    def test_builtin_families_and_quotas(self):
        expected_families = {
            "codex": "openai", "claude": "claude", "agy": "gemini", "grok": "grok",
            "cursor-high": "claude", "cursor-mid": "grok", "cursor-sonnet": "claude",
            "cursor-low": "grok", "cursor-glm": "glm", "omp": "grok", "glm-5.3": "glm",
            "mock": "mock",
        }
        for unified in (False, True):
            with self.subTest(unified=unified):
                self.unified.return_value = unified
                profiles = self.resources.builtin_profiles()
                self.assertEqual({name: p.model_family for name, p in profiles.items()}, expected_families)
                self.assertEqual(profiles["omp"].quota_bucket, "xai-grok")
                self.assertEqual(profiles["grok"].quota_bucket, "xai-grok")
                self.assertEqual(profiles["codex"].quota_bucket, "openai")
                self.assertEqual(profiles["claude"].quota_bucket, "anthropic")
                self.assertEqual(profiles["agy"].quota_bucket, "google-agy")
                for name in expected_families:
                    if name.startswith("cursor-"):
                        self.assertEqual(profiles[name].quota_bucket, "cursor")
                        self.assertEqual(profiles[name].binary, "cursor-agent")

    def test_dynamic_model_families_follow_models_not_runners(self):
        cases = {
            "cursor:gateway/vendor/claude-sonnet-4": "claude",
            "cursor:gateway/vendor/grok-4.7-fast": "grok",
            "cursor:gateway/vendor/GLM-5.2": "glm",
            "cursor:gateway/vendor/gpt-5": "openai",
            "omp:xai-oauth/grok-4.7": "grok",
            "omp:zai-org/GLM-5.3": "glm",
            "omp:openrouter/deepseek/deepseek-v4": "deepseek",
            "agy:gemini-4-neon-xhigh": "gemini",
            "claude:sonnet": "claude",
            "grok:gateway/vendor/grok-4.7@500k": "grok",
        }
        blocked = "grok:gateway/vendor/claude-sonnet-4"
        self.seed_healthy(*cases, blocked)
        profiles = self.resources.healthy_runners([*cases, blocked])
        self.assertEqual({p.id: p.model_family for p in profiles}, cases)
        self.assertNotIn(blocked, {p.id for p in profiles})

    def test_explicit_claude_alias_keeps_catalog_proxy_family(self):
        from hflow.model_stack import CatalogSnapshot, CliCatalogEntry, ModelStack, parse_model_attributes

        for family in ("openai", "glm"):
            with self.subTest(family=family):
                sonnet = parse_model_attributes("claude", "sonnet", family=family)
                catalog = CatalogSnapshot(clis={
                    "claude": CliCatalogEntry(
                        binary="claude", ok=True, default_model="sonnet", models=[sonnet],
                    ),
                })
                stack = ModelStack(config={}, env={}, catalog=catalog)
                resources = ResourceManager(self.ledger, model_stack_instance=stack)
                profile = resources._profile("claude:sonnet")
                self.assertIsNotNone(profile)
                self.assertEqual(profile.model_id, "sonnet")
                self.assertEqual(profile.model_family, family)

    def test_cold_start_claude_alias_uses_isolated_proxy_settings(self):
        home = Path(os.environ["HOME"])
        claude_dir = home / ".claude"
        claude_dir.mkdir()
        (claude_dir / "settings.json").write_text(json.dumps({"env": {
            "ANTHROPIC_BASE_URL": "https://proxy.example",
            "ANTHROPIC_DEFAULT_SONNET_MODEL": "glm-5",
        }}), encoding="utf-8")
        profile = self.resources._profile("claude:sonnet")
        self.assertIsNotNone(profile)
        self.assertEqual(profile.model_id, "sonnet")
        self.assertEqual(profile.model_family, "glm")

    def test_agy_uses_own_cli_and_model_override(self):
        prompt = "Summarize this source"
        self.assertEqual(
            self.resources.build_headless_cmd("agy", prompt),
            ["agy", "--dangerously-skip-permissions", f"--print={prompt}"],
        )
        dashed = "--dangerously-skip-permissions-not-a-flag"
        self.assertEqual(
            self.resources.build_headless_cmd("agy", dashed),
            ["agy", "--dangerously-skip-permissions", f"--print={dashed}"],
        )
        os.environ["HFLOW_AGY_MODEL"] = "gemini-default"
        self.assertEqual(
            self.resources.build_headless_cmd("agy", prompt),
            ["agy", "--dangerously-skip-permissions", "--model", "gemini-default", f"--print={prompt}"],
        )
        self.assertEqual(
            self.resources.build_headless_cmd("agy:gemini-explicit", prompt),
            ["agy", "--dangerously-skip-permissions", "--model", "gemini-explicit", f"--print={prompt}"],
        )

    def test_codex_readonly_and_claude_readonly(self):
        cmd = self.resources.build_headless_cmd("codex", "Inspect", readonly=True)
        self.assertEqual(cmd[0], "codex")
        self.assertIn("exec", cmd)
        self.assertEqual(cmd[cmd.index("--sandbox") + 1], "read-only")
        self.assertFalse(any("bypass" in arg for arg in cmd))
        cmd = self.resources.build_headless_cmd("claude:sonnet", "Inspect", readonly=True)
        self.assertEqual(cmd[cmd.index("--permission-mode") + 1], "plan")
        self.assertEqual(cmd[cmd.index("--model") + 1], "sonnet")
        self.assertNotIn("--dangerously-skip-permissions", cmd)
        cmd = self.resources.build_headless_cmd("agy:gemini-4-carbon-low", "Inspect", readonly=True)
        self.assertEqual(cmd[0], "agy")
        self.assertEqual(cmd[cmd.index("--mode") + 1], "plan")
        self.assertIn("--sandbox", cmd)
        self.assertEqual(cmd[cmd.index("--model") + 1], "gemini-4-carbon-low")
        self.assertIn("--print=Inspect", cmd)
        self.assertNotIn("--dangerously-skip-permissions", cmd)
        with self.assertRaises(ValueError):
            self.resources.build_headless_cmd("grok", "Inspect", readonly=True)

    def test_cursor_legacy_and_unified_commands(self):
        legacy = self.resources.build_headless_cmd("cursor-mid", "Inspect")
        self.assertEqual(legacy[0], "cursor-agent")
        self.assertIn("--print", legacy)
        self.assertIn("--trust", legacy)
        self.assertEqual(legacy[legacy.index("--model") + 1], v1_driver.CURSOR_TIER_MODELS["cursor-mid"])
        legacy_readonly = self.resources.build_headless_cmd("cursor-mid", "Inspect", readonly=True)
        self.assertEqual(legacy_readonly[legacy_readonly.index("--mode") + 1], "ask")
        self.assertNotIn("--force", legacy_readonly)
        self.unified.return_value = True
        unified = self.resources.build_headless_cmd("cursor-mid", "Inspect")
        self.assertIn("--single=Inspect", unified)
        self.assertIn("--no-plan", unified)
        self.assertNotIn("--trust", unified)
        self.assertEqual(unified[unified.index("--model") + 1], v1_driver.CURSOR_UNIFIED_TIER_MODELS["cursor-mid"])
        glm = self.resources.build_headless_cmd("cursor-glm", "Inspect")
        glm_profile = self.resources.builtin_profiles()["cursor-glm"]
        self.assertEqual(glm[glm.index("--model") + 1], glm_profile.model_id)
        self.assertIn("glm", glm_profile.model_id.lower())

    def test_cursor_headless_reasoning_effort_requires_unified_support(self):
        cases = (
            ("cursor-mid", True, True, "xhigh"),
            ("cursor:gateway/vendor/grok-4.7@500k", True, True, "xhigh"),
            ("cursor-mid", True, False, None),
            ("cursor:gateway/vendor/grok-4.7@500k", False, True, None),
            ("cursor:gateway/grok/claude-sonnet-5-5@500k", True, True, None),
        )
        for runner, unified, supported, expected in cases:
            with self.subTest(runner=runner, unified=unified, supported=supported), patch.object(
                v1_driver, "cursor_agent_supports_reasoning_effort", return_value=supported,
            ):
                self.unified.return_value = unified
                cmd = self.resources.build_headless_cmd(runner, "Inspect")
                if expected is None:
                    self.assertNotIn("--reasoning-effort", cmd)
                else:
                    self.assertEqual(cmd.count("--reasoning-effort"), 1)
                    self.assertEqual(cmd[cmd.index("--reasoning-effort") + 1], expected)

    def test_cursor_headless_preserves_configured_effort(self):
        from hflow.model_stack import ModelStack

        stack = ModelStack(config={"executors": {"cursor-agent": {"extra_args": ["--effort=high"]}}})
        resources = ResourceManager(self.ledger, model_stack_instance=stack)
        self.unified.return_value = True
        with patch.object(v1_driver, "cursor_agent_supports_reasoning_effort", return_value=True):
            cmd = resources.build_headless_cmd("cursor-mid", "Inspect")
        self.assertIn("--effort=high", cmd)
        self.assertNotIn("--reasoning-effort", cmd)

    def test_grok_omp_glm_mock_and_invalid_commands(self):
        grok = self.resources.build_headless_cmd("grok", "--literal prompt")
        self.assertEqual(grok[0], "grok")
        self.assertIn("--single=--literal prompt", grok)
        self.assertEqual(grok[grok.index("--model") + 1], "grok-4.7@500k")
        self.assertEqual(grok[grok.index("--reasoning-effort") + 1], "xhigh")
        omp = self.resources.build_headless_cmd("omp", "Inspect")
        self.assertEqual(omp[0], "omp")
        self.assertIn("--print", omp)
        self.assertIn("grok", omp[omp.index("--model") + 1])
        glm = self.resources.build_headless_cmd("glm-5.3", "Inspect")
        self.assertEqual(glm[0], "omp")
        self.assertEqual(glm[glm.index("--model") + 1], "zai-org/GLM-5.3")
        self.assertEqual(self.resources.build_headless_cmd("mock", "hello")[0], sys.executable)
        for name in ("absent", "agy:", "codex:--bad"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.resources.build_headless_cmd(name, "Inspect")


class RunnerHealthTests(ResourceTestCase):
    def test_runtime_failure_domains_status_and_backoff(self):
        cases = [
            ("Unknown option --force", "cli_compat", "blocked", 1800),
            ("plan model not specified", "cli_compat", "blocked", 1800),
            ("Authentication required", "auth", "blocked", 900),
            ("Your session has expired", "auth", "blocked", 900),
            ("Choose a sign-in method", "auth", "blocked", 900),
            ("HTTP 401 Unauthorized", "auth", "blocked", 900),
            ("sign_in_unrenewed", "auth", "blocked", 900),
            ("No API key found", "missing_key", "blocked", 1800),
            ("HTTP 401 invalid API key", "missing_key", "blocked", 1800),
            ("HTTP 429 Too Many Requests", "rate_limit", "degraded", 180),
            ("rate limit hit", "rate_limit", "degraded", 180),
            ("quota exceeded", "rate_limit", "degraded", 180),
            ("Connection failed", "network", "degraded", 30),
            ("connection timed out", "network", "degraded", 30),
            ("connection reset", "network", "degraded", 30),
        ]
        with patch("hflow.resources.time.time", return_value=10_000):
            for reason, domain, status, seconds in cases:
                with self.subTest(reason=reason):
                    health = self.resources.record_runtime_failure("codex", reason, host_id="ubuntu")
                    self.assertEqual((health.failure_domain, health.status, health.retry_after),
                                     (domain, status, 10_000 + seconds))
                    self.assertEqual(health.reason, reason)
                    self.assertFalse(health.is_usable())
                    self.assertIs(self.ledger.get_runner_health("codex", "ubuntu"), health)
                    self.assertIsNone(self.ledger.get_runner_health("codex"))

    def test_cached_health_expiry_and_forced_probe(self):
        resources = ResourceManager(self.ledger, health_ttl_secs=60)
        cached = RunnerHealth("codex", status="healthy", checked_at=100)
        self.ledger.upsert_runner_health(cached)
        help_text = b"  --sandbox <MODE>\n  --json\n  -m, --model <MODEL>\n"
        with patch("hflow.resources.time.time", return_value=120) as now, \
                patch("hflow.resources.shutil.which", return_value="/bin/codex") as which, \
                patch("hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess([], 0, help_text)) as run:
            self.assertIs(resources.probe_runner_health("codex"), cached)
            which.assert_not_called()
            run.assert_not_called()
            self.assertIsNot(resources.probe_runner_health("codex", force=True), cached)
            self.assertEqual(run.call_args.args[0], ["/bin/codex", "exec", "--help"])
            now.return_value = 180
            self.assertTrue(resources.probe_runner_health("codex").is_usable())
            self.assertEqual(run.call_count, 2)

    def test_backoff_survives_ttl_and_probes_after_blocked_expiry(self):
        resources = ResourceManager(self.ledger, health_ttl_secs=10)
        with patch("hflow.resources.time.time", return_value=100) as now, \
                patch("hflow.resources.shutil.which", return_value=sys.executable) as which:
            blocked = resources.record_runtime_failure("mock", "Authentication required")
            now.return_value = 111
            self.assertEqual(resources.healthy_runners(["mock"]), [])
            self.assertIs(resources.probe_runner_health("mock"), blocked)
            which.assert_not_called()
            now.return_value = 1000
            self.assertEqual([p.id for p in resources.healthy_runners(["mock"])], ["mock"])
            which.assert_called_once_with(sys.executable)

    def test_degraded_runner_returns_after_retry(self):
        with patch("hflow.resources.time.time", return_value=100) as now, \
                patch("hflow.resources.shutil.which") as which:
            self.resources.record_runtime_failure("grok", "rate limit")
            self.assertEqual(self.resources.healthy_runners(["grok"]), [])
            now.return_value = 280
            self.assertEqual([p.id for p in self.resources.healthy_runners(["grok"])], ["grok"])
            which.assert_not_called()

    def test_missing_binary_and_precise_help_flag_detection(self):
        with patch("hflow.resources.shutil.which", return_value=None):
            result = self.resources.probe_runner_health("agy")
        self.assertEqual(result.status, "blocked")
        self.assertIn("Executable not found: agy", result.reason)
        with patch("hflow.resources.shutil.which", return_value="/bin/agy"), \
                patch("hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 0, b"--print-timeout --dangerously-skip-permissions --mode --sandbox --model",
                )):
            result = self.resources.probe_runner_health("agy", force=True)
        self.assertEqual(result.failure_domain, "cli_compat")
        self.assertIn("missing --print", result.reason)

    def test_healthy_agy_warns_only_without_explicit_model(self):
        text = b"--print --dangerously-skip-permissions --mode --sandbox --model"
        with patch("hflow.resources.shutil.which", return_value="/bin/agy"), \
                patch("hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess([], 0, text)):
            result = self.resources.probe_runner_health("agy")
            self.assertTrue(result.is_usable())
            self.assertIn("HFLOW_AGY_MODEL", result.reason)
            self.assertEqual(self.resources.probe_runner_health("agy:gemini-pro").reason, "")
            os.environ["HFLOW_AGY_MODEL"] = "gemini-pro"
            self.assertEqual(self.resources.probe_runner_health("agy", force=True).reason, "")
        with patch("hflow.resources.shutil.which", return_value="/bin/agy"), \
                patch("hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 0, b"--print --dangerously-skip-permissions --model",
                )):
            missing_ro = self.resources.probe_runner_health("agy", force=True)
            self.assertEqual(missing_ro.failure_domain, "cli_compat")
            self.assertIn("--mode", missing_ro.reason)
            self.assertIn("--sandbox", missing_ro.reason)

    def test_cursor_flags_and_model_listing_for_both_modes(self):
        for unified, flags in [
            (False, b"--print --trust --approve-mcps --mode --force --sandbox --model"),
            (True, b"--single --always-approve --permission-mode --sandbox --no-plan --model"),
            (True, b"--single --always-approve --permission-mode --sandbox --no-plan --model --reasoning-effort"),
        ]:
            with self.subTest(unified=unified, flags=flags):
                self.unified.return_value = unified
                model_id = v1_driver.resolve_cursor_model("cursor-mid")
                help_result = subprocess.CompletedProcess([], 0, flags)
                model_result = subprocess.CompletedProcess([], 0, f"Available models:\n  * {model_id} (default)".encode())
                mismatch = subprocess.CompletedProcess([], 0, f"- {model_id}-other".encode())
                with patch("hflow.resources.shutil.which", return_value="/bin/cursor-agent"), \
                        patch("hflow.resources.subprocess.run",
                              side_effect=[help_result, model_result, help_result, mismatch]) as run:
                    self.assertTrue(self.resources.probe_runner_health("cursor-mid", force=True).is_usable())
                    result = self.resources.probe_runner_health("cursor-mid", force=True)
                    self.assertEqual(result.status, "blocked")
                    self.assertIn(model_id, result.reason)
                    self.assertEqual(run.call_args.args[0], ["/bin/cursor-agent", "--list-models"])

    def test_probe_all_runners_propagates_force(self):
        profile_ids = self.resources.builtin_profiles().keys()
        with patch.object(
            self.resources, "probe_runner_health",
            side_effect=lambda runner_id, **_: RunnerHealth(runner_id, status="healthy"),
        ) as probe:
            self.assertEqual(self.resources.probe_all_runners(force=True).keys(), profile_ids)
            self.assertTrue(all(call.kwargs == {"force": True} for call in probe.call_args_list))


class RunnerSelectionTests(ResourceTestCase):
    def test_strict_heterogeneous_uses_real_families(self):
        self.seed_healthy("grok", "omp", "cursor-mid", "omp:zai-org/GLM-5.3")
        same = ["grok", "omp", "cursor-mid"]
        self.assertIsNone(self.resources.select_heterogeneous_runner("grok", candidates=same))
        self.assertEqual(self.resources.select_heterogeneous_runner(
            "grok", candidates=same, strict_heterogeneous=False,
        ).id, "omp")
        self.assertEqual(self.resources.select_heterogeneous_runner(
            "grok", candidates=[*same, "omp:zai-org/GLM-5.3"],
        ).id, "omp:zai-org/GLM-5.3")
        self.assertIsNone(self.resources.select_heterogeneous_runner("omp", candidates=["grok"]))

    def test_race_requires_two_families_unless_explicitly_relaxed(self):
        self.seed_healthy("grok", "omp", "cursor-mid", "claude", "cursor-sonnet")
        same = ["grok", "omp", "cursor-mid"]
        mixed = [*same, "claude", "cursor-sonnet"]
        self.assertEqual(self.resources.select_race_runners(same), [])
        self.assertEqual([p.id for p in self.resources.select_race_runners(same, allow_same_family=True)], same)
        self.assertEqual([p.id for p in self.resources.select_race_runners(mixed)], ["grok", "claude"])
        self.assertEqual([p.id for p in self.resources.select_race_runners(mixed, allow_same_family=True)],
                         ["grok", "claude", "omp"])
        self.assertEqual(self.resources.select_race_runners(["grok", "grok"], allow_same_family=True), [])
        self.assertEqual(self.resources.select_race_runners(mixed, count=1), [])

    def test_unknown_models_are_not_evidence_of_heterogeneity(self):
        self.seed_healthy("grok", "cursor:proxy/unnamed", "omp:proxy/untagged")
        self.assertEqual(self.resources.select_race_runners(
            ["grok", "cursor:proxy/unnamed", "omp:proxy/untagged"],
        ), [])
        self.assertIsNone(self.resources.select_heterogeneous_runner(
            "cursor:proxy/unnamed", candidates=["grok"],
        ))

    def test_filters_readonly_family_and_empty_candidates(self):
        self.seed_healthy("codex", "agy", "grok", "claude")
        result = self.resources.healthy_runners(
            ["codex", "agy", "grok", "claude"], require_readonly=True, exclude_families={"claude"},
        )
        self.assertEqual([p.id for p in result], ["codex", "agy"])
        self.assertEqual(self.resources.healthy_runners([]), [])

    def test_remote_cli_admission_without_local_binary_and_by_host(self):
        nodes = [
            FleetNode("local", "local", online=True, is_local=True, available_clis=["codex"]),
            FleetNode("remote", "remote", online=True, available_clis=["agy"]),
            FleetNode("offline", "offline", online=False, available_clis=["grok"]),
        ]
        resources = self.resources
        with patch("hflow.resources.shutil.which", return_value=None) as which:
            result = resources.healthy_runners(["codex", "agy", "grok"], fleet_nodes=nodes)
            self.assertEqual([p.id for p in result], ["agy"])
            which.assert_called_once_with("codex")
            resources.record_runtime_failure("agy", "401", host_id="remote")
            self.assertEqual(resources.healthy_runners(["agy"], fleet_nodes=nodes), [])
            nodes.append(FleetNode("another", "another", online=True, available_clis=["agy"]))
            self.assertEqual([p.id for p in resources.healthy_runners(["agy"], fleet_nodes=nodes)], ["agy"])
            self.assertEqual(resources.healthy_runners(["agy"], fleet_nodes=[]), [])


class TierAndSpreadTests(ResourceTestCase):
    def _write_config(self, payload: dict) -> None:
        (Path(os.environ["HFLOW_HOME"]) / "config.json").write_text(
            json.dumps(payload),
            encoding="utf-8",
        )

    def test_effective_slot_tier_promotes_cursor_mid_across_profile_spread_and_selection(self):
        self._write_config({
            "model_stack": {
                "tiers": {"high": ["cursor-mid", "codex", "agy", "cursor-high"]},
                "slots": {"cursor-mid": {"tier": "mid"}},
            },
        })

        self.assertEqual(runner_tier("cursor-mid"), "high")
        self.assertEqual(runner_tier("cursor"), "high")
        self.assertEqual(runner_tier("cursor-mid:custom"), "high")

        low_profiles = {
            "cursor-mid": RunnerProfile(
                id="cursor-mid",
                adapter="headless",
                binary="cursor-agent",
                model_id="grok-4.7-xhigh",
                model_family="grok",
                tier="low",
                quota_bucket="cursor",
            ),
        }
        self.assertEqual(runner_tier("cursor-mid", low_profiles), "low")

        blank_tier_profiles = {
            "cursor-mid": RunnerProfile(
                id="cursor-mid",
                adapter="headless",
                binary="cursor-agent",
                model_id="grok-4.7-xhigh",
                model_family="grok",
                tier="",
                quota_bucket="cursor",
            ),
        }
        self.assertEqual(runner_tier("cursor-mid", blank_tier_profiles), "high")

        profile = self.resources._profile("cursor-mid")
        self.assertIsNotNone(profile)
        self.assertEqual(profile.tier, "high")

        high_candidates = ["cursor-mid", "codex", "agy", "cursor-high"]
        self.assertEqual(
            spread_runners_by_bucket(high_candidates, preserve_tier_order=True),
            high_candidates,
        )
        resolved_profiles = {rid: self.resources._profile(rid) for rid in high_candidates}
        self.assertTrue(all(p is not None for p in resolved_profiles.values()))
        self.assertEqual(
            spread_runners_by_bucket(
                high_candidates,
                profiles=resolved_profiles,
                preserve_tier_order=True,
            ),
            high_candidates,
        )

        mixed_candidates = ["grok", "cursor-mid", "codex", "agy", "cursor-high"]
        expected_mixed = ["cursor-mid", "codex", "agy", "cursor-high", "grok"]
        self.assertEqual(
            spread_runners_by_bucket(mixed_candidates, preserve_tier_order=True),
            expected_mixed,
        )
        grok_profile = self.resources._profile("grok")
        self.assertIsNotNone(grok_profile)
        self.assertEqual(
            spread_runners_by_bucket(
                mixed_candidates,
                profiles={**resolved_profiles, "grok": grok_profile},
                preserve_tier_order=True,
            ),
            expected_mixed,
        )

        quality_ranked = filter_quality_runners(mixed_candidates, allow_low_tier=False)
        self.assertEqual(quality_ranked[:4], high_candidates)
        self.assertEqual(quality_ranked[-1], "grok")

        self.seed_healthy("grok", "cursor-mid", "codex", "agy", "cursor-high")
        self.assertEqual(
            [
                p.id
                for p in self.resources.select_race_runners(
                    ["grok", "cursor-mid", "codex"],
                    count=3,
                    exclude_low_tier=True,
                )
            ],
            ["cursor-mid", "codex"],
        )
        self.assertEqual(
            [
                p.id
                for p in self.resources.select_race_runners(
                    ["grok", "cursor-mid", "codex"],
                    count=3,
                    allow_same_family=True,
                    exclude_low_tier=True,
                )
            ],
            ["cursor-mid", "codex", "grok"],
        )

    def test_slot_tier_override_without_tiers_section_remains_effective(self):
        self._write_config({
            "model_stack": {
                "slots": {"claude": {"tier": "low"}},
            },
        })

        self.assertEqual(runner_tier("claude"), "low")
        self.assertEqual(runner_tier("claude:sonnet"), "low")

        profile = self.resources._profile("claude")
        self.assertIsNotNone(profile)
        self.assertEqual(profile.tier, "low")

        self.assertEqual(
            spread_runners_by_bucket(["claude", "codex", "grok"], preserve_tier_order=True),
            ["codex", "grok", "claude"],
        )
        self.assertEqual(
            filter_quality_runners(["claude", "codex", "agy"], allow_low_tier=False),
            ["codex", "agy"],
        )

    def test_filter_quality_runners_ranks_degraded_after_non_degraded_within_tier(self):
        stats_telemetry = {
            "codex": RunnerTelemetryStats("codex", total=6, reliability=0.95, degraded=True),
            "agy": RunnerTelemetryStats("agy", total=6, reliability=0.75, degraded=False),
            "grok": RunnerTelemetryStats("grok", total=6, reliability=0.99, degraded=False),
        }
        self.assertEqual(
            filter_quality_runners(["codex", "agy", "grok"], telemetry=stats_telemetry),
            ["agy", "codex", "grok"],
        )

        dict_telemetry = {
            "codex": {"total": 5, "reliability": 0.40, "degraded": True},
            "agy": {"total": 3, "reliability": 0.35, "degraded": False},
            "grok": {"total": 3, "reliability": 0.60, "degraded": False},
        }
        self.assertEqual(
            filter_quality_runners(
                ["codex", "agy", "grok"],
                telemetry=dict_telemetry,
                min_count=2,
                min_families=2,
            ),
            ["agy", "codex", "grok"],
        )

        self._write_config({
            "model_stack": {
                "tiers": {"high": ["codex", "cursor-mid", "agy"]},
                "slots": {"cursor-mid": {"tier": "mid"}},
            },
        })
        codex_degraded = {
            "codex": RunnerTelemetryStats("codex", total=6, reliability=0.95, degraded=True),
        }
        self.assertEqual(
            filter_quality_runners(
                ["codex", "cursor-mid", "agy", "grok"],
                telemetry=codex_degraded,
            ),
            ["cursor-mid", "agy", "codex", "grok"],
        )

        self.seed_healthy("codex", "cursor-mid", "agy", "grok")
        with patch.object(
            self.ledger,
            "summarize_runner_telemetry",
            create=True,
            side_effect=lambda *, group_by="runner": codex_degraded if group_by == "runner" else {},
        ):
            selected = self.resources.select_race_runners(
                ["codex", "cursor-mid", "agy", "grok"],
                count=2,
                exclude_low_tier=True,
            )
        self.assertEqual([p.id for p in selected], ["cursor-mid", "agy"])

    def test_runner_is_degraded_and_failover_tier_honors_configured_high_pool(self):
        from hflow.resources import rank_failover_candidates, runner_is_degraded

        self.assertTrue(runner_is_degraded("codex", {"codex": {"degraded": True}}))
        self.assertFalse(runner_is_degraded("codex", {"codex": {"degraded": False}}))
        self.assertFalse(runner_is_degraded("codex", {}))

        self._write_config({
            "model_stack": {
                "tiers": {"high": ["cursor-mid", "codex", "agy"]},
                "slots": {"cursor-mid": {"tier": "mid"}},
            },
        })
        ranked = rank_failover_candidates(
            "codex",
            ["grok", "cursor-mid"],
            profiles=None,
            bucket_fn=lambda r: {"codex": "openai", "grok": "magpie", "cursor-mid": "cursor"}[r],
            family_fn=lambda r: {"codex": "openai", "grok": "grok", "cursor-mid": "grok"}[r],
        )
        self.assertEqual(ranked, ["cursor-mid", "grok"])

        # Explicit slot:model inherits the slot's configured effective high tier.
        explicit_prof = self.resources._profile("cursor-mid:grok-4.7-xhigh")
        self.assertIsNotNone(explicit_prof)
        self.assertEqual(explicit_prof.tier, "high")

        # select_failover_runner and select_race_runners prefer healthy mid grok over degraded high cursor-high.
        self.seed_healthy("agy", "cursor-high", "grok", "codex")
        degraded_ch = {
            "cursor-high": RunnerTelemetryStats("cursor-high", total=6, reliability=0.25, degraded=True),
            "grok": RunnerTelemetryStats("grok", total=6, reliability=0.95, degraded=False),
            "codex": RunnerTelemetryStats("codex", total=6, reliability=0.90, degraded=False),
        }
        with patch.object(
            self.ledger,
            "summarize_runner_telemetry",
            create=True,
            side_effect=lambda *, group_by="runner": degraded_ch if group_by == "runner" else {},
        ):
            picked = self.resources.select_failover_runner(
                "agy",
                ["grok", "cursor-high"],
                exclude_families={"gemini"},
            )
            self.assertIsNotNone(picked)
            self.assertEqual(picked.id, "grok")
            race_selected = self.resources.select_race_runners(
                ["cursor-high", "grok", "codex"],
                count=2,
                min_reliability=0.65,
                exclude_low_tier=True,
            )
            self.assertEqual([p.id for p in race_selected], ["codex", "grok"])


class VerificationTests(ResourceTestCase):
    def test_blank_verification_does_not_execute_and_is_persisted(self):
        with patch("hflow.resources.subprocess.run") as run:
            result = self.resources.run_verification(" \n\t ", ".", subject_sha="abc", run_id="run")
            run.assert_not_called()
        self.assertEqual(result.status, "not_run")
        self.assertIs(result.passed, False)
        self.assertIsNone(result.exit_code)
        self.assertEqual(result.duration_ms, 0)
        self.assertEqual(self.ledger.saved_checks, [("run", "", "", result)])

    def test_pass_captures_persisted_result_and_atomic_full_log(self):
        from hflow.contracts import strip_sre_token_env

        output = b"prefix " + ("中" * 4000).encode()
        with tempfile.TemporaryDirectory() as root, \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, output)) as run, \
                patch("hflow.resources.time.monotonic", side_effect=[3.0, 3.125]):
            log_dir = Path(root) / "checks"
            result = self.resources.run_verification(
                "make check", "/work", subject_sha="abc", run_id="run", task_id="task",
                attempt_id="attempt", check_id="test", timeout_secs=42, log_dir=log_dir,
            )
            log = Path(result.log_ref)
            self.assertEqual(log.read_bytes(), output)
            self.assertEqual(list(log_dir.iterdir()), [log])
        run.assert_called_once_with(["/bin/sh", "-c", "make check"], cwd="/work", timeout=42,
                                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    env=strip_sre_token_env(os.environ))
        self.assertTrue(result.passed)
        self.assertEqual((result.status, result.exit_code, result.duration_ms), ("pass", 0, 125))
        self.assertEqual((result.check_id, result.subject_sha, result.output_tail), ("test", "abc", "中" * 4000))
        self.assertIn("Python", result.env_fingerprint)
        self.assertEqual(self.ledger.saved_checks, [("run", "task", "attempt", result)])

    def test_local_subprocess_strips_default_and_custom_sre_token_env(self):
        import threading
        from hflow.contracts import DEFAULT_SRE_TOKEN_ENV

        custom = "CUSTOM_SRE_TOKEN"
        pool = type("Pool", (), {
            "_sre_reporter": type("Reporter", (), {"current_config": lambda self: {"token_env": custom}})(),
        })()
        with patch.dict(os.environ, {DEFAULT_SRE_TOKEN_ENV: "default-secret", custom: "custom-secret"}), \
                patch("hflow.resources.compute_pool_config", return_value={"enabled": False, "mode": "off"}), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"ok")) as run:
            result = self.resources.run_verification(
                "check", "/work", subject_sha="abc", verify_host="local", compute_pool=pool,
            )
        self.assertTrue(result.passed)
        env = run.call_args.kwargs["env"]
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, env)
        self.assertNotIn(custom, env)

        broken_pool = type("BrokenPool", (), {
            "_sre_reporter": type("BrokenReporter", (), {
                "current_config": lambda self: (_ for _ in ()).throw(RuntimeError("boom")),
            })(),
        })()
        with patch.dict(os.environ, {DEFAULT_SRE_TOKEN_ENV: "default-secret"}), \
                patch("hflow.resources.compute_pool_config", return_value={"enabled": False, "mode": "off"}), \
                patch("hflow.resources.subprocess.Popen") as popen:
            popen.return_value.poll.return_value = 0
            popen.return_value.returncode = 0
            popen.return_value.stdout.read.return_value = b""
            res_abortable = self.resources.run_verification(
                "check", "/work", subject_sha="abc", verify_host="local",
                compute_pool=broken_pool, stop_event=threading.Event(),
            )
        self.assertTrue(res_abortable.passed)
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, popen.call_args.kwargs["env"])


    def test_abortable_local_subprocess_uses_popen(self):
        import threading

        event = threading.Event()
        with patch("hflow.resources.compute_pool_config", return_value={"enabled": False, "mode": "off"}), \
                patch("hflow.resources.subprocess.Popen") as popen:
            popen.return_value.poll.return_value = 0
            popen.return_value.returncode = 0
            popen.return_value.stdout.read.return_value = b""
            result = self.resources.run_verification(
                "check", "/work", subject_sha="abc", stop_event=event,
            )
        popen.assert_called_once()
        self.assertTrue(result.passed)

    def test_nonzero_and_real_combined_output(self):
        result = self.resources.run_verification(
            "printf 'stdout\n'; printf 'stderr\n' >&2; exit 7", ".", subject_sha="abc",
        )
        self.assertEqual((result.status, result.exit_code), ("fail", 7))
        self.assertFalse(result.passed)
        self.assertEqual(result.output_tail, "stdout\nstderr\n")
        self.assertFalse(self.ledger.saved_checks)

    def test_timeout_logs_partial_bytes(self):
        timeout = subprocess.TimeoutExpired(["/bin/sh"], 5, output=b"partial\xff stdout", stderr=b"\nstderr")
        with tempfile.TemporaryDirectory() as root, patch("hflow.resources.subprocess.run", side_effect=timeout):
            result = self.resources.run_verification("check", ".", subject_sha="abc", log_dir=Path(root))
            self.assertEqual(Path(result.log_ref).read_bytes(), b"partial\xff stdout\nstderr")
        self.assertEqual(result.status, "timeout")
        self.assertIsNone(result.exit_code)
        self.assertFalse(result.passed)
        self.assertEqual(result.output_tail, "partial� stdout\nstderr")

    def test_process_exception_is_error(self):
        with patch("hflow.resources.subprocess.run", side_effect=OSError("no working directory")):
            result = self.resources.run_verification("check", ".", subject_sha="abc", run_id="run")
        self.assertEqual(result.status, "error")
        self.assertIsNone(result.exit_code)
        self.assertFalse(result.passed)
        self.assertIn("no working directory", result.output_tail)
        self.assertEqual(self.ledger.saved_checks, [("run", "", "", result)])

    def test_log_publication_failure_leaves_no_partial_log(self):
        with tempfile.TemporaryDirectory() as root, \
                patch("hflow.resources.os.replace", side_effect=OSError("rename failed")):
            result = self.resources.run_verification("printf hi", ".", subject_sha="abc", log_dir=Path(root))
            self.assertEqual(list(Path(root).iterdir()), [])
        self.assertEqual(result.status, "error")
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.log_ref, "")
        self.assertIn("Could not save verification log", result.output_tail)

    def test_verification_closes_stdin_so_interactive_prompt_returns_eof(self):
        import shlex

        cmd = f"{shlex.quote(sys.executable)} -c 'import sys; data = sys.stdin.read(); print(\"EOF\" if data == \"\" else data)'"
        result = self.resources.run_verification(cmd, ".", subject_sha="abc", timeout_secs=5)
        self.assertTrue(result.passed, result.output_tail)
        self.assertEqual(result.output_tail.strip(), "EOF")


class ConfiguredExecutorTests(ResourceTestCase):
    def configure(self, executors=None, slots=None):
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({"executors": executors or {}, "model_stack": {"slots": slots or {}}}),
                        encoding="utf-8")

    def test_custom_executor_and_slot_enter_scheduling_and_use_configured_flags(self):
        self.configure(
            executors={"sample": {
                "bin": "sample-cli", "model_flag": "-m", "headless_args": ["--batch"],
                "extra_args": ["--quiet"], "supports_add_dir": True, "supports_readonly": True,
                "custom_models": ["qwen-example"],
            }},
            slots={"sample-review": {"cli": "sample", "tier": "high", "family": "qwen", "quota_bucket": "lab"}},
        )
        profile = self.resources.builtin_profiles()["sample-review"]
        self.assertEqual((profile.binary, profile.model_id, profile.tier, profile.model_family, profile.quota_bucket),
                         ("sample-cli", "qwen-example", "high", "qwen", "lab"))
        self.assertTrue(profile.supports_add_dir and profile.supports_readonly)
        self.assertEqual(self.resources.build_headless_cmd("sample-review", "Inspect", readonly=True),
                         ["sample-cli", "--batch", "--quiet", "-m", "qwen-example", "Inspect"])
        self.assertEqual(self.resources.build_headless_cmd("sample:Vendor/Qwen", "Inspect"),
                         ["sample-cli", "--batch", "--quiet", "-m", "Vendor/Qwen", "Inspect"])
        with patch("hflow.resources.shutil.which", return_value="sample-cli"), patch(
            "hflow.resources.subprocess.run",
            return_value=subprocess.CompletedProcess([], 0, b"--batch --quiet -m"),
        ) as run:
            profile, = self.resources.healthy_runners(["sample-review"], require_readonly=True)
        self.assertEqual(profile.id, "sample-review")
        run.assert_called_once()
        self.assertEqual(run.call_args.args[0], ["sample-cli", "--help"])

    def test_rule_only_executor_and_slot_get_default_command(self):
        self.configure(slots={"lab": {"cli": "rule-cli", "fallback_model": "qwen-fallback"}})
        self.assertEqual(self.resources.build_headless_cmd("lab", "Inspect"),
                         ["rule-cli", "-p", "--model", "qwen-fallback", "Inspect"])
        self.assertEqual(self.resources.build_headless_cmd("rule-cli:Vendor/Qwen", "Inspect"),
                         ["rule-cli", "-p", "--model", "Vendor/Qwen", "Inspect"])
        self.assertEqual(v1_driver.normalize_runner("Lab"), "lab")
        self.assertEqual(v1_driver.runner_bin("lab"), "rule-cli")

    def test_disabled_config_takes_precedence_over_cached_health_and_fleet(self):
        slots = {"sample-review": {"cli": "sample"}}
        self.configure(executors={"codex": {"enabled": False}, "sample": {"enabled": False}}, slots=slots)
        self.seed_healthy("codex", "sample", "sample-review")
        remote = FleetNode(id="remote", host_alias="remote", online=True, available_clis=["codex", "sample"])
        for runner in ("codex", "sample", "sample-review"):
            with self.subTest(runner=runner):
                with patch("hflow.resources.shutil.which") as which:
                    blocked = self.resources.probe_runner_health(runner)
                self.assertEqual(blocked.status, "blocked")
                self.assertIn("disabled in config", blocked.reason)
                which.assert_not_called()
                self.assertNotIn(runner, self.resources.builtin_profiles())
                self.assertEqual(self.resources.healthy_runners([runner], fleet_nodes=[remote]), [])
                with self.assertRaisesRegex(ValueError, "disabled in config"):
                    self.resources.build_headless_cmd(runner, "Inspect")
                with self.assertRaisesRegex(ValueError, "disabled in config"):
                    v1_driver.runner_bin(runner)
        self.configure(executors={"sample": {"enabled": True}}, slots=slots)
        with patch("hflow.resources.shutil.which", return_value="sample"), patch(
            "hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess([], 0, b"-p --model"),
        ):
            self.assertTrue(self.resources.probe_runner_health("sample-review").is_usable())

    def test_builtin_binary_and_options_are_independent_of_executor_identity(self):
        self.configure(executors={
            "codex": {"bin": "codex-wrapper", "model_flag": "-m", "extra_args": ["--quiet"],
                      "headless_args": ["--batch"], "supports_add_dir": False, "supports_readonly": False},
            "cursor": {"bin": "cursor-wrapper", "supports_readonly": False},
            "grok": {"headless_args": [], "model_flag": ""},
        })
        cmd = self.resources.build_headless_cmd("codex:gpt-test", "Inspect")
        self.assertEqual(cmd, ["codex-wrapper", "--ask-for-approval", "never", "exec",
                               "--batch", "--quiet", "-m", "gpt-test", "Inspect"])
        self.assertFalse(self.resources.builtin_profiles()["codex"].supports_add_dir)
        with self.assertRaisesRegex(ValueError, "read-only"):
            self.resources.build_headless_cmd("codex", "Inspect", readonly=True)
        with patch("hflow.resources.shutil.which", return_value="codex-wrapper"), patch(
            "hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess([], 0, b"--batch --quiet -m"),
        ) as run:
            self.assertTrue(self.resources.probe_runner_health("codex", force=True).is_usable())
        self.assertEqual(run.call_args.args[0], ["codex-wrapper", "exec", "--help"])
        cmd = self.resources.build_headless_cmd("cursor-mid", "Inspect")
        self.assertEqual(cmd[0], "cursor-wrapper")
        self.assertIn("--trust", cmd)
        from hflow import model_stack
        model_stack.save_catalog(model_stack.CatalogSnapshot(clis={
            "grok": model_stack.CliCatalogEntry(
                binary="grok",
                ok=True,
                default_model="grok-4.7@500k",
                models=[model_stack.parse_model_attributes("grok", "grok-4.7@500k", is_default=True)],
            ),
        }))
        self.assertEqual(self.resources.build_headless_cmd("grok:grok-4.7@500k", "Inspect"), ["grok", "Inspect"])

    def test_v1_launch_uses_executor_and_slot_configuration(self):
        self.configure(executors={
            "sample": {"bin": "sample-wrapper", "model_flag": "-m", "extra_args": ["--quiet"],
                       "headless_args": ["--batch"]},
            "codex": {"bin": "codex-wrapper", "model_flag": "-m", "extra_args": ["--verbose"],
                      "supports_add_dir": False},
        }, slots={"lab": {"cli": "sample", "fallback_model": "qwen-local"}})
        batch_dir = Path(os.environ["HFLOW_HOME"])
        for raw, expected in [
            ("LAB", ["sample-wrapper", "--quiet", "-m", "qwen-local"]),
            ("sample:Vendor/Qwen", ["sample-wrapper", "--quiet", "-m", "Vendor/Qwen"]),
            ("codex:gpt-test", ["codex-wrapper", "--verbose", "-m", "gpt-test"]),
        ]:
            with self.subTest(runner=raw):
                runner = v1_driver.normalize_runner(raw)
                with patch.object(v1_driver, "run_cmd",
                                  return_value=subprocess.CompletedProcess([], 0, '{"address":"terminal"}')) as run, \
                     patch.object(v1_driver, "hc_get", return_value={}), \
                     patch.object(v1_driver, "settle_startup_trust_and_prompt"):
                    v1_driver.launch_hc_worker(
                        {"name": "sample", "runner": runner, "worktree": str(batch_dir)}, "batch",
                        batch_dir, "Inspect", batch_dir / "ready", "shared",
                    )
                command = run.call_args.args[0]
                self.assertEqual(v1_driver.runner_bin(runner), expected[0])
                start = command.index(expected[0])
                self.assertEqual([arg for arg in command[start:] if arg in expected], expected)
                self.assertNotIn("--batch", command)
                self.assertNotIn("--add-dir", command)
                self.assertIn("Inspect", command[-1])
                if runner.startswith("codex:"):
                    self.assertIn("--no-daemon", command)


class AdaptiveStackAndTelemetryWiringTests(ResourceTestCase):
    def test_omp_quota_buckets_match_slot_and_explicit_runner(self):
        from hflow.resources import runner_quota_bucket

        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({"model_stack": {"slots": {"omp-review": {
            "cli": "omp",
            "fallback_model": "gateway-a/gpt-6.2-sol",
            "quota_bucket": "openai",
        }}}}), encoding="utf-8")

        cases = {
            "omp-review": "omp:gateway-a",
            "omp:gateway-a/gpt-6.2-sol": "omp:gateway-a",
            "omp:gateway-a/claude-sonnet-5": "omp:gateway-a",
            "omp:openrouter/openai/gpt-6.2-sol": "omp:openrouter",
            "omp:huggingface/openai/gpt-6.2-sol": "omp:huggingface",
        }
        self.seed_healthy(*cases)
        self.assertEqual({p.id: p.quota_bucket for p in self.resources.healthy_runners(list(cases))}, cases)
        self.assertEqual({runner: runner_quota_bucket(runner) for runner in cases}, cases)

        different_provider = "omp:openrouter/openai/gpt-6.2-sol"
        replacement = self.resources.select_failover_runner(
            "omp-review",
            ["omp:gateway-a/claude-sonnet-5", different_provider],
            allow_same_bucket_fallback=False,
        )
        self.assertIsNotNone(replacement)
        self.assertEqual(replacement.id, different_provider)

    def test_runner_selection_prefers_slot_model_telemetry(self):
        model = "gateway-a/gpt-6.2-sol"
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({
            "executors": {"omp": {"bin": "omp-wrapper"}},
            "model_stack": {"slots": {
                slot: {"cli": "omp", "fallback_model": model}
                for slot in ("omp-review", "omp-build")
            }},
        }), encoding="utf-8")
        self.seed_healthy("omp-review", "omp-build")

        model_key = f"omp:{model}"
        slot_model_key = f"omp-build|{model_key}"
        summaries = {
            "model": {model_key: RunnerTelemetryStats(model_key, reliability=0.4, degraded=True)},
            "slot_model": {slot_model_key: RunnerTelemetryStats(slot_model_key, reliability=0.9)},
        }
        with patch.object(self.ledger, "summarize_runner_telemetry", create=True,
                          side_effect=lambda *, group_by: summaries.get(group_by, {})):
            chosen = self.resources.select_heterogeneous_runner(
                "claude", candidates=["omp-review", "omp-build"],
            )
            self.assertIsNotNone(chosen)
            self.assertEqual(chosen.id, "omp-build")

    def test_omp_catalog_provider_is_used_for_bare_models(self):
        from hflow import model_stack

        model = "gpt-6.2-sol"
        stack = model_stack.ModelStack(
            catalog=model_stack.CatalogSnapshot(clis={"omp": model_stack.CliCatalogEntry(
                binary="omp", ok=True,
                models=[model_stack.parse_model_attributes("omp", model, provider="openrouter")],
            )}),
            config={"model_stack": {"slots": {"omp-review": {"cli": "omp", "family": "openai"}}}},
        )
        resources = ResourceManager(self.ledger, auto_adapt=True, model_stack_instance=stack)
        explicit = f"omp:{model}"
        same_provider = "omp:openrouter/anthropic/claude-sonnet-5"
        alternative = "omp:gateway-a/gpt-6.2-sol"
        self.seed_healthy("omp-review", explicit, same_provider, alternative)

        profiles = resources.healthy_runners(["omp-review", explicit])
        self.assertEqual([(p.model_id, p.quota_bucket) for p in profiles], [(model, "omp:openrouter")] * 2)
        chosen = resources.select_failover_runner(
            "omp-review", [same_provider, alternative], allow_same_bucket_fallback=False,
        )
        self.assertIsNotNone(chosen)
        self.assertEqual(chosen.id, alternative)

    def test_provider_governed_omp_slot_requires_an_allowed_model(self):
        from hflow import model_stack

        slot = "omp-review"
        denied = "huggingface/openai/gpt-6.2-sol"
        allowed = "openrouter/openai/gpt-6.2-sol"
        config = {"model_stack": {"slots": {slot: {
            "cli": "omp", "family": "openai", "fallback_model": denied,
            "binding": {"policy": "native", "deny_providers": ["huggingface"]},
        }}}}
        for default in ("", "gpt-6.2-sol", denied, allowed):
            with self.subTest(default=default):
                entry = model_stack.CliCatalogEntry(
                    binary="omp", ok=True, default_model=default,
                    models=[model_stack.parse_model_attributes("omp", default)] if default else [],
                )
                stack = model_stack.ModelStack(catalog=model_stack.CatalogSnapshot(clis={"omp": entry}), config=config)
                resources = ResourceManager(self.ledger, model_stack_instance=stack)
                self.seed_healthy(slot)

                if default == allowed:
                    self.assertNotIn("--model", resources.build_headless_cmd(slot, "Inspect"))
                    profile, = resources.healthy_runners([slot])
                    self.assertEqual(profile.quota_bucket, "omp:openrouter")
                else:
                    self.assertEqual(resources.healthy_runners([slot]), [])
                    with self.assertRaisesRegex(ValueError, "provider policy"):
                        resources.build_headless_cmd(slot, "Inspect")
                    health = resources.probe_runner_health(slot)
                    self.assertEqual((health.status, health.failure_domain), ("blocked", "config"))

        with patch.object(stack, "resolve_slot", side_effect=OSError):
            with self.assertRaisesRegex(ValueError, "provider policy"):
                resources.build_headless_cmd(slot, "Inspect")

    def test_runner_selection_ignores_unrelated_slot_and_model_telemetry(self):
        current = "gateway-a/gpt-6.2-sol"
        old = "gateway-a/gpt-6.1-sol"
        runner = f"omp:{current}"
        alternative = "omp:openrouter/openai/gpt-6.2-sol"
        self.seed_healthy(runner, alternative)
        unrelated = [
            f"omp-review|omp:{current}", f"{runner}|omp:{old}",
            f"claude:{current}", current,
        ]
        summaries = {
            group: {key: RunnerTelemetryStats(key, reliability=0.3, degraded=True) for key in keys}
            for group, keys in (
                ("slot_model", unrelated[:2]), ("model", unrelated[2:]), ("runner", [runner]),
            )
        }
        with patch.object(self.ledger, "summarize_runner_telemetry", create=True,
                          side_effect=lambda *, group_by: summaries.get(group_by, {})):
            chosen = self.resources.select_heterogeneous_runner(
                "claude", candidates=[runner, alternative],
            )
            self.assertIsNotNone(chosen)
            self.assertEqual(chosen.id, runner)

            model_key = f"omp:{current}"
            summaries["model"][model_key] = RunnerTelemetryStats(model_key, reliability=0.3, degraded=True)
            chosen = self.resources.select_heterogeneous_runner(
                "claude", candidates=[runner, alternative],
            )
            self.assertIsNotNone(chosen)
            self.assertEqual(chosen.id, alternative)

    def test_adaptive_profiles_use_slot_scoped_model_telemetry(self):
        from hflow import model_stack

        latest = "gateway-a/gpt-6.2-sol"
        stable = "gateway-a/gpt-6.1-sol"
        stack = model_stack.ModelStack(
            catalog=model_stack.CatalogSnapshot(clis={"omp": model_stack.CliCatalogEntry(
                binary="omp", ok=True,
                models=[model_stack.parse_model_attributes("omp", model) for model in (latest, stable)],
            )}),
            config={"model_stack": {"slots": {
                slot: {"cli": "omp", "family": "openai"} for slot in ("omp-review", "omp-build")
            }}},
        )
        resources = ResourceManager(self.ledger, auto_adapt=True, model_stack_instance=stack)
        self.seed_healthy("omp-review", "omp-build")
        key = f"omp-review|omp:{latest}"
        scoped = {key: RunnerTelemetryStats(key, reliability=0.3, degraded=True)}
        with patch.object(self.ledger, "summarize_runner_telemetry", create=True,
                          side_effect=lambda *, group_by: scoped if group_by == "slot_model" else {}):
            profiles = resources.healthy_runners(["omp-review", "omp-build"])
        self.assertEqual({p.id: p.model_id for p in profiles}, {"omp-review": stable, "omp-build": latest})

    def test_omp_glm_alias_and_auto_adapt_catalog_resolution(self):
        from hflow import model_stack
        from hflow.resources import _runner_id

        self.assertEqual(_runner_id("omp-glm"), "glm-5.3")
        self.assertEqual(len(self.resources.builtin_profiles()), 12)

        cat = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="cursor-agent",
                    ok=True,
                    models=[
                        model_stack.parse_model_attributes("cursor-agent", "claude-opus-6-0-high", "Claude Opus 6.0 High"),
                    ],
                )
            }
        )
        adaptive = ResourceManager(
            self.ledger,
            auto_adapt=True,
            model_stack_instance=model_stack.ModelStack(catalog=cat, config={}),
        )
        self.assertEqual(adaptive._profile("cursor-high").model_id, "claude-opus-6-0-high")
        self.assertEqual(self.resources._profile("cursor-high").model_id, v1_driver.CURSOR_TIER_MODELS["cursor-high"])

    def test_adaptive_cursor_does_not_launch_an_unavailable_model(self):
        from hflow import model_stack

        self.unified.return_value = True
        stack = model_stack.ModelStack(
            catalog=model_stack.CatalogSnapshot(clis={"cursor-agent": model_stack.CliCatalogEntry(
                binary="cursor-agent", ok=True, unified=True,
                models=[model_stack.parse_model_attributes("cursor-agent", "claude-sonnet-5")],
            )}),
            config={},
        )
        adaptive = ResourceManager(self.ledger, auto_adapt=True, model_stack_instance=stack)
        self.seed_healthy("cursor-mid")
        self.assertEqual(adaptive.healthy_runners(["cursor-mid"]), [])
        with self.assertRaises(ValueError):
            adaptive.build_headless_cmd("cursor-mid", "Inspect")

    def test_telemetry_tie_breaks_after_strict_heterogeneity_and_records_incidents(self):
        from hflow.ledger import Ledger

        with tempfile.TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            rm = ResourceManager(ledger)
            for rid in ("grok", "cursor-mid", "claude"):
                ledger.upsert_runner_health(RunnerHealth(rid, status="healthy"))

            # Mark grok empirically degraded (5 recent failures) while cursor-mid is healthy
            for _ in range(5):
                ledger.record_runner_telemetry(
                    runner_id="grok", cli="grok", model_id="grok-4.7", model_family="grok",
                    ok=False, verify_passed=False, failure_domain="network", duration_secs=5.0,
                )
                ledger.record_runner_telemetry(
                    runner_id="cursor-mid", cli="cursor-agent", model_id="grok-4.7-xhigh", model_family="grok",
                    ok=True, verify_passed=True, duration_secs=3.0,
                )

            # Heterogeneous selection still enforces distinct family, breaking same-family tie via telemetry
            picked = rm.select_heterogeneous_runner("claude", candidates=["grok", "cursor-mid"])
            self.assertIsNotNone(picked)
            self.assertEqual(picked.id, "cursor-mid")

            race_picks = rm.select_race_runners(["grok", "cursor-mid", "claude"])
            self.assertEqual({p.model_family for p in race_picks}, {"grok", "claude"})
            self.assertIn("cursor-mid", [p.id for p in race_picks])
            self.assertNotIn("grok", [p.id for p in race_picks])

            # Runtime failure records a redacted incident into SQLite ledger
            rm.record_runtime_failure("grok", "Unknown option --add-dir")
            open_incidents = ledger.list_incidents(status="open")
            self.assertEqual(len(open_incidents), 1)
            self.assertEqual(open_incidents[0]["category"], "cli_flag_drift")

    def test_disabled_models_and_global_excludes_block_explicit_selection(self):
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({
            "executors": {
                "omp": {"disabled_models": ["dead-vendor/model-a"]},
            },
            "model_stack": {
                "global_exclude_patterns": ["broken-channel/*"],
            },
        }), encoding="utf-8")
        for blocked in ("omp:dead-vendor/model-a", "grok:broken-channel/glm-x"):
            health = self.resources.probe_runner_health(blocked, force=True)
            self.assertEqual(health.status, "blocked")
            self.assertEqual(health.failure_domain, "config")
            with self.assertRaises(ValueError):
                self.resources.build_headless_cmd(blocked, "ping")
            with self.assertRaises(SystemExit):
                v1_driver.normalize_runner(blocked)

    def test_detect_quota_exhausted_across_clis_and_avoids_warnings(self):
        from hflow.resources import detect_quota_exhausted, is_model_capacity_error, is_quota_exhausted

        exhausted_samples = [
            "Error: You've hit your usage limit. Try again later.",
            "Claude usage limit reached. Resets at 18:00.",
            "5-hour limit reached — upgrade your plan to continue",
            "weekly limit: 0% left",
            "Error 402 Payment Required: insufficient credits",
            "APIError: credit balance is too low",
            "openai.RateLimitError: insufficient_quota — You exceeded your current quota",
            "RESOURCE_EXHAUSTED: daily quota exhausted",
            "You have exhausted your capacity on this model.",
            "Cursor: You've reached your monthly usage limit",
            "Out of fast requests for this billing cycle",
            "请求失败：当前账号额度已用完，请更换模型或升级套餐",
            "账户余额不足，无法继续调用",
        ]
        for sample in exhausted_samples:
            with self.subTest(exhausted=sample):
                self.assertIsNotNone(detect_quota_exhausted(sample))
                self.assertTrue(is_quota_exhausted(sample))

        self.assertTrue(is_model_capacity_error("You have exhausted your capacity on this model."))
        self.assertFalse(is_model_capacity_error("credit balance is too low"))

        non_exhausted_samples = [
            "⚠ weekly limit: only 3% left · resets at 15:38 on 10 Dec · /status",
            "Monthly limit: 15% remaining",
            "Warning: 3% remains — upgrade your plan to continue",
            "3 % remains — upgrade your plan to continue",
            "Only 3% of your quota remains. Upgrade your plan to continue.",
            "Only 3% remains\nUpgrade your plan to continue",
            "```text\nopenai.RateLimitError: insufficient_quota — You exceeded your current quota\n```",
            "````md\n```\nYou exceeded your current quota\n````",
            "You exceeded your current quota\n```\nmore text\n````",
            "```\ninner\n```\nYou exceeded your current quota\n````",
            "openai.RateLimitError: insufficient_quota — You exceeded your current quota\n```\nAll done.",
            "~~~\nError 402 Payment Required: insufficient credits\n~~~",
            "diff --git a/foo.py b/foo.py\n@@ -1,3 +1,3 @@\n You exceeded your current quota\n-old\n+new",
            "- old line\n insufficient_quota\n+ new line",
            "- old line\n unchanged context 1\n You exceeded your current quota\n unchanged context 2\n+ new line",
            "-    old_call()\n    You exceeded your current quota\n    next_call()",
            "+ credit balance is too low",
            '    r"insufficient_quota",',
            "All 477 tests passed.",
            "HTTP 429 Too Many Requests",
        ]
        for sample in non_exhausted_samples:
            with self.subTest(safe=sample):
                self.assertIsNone(detect_quota_exhausted(sample))
        self.assertIsNotNone(detect_quota_exhausted("0% remains — upgrade your plan to continue"))
        self.assertIsNotNone(detect_quota_exhausted("HTTP 429 Too Many Requests", include_rate_limit=True))

    def test_quota_exhausted_failure_domain_and_failover_ranking(self):
        from hflow.contracts import QaPolicy
        from hflow.resources import rank_failover_candidates

        policy = QaPolicy.from_dict({"enableQuotaFailover": False, "maxQuotaFailovers": 99})
        self.assertFalse(policy.enable_quota_failover)
        self.assertEqual(policy.max_quota_failovers, 8)
        default_policy = QaPolicy.from_dict({})
        self.assertTrue(default_policy.enable_quota_failover)
        self.assertEqual(default_policy.max_quota_failovers, 2)

        with patch("hflow.resources.time.time", return_value=20_000):
            health = self.resources.record_runtime_failure(
                "cursor-mid", "You've reached your monthly usage limit", host_id="local",
            )
            self.assertEqual(health.failure_domain, "quota_exhausted")
            self.assertEqual(health.status, "blocked")
            self.assertEqual(health.retry_after, 21_800)
            self.assertFalse(health.is_usable())

        # cursor-mid shares 'cursor' bucket with cursor-sonnet/cursor-high/cursor-low;
        # failover should prefer another quota bucket (grok in same 'mid' tier first, then high/low other buckets)
        # before falling back to same-bucket cursor slots.
        ranked = rank_failover_candidates(
            "cursor-mid",
            ["cursor-sonnet", "cursor-high", "grok", "codex", "omp"],
        )
        self.assertEqual(ranked[0], "grok")
        self.assertEqual(ranked[:3], ["grok", "codex", "omp"])
        self.assertEqual(ranked[3:], ["cursor-sonnet", "cursor-high"])

        # Same-tier cross-bucket preference for high tier: codex -> claude / agy before mid/low
        ranked_high = rank_failover_candidates(
            "codex",
            ["grok", "claude", "agy", "omp"],
            exclude_families={"claude"},
        )
        self.assertEqual(ranked_high[0], "agy")
        self.assertNotIn("claude", ranked_high)

        # Disallowing same-bucket fallback drops sibling cursor slots completely
        strict_ranked = rank_failover_candidates(
            "cursor-mid",
            ["cursor-sonnet", "cursor-low"],
            allow_same_bucket_fallback=False,
        )
        self.assertEqual(strict_ranked, [])

        # Strict cross-family failover rejects unknown/mock families
        known_only = rank_failover_candidates(
            "codex",
            ["mystery-runner", "mock", "agy"],
            exclude_families={"openai"},
            require_known_family=True,
        )
        self.assertEqual(known_only, ["agy"])


class ManifestResourceWiringTests(ResourceTestCase):
    def _help(self, text: str, *, code: int = 0, stderr: str = "") -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess([], code, text.encode(), stderr.encode())

    def test_pins_apply_to_headless_commands_for_default_slots(self) -> None:
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({
            "model_stack": {"pins": {"codex": "gpt-pin-model", "agy": "gemini-pin-model"}},
        }), encoding="utf-8")
        codex = self.resources.build_headless_cmd("codex", "Inspect")
        self.assertEqual(codex[codex.index("--model") + 1], "gpt-pin-model")
        agy = self.resources.build_headless_cmd("agy", "Inspect")
        self.assertEqual(agy[agy.index("--model") + 1], "gemini-pin-model")
        self.assertNotIn("--effort", agy)

    def test_custom_and_manifest_effort_skips_suffixed_models(self) -> None:
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({
            "executors": {"agy": {"custom_models": [
                {"model_id": "gemini-plain", "effort": "high"},
            ]}},
        }), encoding="utf-8")
        plain = self.resources.build_headless_cmd("agy:gemini-plain", "Inspect")
        self.assertEqual(plain.count("--effort"), 1)
        self.assertEqual(plain[plain.index("--effort") + 1], "high")
        suffixed = self.resources.build_headless_cmd("agy:gemini-4-carbon-low", "Inspect")
        self.assertNotIn("--effort", suffixed)
        self.assertFalse(any(str(arg).startswith("--effort=") for arg in suffixed))

    def test_executor_json_overrides_headless_argv_for_a_new_cli(self) -> None:
        home = Path(os.environ["HFLOW_HOME"])
        (home / "executors").mkdir()
        (home / "executors" / "labcli.json").write_text(json.dumps({
            "cli": "labcli",
            "bin": "labcli",
            "argv": {
                "headless": ["--batch", "--json"],
                "readonly": ["--batch", "--read-only"],
                "model_flag": "--model",
                "effort_flag": "--effort",
            },
            "effort_map": {"default": "high"},
            "supports_readonly": True,
        }), encoding="utf-8")
        (home / "config.json").write_text(json.dumps({
            "executors": {"labcli": {"bin": "labcli", "supports_readonly": True}},
            "model_stack": {"slots": {"lab": {
                "cli": "labcli", "tier": "low", "family": "qwen", "quota_bucket": "lab",
                "fallback_model": "qwen-plain", "readonly_capable": True,
            }}},
        }), encoding="utf-8")
        cmd = self.resources.build_headless_cmd("lab", "Inspect")
        self.assertEqual(cmd[:3], ["labcli", "--batch", "--json"])
        self.assertEqual(cmd[cmd.index("--effort") + 1], "high")
        self.assertEqual(cmd[cmd.index("--model") + 1], "qwen-plain")
        readonly = self.resources.build_headless_cmd("lab", "Inspect", readonly=True)
        self.assertIn("--read-only", readonly)
        self.assertNotIn("--json", readonly)

    def test_probe_merges_stderr_help_and_names_codex_exec_help(self) -> None:
        agy_help = self._help("", stderr="--print --dangerously-skip-permissions --mode --sandbox --model")
        with patch("hflow.resources.shutil.which", return_value="/bin/agy"), \
                patch("hflow.resources.subprocess.run", return_value=agy_help):
            health = self.resources.probe_runner_health("agy", force=True)
        self.assertTrue(health.is_usable(), health.reason)
        self.assertNotEqual(health.failure_domain, "cli_compat")

        codex_help = self._help("", code=2, stderr="boom")
        with patch("hflow.resources.shutil.which", return_value="/bin/codex"), \
                patch("hflow.resources.subprocess.run", return_value=codex_help):
            failed = self.resources.probe_runner_health("codex", force=True)
        self.assertIn("codex exec --help exited 2", failed.reason)
        self.assertNotIn("codex --help exited", failed.reason)
        self.assertEqual(failed.failure_domain, "cli_compat")

    def test_catalog_miss_marks_explicit_and_pinned_models(self) -> None:
        from hflow import model_stack

        catalog = model_stack.CatalogSnapshot(clis={
            "agy": model_stack.CliCatalogEntry(
                binary="agy", ok=True,
                models=[model_stack.DiscoveredModel(cli="agy", model_id="gemini-known")],
            ),
            "codex": model_stack.CliCatalogEntry(
                binary="codex", ok=True,
                models=[model_stack.DiscoveredModel(cli="codex", model_id="gpt-known")],
            ),
            "omp": model_stack.CliCatalogEntry(
                binary="omp", ok=True,
                models=[model_stack.DiscoveredModel(cli="omp", model_id="vendor/grok-known")],
            ),
            "claude": model_stack.CliCatalogEntry(
                binary="claude", ok=True,
                models=[model_stack.DiscoveredModel(cli="claude", model_id="sonnet-known")],
            ),
        })
        home = Path(os.environ["HFLOW_HOME"])
        (home / "model-catalog.json").write_text(json.dumps(catalog.to_dict()), encoding="utf-8")
        (home / "config.json").write_text(json.dumps({
            "model_stack": {"pins": {"codex": "gpt-missing"}},
        }), encoding="utf-8")
        help_by_cli = {
            "agy": "--print --dangerously-skip-permissions --mode --sandbox --model",
            "codex": "--sandbox --json --model",
            "omp": "--print --auto-approve --approval-mode --model",
            "claude": "--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config --model",
        }

        def run_probe(runner: str):
            cli = runner.split(":", 1)[0]
            proc = self._help(help_by_cli[cli])
            with patch("hflow.resources.shutil.which", return_value=f"/bin/{cli}"), \
                    patch("hflow.resources.subprocess.run", return_value=proc):
                return self.resources.probe_runner_health(runner, force=True)

        missing = run_probe("agy:gemini-missing")
        self.assertEqual(missing.failure_domain, "model_not_found")
        self.assertEqual(missing.status, "degraded")
        self.assertIn("gemini-missing", missing.reason)
        self.assertFalse(missing.is_usable())
        self.assertTrue(run_probe("agy:gemini-known").is_usable())
        pinned = run_probe("codex")
        self.assertEqual(pinned.failure_domain, "model_not_found")
        self.assertIn("gpt-missing", pinned.reason)
        self.assertEqual(run_probe("omp:vendor/grok-known").failure_domain, "")
        self.assertEqual(run_probe("claude:sonnet-missing").failure_domain, "model_not_found")

    def test_failure_rules_cover_model_clap_and_quota_phrases(self) -> None:
        from hflow.resources import detect_quota_exhausted

        with patch("hflow.resources.time.time", return_value=5_000):
            for reason in (
                "no such model",
                "unrecognized model 'demo'",
                "model not supported",
                "not available in your plan",
                "not supported by this account",
                "invalid model demo",
                "unknown model demo",
                "retired model demo",
            ):
                with self.subTest(reason=reason):
                    health = self.resources.record_runtime_failure("codex", reason)
                    self.assertEqual(health.failure_domain, "model_not_found")
                    self.assertEqual(health.status, "degraded")
            for reason in (
                "unexpected argument '--force'",
                "unexpected value 'nope'",
                "invalid value for '--model'",
            ):
                with self.subTest(reason=reason):
                    health = self.resources.record_runtime_failure("codex", reason)
                    self.assertEqual(health.failure_domain, "cli_compat")
                    self.assertEqual(health.status, "blocked")
            for reason in (
                "100% of your weekly limit",
                "used all your messages",
                "usage hard cap reached",
            ):
                with self.subTest(reason=reason):
                    health = self.resources.record_runtime_failure("agy", reason)
                    self.assertEqual(health.failure_domain, "quota_exhausted")
                    self.assertIsNotNone(detect_quota_exhausted(reason))
        self.assertIsNone(detect_quota_exhausted("Only 12% of your weekly limit remaining"))
        self.assertIsNone(detect_quota_exhausted("weekly limit: only 4% left"))

    def test_grok_block_message_describes_mainline_lock(self) -> None:
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({
            "model_stack": {"slots": {"lab": {
                "cli": "grok", "family": "claude", "fallback_model": "claude-sonnet-4",
            }}},
        }), encoding="utf-8")
        health = self.resources.probe_runner_health("lab", force=True)
        self.assertEqual(health.status, "blocked")
        self.assertIn("long-context", health.reason)
        self.assertIn("cross-channel", health.reason)
        self.assertNotIn("4.7@500k", health.reason)

    def test_launch_layer_allows_catalog_verified_bare_grok_long_context(self) -> None:
        from hflow import model_stack, v1_driver

        catalog = model_stack.CatalogSnapshot(
            clis={
                "grok": model_stack.CliCatalogEntry(
                    binary="/usr/local/bin/grok",
                    ok=True,
                    models=[
                        model_stack.DiscoveredModel(
                            cli="grok",
                            model_id="grok-5",
                            family="grok",
                            context_tokens=1_000_000,
                            source="grok-cli",
                        ),
                        model_stack.DiscoveredModel(
                            cli="grok",
                            model_id="grok-5-fast",
                            family="grok",
                            context_tokens=1_000_000,
                            source="grok-cli",
                        ),
                    ],
                ),
            },
        )
        model_stack.save_catalog(catalog)
        stack = model_stack.ModelStack()
        self.assertEqual(v1_driver.runner_model_block_reason(stack, "grok", "grok-5"), "")
        self.assertTrue(v1_driver.runner_model_block_reason(stack, "grok", "grok-5-fast"))
        self.assertTrue(v1_driver.runner_model_block_reason(stack, "grok", "grok-9"))
        profile = self.resources._profile("grok")
        self.assertIsNotNone(profile)
        self.assertEqual(profile.model_id, "grok-5")
        explicit_profile = self.resources._profile("grok:grok-5")
        self.assertIsNotNone(explicit_profile)
        self.assertEqual(explicit_profile.model_id, "grok-5")

    def test_disabled_models_on_builtin_cursor_slot_blocks_launch_in_both_drivers(self) -> None:
        from hflow import model_stack, v1_driver

        catalog = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="/usr/local/bin/cursor-agent",
                    ok=True,
                    models=[
                        model_stack.DiscoveredModel(
                            cli="cursor-agent",
                            model_id="grok-4.7-xhigh-v2",
                            family="grok",
                            source="cursor-cli",
                        ),
                    ],
                ),
            },
        )
        model_stack.save_catalog(catalog)
        cfg_path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        cfg_path.write_text(json.dumps({
            "executors": {"cursor-agent": {"disabled_models": ["grok-4.7-xhigh-v2"]}},
        }), encoding="utf-8")
        self.assertIsNone(self.resources._profile("cursor-mid"))
        with self.assertRaises(ValueError):
            v1_driver._interactive_runner_command("cursor-mid", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])

        # F06-launch-legacy-override: legacy cursor_models & HFLOW_CURSOR_MODELS_JSON cannot bypass disabled_models / global_exclude_patterns
        cfg_path.write_text(json.dumps({
            "cursor_models": {"cursor-mid": "grok-4.7-xhigh-v2"},
            "executors": {"cursor-agent": {"disabled_models": ["grok-4.7-xhigh-v2"]}},
        }), encoding="utf-8")
        self.assertIsNone(self.resources._profile("cursor-mid"))
        with self.assertRaises(ValueError):
            v1_driver._interactive_runner_command("cursor-mid", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])
        self.assertEqual(v1_driver.effective_cursor_tier_models(unified=False).get("cursor-mid"), "")

        cfg_path.write_text(json.dumps({
            "model_stack": {"global_exclude_patterns": ["*grok-4.7-xhigh*"]},
        }), encoding="utf-8")
        with patch.dict(os.environ, {"HFLOW_CURSOR_MODELS_JSON": json.dumps({"cursor-mid": "grok-4.7-xhigh-v2"})}, clear=False):
            self.assertIsNone(self.resources._profile("cursor-mid"))
            with self.assertRaises(ValueError):
                v1_driver._interactive_runner_command("cursor-mid", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])
            self.assertEqual(v1_driver.effective_cursor_tier_models(unified=False).get("cursor-mid"), "")

        # F06-launch-tier-map: disabling cursor-high must not short-circuit cursor-mid policy evaluation
        cfg_path.write_text(json.dumps({
            "model_stack": {
                "disabled_slots": ["cursor-high"],
                "global_exclude_patterns": ["*grok-4.7-xhigh*"],
            },
        }), encoding="utf-8")
        tier_map = v1_driver.effective_cursor_tier_models(unified=False)
        self.assertNotIn("cursor-high", tier_map)
        self.assertEqual(tier_map.get("cursor-mid"), "")

        # F06-launch-confirmed-empty: confirmed empty catalog blocks built-in cursor-mid for BOTH legacy and unified
        empty_catalog = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="/usr/local/bin/cursor-agent",
                    ok=True,
                    snapshot_unconfirmed=False,
                    default_model="",
                    models=[],
                ),
            },
        )
        model_stack.save_catalog(empty_catalog)
        cfg_path.write_text(json.dumps({}), encoding="utf-8")
        for unified_flag in (False, True):
            with patch.object(v1_driver, "cursor_agent_is_unified", return_value=unified_flag):
                self.assertIsNone(self.resources._profile("cursor-mid"), f"unified={unified_flag}")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("cursor-mid", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])

        # Confirmed empty catalog blocks even native / pinned built-in slots in both drivers
        cfg_path.write_text(json.dumps({
            "model_stack": {
                "slots": {"cursor-mid": {"policy": "native"}},
                "pins": {"cursor-high": "claude-opus-5-5-high"},
            },
        }), encoding="utf-8")
        for unified_flag in (False, True):
            with patch.object(v1_driver, "cursor_agent_is_unified", return_value=unified_flag):
                self.assertIsNone(self.resources._profile("cursor-mid"))
                self.assertIsNone(self.resources._profile("cursor-high"))
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("cursor-mid", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("cursor-high", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])

        # Native Cursor slot with valid non-empty confirmed default model MUST still launch cleanly in ResourceManager
        nonempty_catalog = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="/usr/local/bin/cursor-agent",
                    ok=True,
                    default_model="grok-4.7-xhigh",
                    models=[
                        model_stack.DiscoveredModel(
                            cli="cursor-agent", model_id="grok-4.7-xhigh", family="grok", source="cursor-cli",
                        ),
                    ],
                ),
            },
        )
        model_stack.save_catalog(nonempty_catalog)
        cfg_path.write_text(json.dumps({
            "model_stack": {"slots": {"cursor-mid": {"policy": "native"}}},
        }), encoding="utf-8")
        for unified_flag in (False, True):
            with patch.object(v1_driver, "cursor_agent_is_unified", return_value=unified_flag):
                prof = self.resources._profile("cursor-mid")
                self.assertIsNotNone(prof, f"native cursor-mid failed for unified={unified_flag}")
                self.assertEqual(prof.model_id, "")
                cmd = self.resources.build_headless_cmd("cursor-mid", "go")
                self.assertNotIn("--model", cmd)

        # deny_providers applies to Cursor & AGY legacy overrides too
        cfg_path.write_text(json.dumps({
            "cursor_models": {"cursor-mid": "blocked/grok-4.7-xhigh"},
            "model_stack": {
                "slots": {
                    "cursor-mid": {"deny_providers": ["blocked"]},
                    "agy": {"deny_providers": ["blocked"]},
                },
            },
        }), encoding="utf-8")
        with patch.dict(os.environ, {"HFLOW_AGY_MODEL": "blocked/gemini-neon"}, clear=False):
            stack_dp = model_stack.ModelStack()
            self.assertNotEqual(stack_dp.resolve_slot("cursor-mid", refresh=False).model_id, "blocked/grok-4.7-xhigh")
            self.assertNotEqual(stack_dp.resolve_slot("agy", refresh=False).model_id, "blocked/gemini-neon")

        # Unified cursor-glm cannot rewrite to disabled glm-5.2-high
        cfg_path.write_text(json.dumps({
            "cursor_unified_models": {"cursor-glm": "claude-opus-5-5-high"},
            "executors": {"cursor-agent": {"disabled_models": ["glm-5.2-high"]}},
        }), encoding="utf-8")
        with patch.object(v1_driver, "cursor_agent_is_unified", return_value=True):
            self.assertIsNone(self.resources._profile("cursor-glm"))

        # Disabling cursor-mid must not cause KeyError in resolve_cursor_model("cursor-high")
        cfg_path.write_text(json.dumps({
            "model_stack": {"disabled_slots": ["cursor-mid"]},
        }), encoding="utf-8")
        self.assertTrue(v1_driver.resolve_cursor_model("cursor-high", unified=False))

        # F06-launch-cursor-provider-metadata: unprefixed Cursor model with catalog provider="approved" passes allow_providers=["approved"]
        prov_catalog = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="/usr/local/bin/cursor-agent",
                    ok=True,
                    default_model="grok-4.7-xhigh",
                    models=[
                        model_stack.DiscoveredModel(
                            cli="cursor-agent",
                            model_id="grok-4.7-xhigh",
                            provider="approved",
                            family="grok",
                            source="cursor-cli",
                        ),
                    ],
                ),
            },
        )
        model_stack.save_catalog(prov_catalog)
        for policy_mode in ("track_latest", "native"):
            cfg_path.write_text(json.dumps({
                "model_stack": {
                    "slots": {"cursor-mid": {"policy": policy_mode, "allow_providers": ["approved"]}},
                },
            }), encoding="utf-8")
            for unified_flag in (False, True):
                with patch.object(v1_driver, "cursor_agent_is_unified", return_value=unified_flag):
                    prof = self.resources._profile("cursor-mid")
                    self.assertIsNotNone(prof, f"policy={policy_mode} unified={unified_flag}")
                    cmd = self.resources.build_headless_cmd("cursor-mid", "go")
                    if policy_mode == "native":
                        self.assertNotIn("--model", cmd)

        # F06-launch-confirmed-empty-non-cursor: confirmed empty catalog blocks AGY & Grok in both drivers
        empty_non_cursor = model_stack.CatalogSnapshot(
            clis={
                "agy": model_stack.CliCatalogEntry(binary="agy", ok=True, snapshot_unconfirmed=False, default_model="", models=[]),
                "grok": model_stack.CliCatalogEntry(binary="grok", ok=True, snapshot_unconfirmed=False, default_model="", models=[]),
            },
        )
        model_stack.save_catalog(empty_non_cursor)
        cfg_path.write_text(json.dumps({}), encoding="utf-8")
        with patch.dict(os.environ, {"HFLOW_AGY_MODEL": "gemini-4-neon-xhigh"}, clear=False):
            self.assertIsNone(self.resources._profile("agy"))
            self.assertIsNone(self.resources._profile("grok"))
            with self.assertRaises(ValueError):
                v1_driver._interactive_runner_command("agy", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])
            with self.assertRaises(ValueError):
                v1_driver._interactive_runner_command("grok", "go", Path(os.environ["HFLOW_HOME"]), os.environ["HFLOW_HOME"])


class _MemoryCache(FakeLedger):
    def __init__(self):
        super().__init__()
        self.rows = {}
        self.puts = []

    def get_verify_cache(self, *, tree_sha, cmd_hash, env_key, cwd_key="", now=None):
        found = self.rows.get((tree_sha, cmd_hash, env_key, cwd_key))
        if found is None:
            return None
        from dataclasses import replace
        return replace(found, cached=True)

    def put_verify_cache(self, *, tree_sha, cmd_hash, env_key, result, ttl_secs=86400, repo_path="", cwd_key="", now=None):
        self.puts.append({
            "tree_sha": tree_sha, "cmd_hash": cmd_hash, "env_key": env_key, "cwd_key": cwd_key,
            "result": result, "ttl_secs": ttl_secs, "repo_path": repo_path,
        })
        if result.passed and result.failure_domain not in ("remote_env_error", "error", "timeout"):
            self.rows[(tree_sha, cmd_hash, env_key, cwd_key)] = result


class _FakePool:
    def __init__(self, nodes, result):
        self.nodes = list(nodes)
        self.result = result
        self.commands = []
        self.shards = []

    def list_nodes(self, refresh=False):
        return list(self.nodes)

    def _dispatch(self, sink, command, work_dir, kwargs):
        sink.append((command, work_dir, kwargs))
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result

    def run_command(self, command, work_dir, **kwargs):
        return self._dispatch(self.commands, command, work_dir, kwargs)

    def run_sharded_verification(self, command, work_dir, **kwargs):
        return self._dispatch(self.shards, command, work_dir, kwargs)

    def to_verify_result(self, run, *, check_id, command, subject_sha):
        from hflow.compute_pool import ComputePool
        return ComputePool.to_verify_result(
            self, run, check_id=check_id, command=command, subject_sha=subject_sha,
        )


class CleanTreeAndVerifyOffloadTests(ResourceTestCase):
    def setUp(self):
        super().setUp()
        repo = tempfile.TemporaryDirectory()
        self.addCleanup(repo.cleanup)
        self.repo = Path(repo.name)
        self._git("init", "-q")
        self._git("config", "user.email", "verify@example.com")
        self._git("config", "user.name", "verify")
        (self.repo / "README").write_text("one\n", encoding="utf-8")
        self._git("add", "README")
        self._git("commit", "-q", "-m", "init")

    def _git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.repo), *args], check=True, capture_output=True, text=True,
        )

    def _write_pool(self, **pool):
        path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        path.write_text(json.dumps({"compute_pool": pool}), encoding="utf-8")

    def _real_ledger(self):
        from hflow.contracts import ExecutionSpec
        from hflow.ledger import Ledger

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        ledger = Ledger(root / "ledger.db", root / "runs")
        spec = ExecutionSpec(
            "task-1", "project", str(root), "title", "desc", request_id=f"req-{id(directory)}",
        )
        ledger.create_run(spec, run_id="run-verify", base_sha="abc", resolved_mode="decompose")
        return ledger

    def _pass_result(self, host="linux-a", output="remote-full"):
        return ComputeRunResult(
            ok=True, status="pass", exit_code=0, host=host, duration_ms=15,
            output=output, output_tail="remote-tail", env_fingerprint="remote-py",
        )

    def test_clean_tree_sha_rejects_dirty_untracked_and_missing_paths(self):
        expected = self._git("rev-parse", "--verify", "HEAD^{tree}").stdout.strip()
        self.assertEqual(_clean_git_tree_sha(str(self.repo)), expected)
        self.assertEqual(len(expected), 40)

        (self.repo / "README").write_text("two\n", encoding="utf-8")
        self.assertEqual(_clean_git_tree_sha(str(self.repo)), "")
        (self.repo / "README").write_text("one\n", encoding="utf-8")
        self.assertEqual(_clean_git_tree_sha(str(self.repo)), expected)

        (self.repo / "extra.txt").write_text("x\n", encoding="utf-8")
        self.assertEqual(_clean_git_tree_sha(str(self.repo)), "")
        (self.repo / "extra.txt").unlink()
        self.assertEqual(_clean_git_tree_sha(str(self.repo)), expected)
        self.assertEqual(_clean_git_tree_sha(str(self.repo / "missing")), "")

    def test_clean_tree_cache_hits_misses_and_skips_dirty_or_failed_runs(self):
        import hashlib
        import platform
        from contextlib import closing

        self._write_pool(verify_cache_ttl_secs=120)
        ledger = self._real_ledger()
        resources = ResourceManager(ledger)
        shell_calls = []
        original = subprocess.run

        def side_effect(argv, *args, **kwargs):
            if argv and argv[0] == "git":
                return original(argv, *args, **kwargs)
            shell_calls.append(argv)
            code = kwargs.pop("returncode", 0)
            return subprocess.CompletedProcess(argv, code, b"verified\n")

        tree = _clean_git_tree_sha(str(self.repo))
        cmd_hash = hashlib.sha256(b"pytest -q").hexdigest()
        fingerprint = (
            f"Python {platform.python_version()} / "
            f"{platform.system()} {platform.release()} {platform.machine()}"
        )
        env_key = hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()
        with patch("hflow.resources.subprocess.run", side_effect=side_effect):
            first = resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="s1", run_id="run-verify",
                task_id="task", attempt_id="a1", check_id="unit",
            )
            with closing(ledger._connect()) as db:
                deltas = [row["ttl"] for row in db.execute(
                    "SELECT expires_at - created_at AS ttl FROM verify_cache",
                )]
            self.assertEqual(deltas, [120])
            second = resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="s2", run_id="run-verify",
                task_id="task", attempt_id="a2",
            )
            (self.repo / "README").write_text("dirty\n", encoding="utf-8")
            dirty = resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="s3", run_id="run-verify",
            )
            dirty_again = resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="s4", run_id="run-verify",
            )
            (self.repo / "README").write_text("one\n", encoding="utf-8")
            other = resources.run_verification(
                "pytest -q tests", str(self.repo), subject_sha="s5", run_id="run-verify",
            )
            forced = resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="s6", run_id="run-verify", use_cache=False,
            )

        self.assertTrue(first.passed)
        self.assertFalse(first.cached)
        self.assertEqual(first.output_tail, "verified\n")
        stored = ledger.get_verify_cache(
            tree_sha=tree, cmd_hash=cmd_hash, env_key=env_key,
            cwd_key=_verify_cache_cwd_key(str(self.repo)),
        )
        self.assertIsNotNone(stored)
        self.assertTrue(stored.cached)
        self.assertTrue(second.cached)
        self.assertEqual(second.subject_sha, "s2")
        self.assertEqual(second.output_tail, "verified\n")
        self.assertFalse(dirty.cached)
        self.assertFalse(dirty_again.cached)
        self.assertFalse(other.cached)
        self.assertFalse(forced.cached)
        self.assertEqual(len(shell_calls), 5)
        saved = ledger.list_verify_results("run-verify")
        self.assertEqual([item.subject_sha for item in saved], ["s1", "s2", "s3", "s4", "s5", "s6"])
        self.assertTrue(saved[1].cached)
        self.assertFalse(saved[0].cached)

    def test_failed_result_is_not_reused(self):
        ledger = self._real_ledger()
        resources = ResourceManager(ledger)
        calls = []
        original = subprocess.run

        def side_effect(argv, *args, **kwargs):
            if argv and argv[0] == "git":
                return original(argv, *args, **kwargs)
            calls.append(argv)
            return subprocess.CompletedProcess(argv, 1, b"FAIL: test_old (pkg.test_widget.WidgetTests)\n")

        with patch("hflow.resources.subprocess.run", side_effect=side_effect):
            first = resources.run_verification("pytest -q", str(self.repo), subject_sha="s1", run_id="run-verify")
            second = resources.run_verification("pytest -q", str(self.repo), subject_sha="s2", run_id="run-verify")
        self.assertEqual(first.failure_domain, "verify_fail")
        self.assertEqual(first.failed_targets, ["pkg.test_widget.WidgetTests.test_old"])
        self.assertFalse(second.cached)
        self.assertEqual(len(calls), 2)
        self.assertEqual(ledger.verify_cache_stats()["count"], 0)

    def test_blank_command_skips_git_even_when_ledger_can_cache(self):
        resources = ResourceManager(_MemoryCache())
        with patch("hflow.resources.subprocess.run") as run:
            result = resources.run_verification(" \n\t ", str(self.repo), subject_sha="abc", run_id="run-verify")
        run.assert_not_called()
        self.assertEqual(result.status, "not_run")
        self.assertEqual(result.duration_ms, 0)

    def test_disabled_cache_runs_every_time(self):
        self._write_pool(verify_cache_enabled=False)
        resources = ResourceManager(_MemoryCache())
        with patch("hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess([], 0, b"ok\n")) as run:
            resources.run_verification("pytest -q", str(self.repo), subject_sha="s1")
            resources.run_verification("pytest -q", str(self.repo), subject_sha="s2")
        self.assertEqual(run.call_count, 2)

    def test_local_failure_extracts_targets_and_timeout_domain(self):
        output = b"FAIL: test_old (pkg.test_widget.WidgetTests)\n"
        with patch("hflow.resources.subprocess.run", return_value=subprocess.CompletedProcess([], 1, output)):
            failed = self.resources.run_verification("pytest -q", "/work", subject_sha="abc")
        self.assertEqual(failed.status, "fail")
        self.assertEqual(failed.host, "local")
        self.assertEqual(failed.failure_domain, "verify_fail")
        self.assertEqual(failed.failed_targets, ["pkg.test_widget.WidgetTests.test_old"])

        timeout = subprocess.TimeoutExpired(["/bin/sh"], 1, output=output)
        with patch("hflow.resources.subprocess.run", side_effect=timeout):
            timed = self.resources.run_verification("pytest -q", "/work", subject_sha="abc")
        self.assertEqual(timed.status, "timeout")
        self.assertEqual(timed.failure_domain, "timeout")
        self.assertEqual(timed.host, "local")
        self.assertEqual(timed.failed_targets, ["pkg.test_widget.WidgetTests.test_old"])

    def test_failing_cache_row_is_not_a_hit(self):
        from hflow.contracts import VerifyResult

        class FailCache(_MemoryCache):
            def get_verify_cache(self, *, tree_sha, cmd_hash, env_key, cwd_key="", now=None):
                return VerifyResult("old", "pytest -q", "old", "fail", exit_code=1)

        resources = ResourceManager(FailCache())
        with patch("hflow.resources._clean_git_tree_sha", return_value="c" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"ok\n")) as run:
            result = resources.run_verification("pytest -q", "/work", subject_sha="now")
        run.assert_called_once()
        self.assertTrue(result.passed)
        self.assertFalse(result.cached)
        self.assertEqual(len(resources.ledger.puts), 1)
        self.assertEqual(resources.ledger.puts[0]["tree_sha"], "c" * 40)
        self.assertEqual(resources.ledger.puts[0]["repo_path"], "/work")

    def test_cache_hit_skips_explicit_remote_host(self):
        ledger = _MemoryCache()
        resources = ResourceManager(ledger)
        pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=2)],
            self._pass_result(host="builder"),
        )
        with patch("hflow.resources._clean_git_tree_sha", return_value="c" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"ok\n")) as run:
            local_first = resources.run_verification("pytest -q", "/work", subject_sha="s1", run_id="run")
            # A local pass must NOT satisfy an explicit remote host request.
            remote_first = resources.run_verification(
                "pytest -q", "/work", subject_sha="s2", run_id="run",
                verify_host="builder", compute_pool=pool,
            )
            # Repeating the same remote host on the same clean tree hits cache without dispatching again.
            remote_cached = resources.run_verification(
                "pytest -q", "/work", subject_sha="s3", run_id="run",
                verify_host="builder", compute_pool=pool,
            )
            # Different target host must NOT reuse builder's cached pass.
            other_host = resources.run_verification(
                "pytest -q", "/work", subject_sha="s4", run_id="run",
                verify_host="other", compute_pool=pool,
            )
        run.assert_called_once()
        self.assertFalse(local_first.cached)
        self.assertFalse(remote_first.cached)
        self.assertTrue(remote_cached.cached)
        self.assertEqual(remote_cached.subject_sha, "s3")
        self.assertFalse(other_host.cached)
        self.assertEqual(pool.commands, [])
        self.assertEqual(len(pool.shards), 2)
        self.assertEqual([item[3].subject_sha for item in ledger.saved_checks], ["s1", "s2", "s3", "s4"])

    def test_remote_pass_log_shard_and_single_slot_routing(self):
        two = [
            ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1),
            ComputeNodeStatus(host_alias="linux-b", online=True, max_slots=1),
        ]
        wide = [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=4)]
        one = [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1, active_slots=0)]
        busy = [
            ComputeNodeStatus(host_alias="down", online=False, max_slots=4),
            ComputeNodeStatus(host_alias="local", online=True, max_slots=8),
            ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1),
        ]
        cases = (
            ("shard-two", two, None, "shards"),
            ("shard-wide", wide, None, "shards"),
            ("one-slot", one, None, "commands"),
            ("shard-off", two, False, "commands"),
            ("busy", busy, None, "commands"),
        )
        for name, nodes, shard, sink_name in cases:
            with self.subTest(name=name):
                pool = _FakePool(nodes, self._pass_result())
                with tempfile.TemporaryDirectory() as root, \
                        patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                        patch("hflow.resources.subprocess.run") as local:
                    result = self.resources.run_verification(
                        "pytest -q", "/work", subject_sha="abc", check_id="unit", timeout_secs=42,
                        verify_host="builder", required_capabilities=("gpu",), shard=shard,
                        compute_pool=pool, log_dir=Path(root),
                    )
                    log = Path(result.log_ref)
                    self.assertEqual(log.read_text(encoding="utf-8"), "remote-full")
                local.assert_not_called()
                sink = pool.shards if sink_name == "shards" else pool.commands
                other = pool.commands if sink_name == "shards" else pool.shards
                self.assertEqual(other, [])
                self.assertEqual(len(sink), 1)
                _command, work_dir, kwargs = sink[0]
                self.assertEqual(work_dir, "/work")
                self.assertEqual(kwargs["preferred_host"], "builder")
                self.assertEqual(kwargs["required_capabilities"], ("gpu",))
                self.assertEqual(kwargs["timeout_secs"], 42)
                self.assertEqual(kwargs["check_id"], "unit")
                self.assertEqual(kwargs["subject_sha"], "abc")
                self.assertIs(kwargs["fallback_local"], False)
                self.assertEqual(result.host, "linux-a")
                self.assertTrue(result.passed)
                self.assertFalse(result.cached)

    def test_remote_verify_fail_does_not_fall_back(self):
        failed = ComputeRunResult(
            ok=False, status="fail", exit_code=1, host="linux-a", failure_domain="verify_fail",
            output="FAILED tests/test_api.py::test_post\n",
            output_tail="FAILED tests/test_api.py::test_post\n",
            failed_targets=["tests/test_api.py::test_post"],
        )
        pool = _FakePool([ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1)], failed)
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="builder", compute_pool=pool,
            )
        local.assert_not_called()
        self.assertEqual(pool.shards, [])
        self.assertEqual(len(pool.commands), 1)
        self.assertEqual(result.status, "fail")
        self.assertEqual(result.failure_domain, "verify_fail")
        self.assertEqual(result.host, "linux-a")
        self.assertEqual(result.failed_targets, ["tests/test_api.py::test_post"])

    def test_remote_local_fallback_strips_sre_token_envs(self):
        import threading
        from hflow.contracts import DEFAULT_SRE_TOKEN_ENV

        custom = "CUSTOM_SRE_TOKEN"
        pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)],
            ComputeRunResult(ok=False, status="error", host="builder", failure_domain="remote_env_error"),
        )
        pool._sre_reporter = type("Reporter", (), {"current_config": lambda self: {"token_env": custom}})()
        event = threading.Event()
        with patch.dict(os.environ, {DEFAULT_SRE_TOKEN_ENV: "default-secret", custom: "custom-secret"}), \
                patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.compute_pool_config",
                      return_value={"enabled": True, "mode": "remote", "fallback_local": True, "verify_cache_enabled": False}), \
                patch("hflow.resources.subprocess.Popen") as popen:
            popen.return_value.poll.return_value = 0
            popen.return_value.returncode = 0
            popen.return_value.stdout.read.return_value = b"ok\n"
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="builder",
                compute_pool=pool, stop_event=event,
            )
        self.assertTrue(result.passed)
        self.assertEqual(result.host, "local")
        env = popen.call_args.kwargs["env"]
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, env)
        self.assertNotIn(custom, env)

    def test_remote_env_error_and_oserror_fall_back_then_cache(self):
        ledger = _MemoryCache()
        resources = ResourceManager(ledger)
        env_error = ComputeRunResult(
            ok=False, status="error", host="linux-a", failure_domain="remote_env_error",
            output="ssh failed", output_tail="ssh failed",
        )
        pool = _FakePool([ComputeNodeStatus(host_alias="builder", online=True, max_slots=2)], env_error)
        with patch("hflow.resources._clean_git_tree_sha", return_value="b" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"local-ok\n")) as local:
            first = resources.run_verification(
                "pytest -q", "/work", subject_sha="s1", verify_host="builder", compute_pool=pool,
            )
            # Fallback ran locally, so a subsequent local request hits the local cache...
            local_hit = resources.run_verification(
                "pytest -q", "/work", subject_sha="s2", verify_host="local", compute_pool=pool,
            )
            # ...while an explicit remote request must NOT falsely claim builder passed.
            remote_retry = resources.run_verification(
                "pytest -q", "/work", subject_sha="s3", verify_host="builder", compute_pool=pool,
            )
        self.assertEqual(first.host, "local")
        self.assertEqual(first.output_tail, "local-ok\n")
        self.assertTrue(first.passed)
        self.assertFalse(first.cached)
        self.assertTrue(local_hit.cached)
        self.assertEqual(local_hit.subject_sha, "s2")
        self.assertFalse(remote_retry.cached)
        self.assertEqual(len(pool.shards), 2)
        self.assertEqual(local.call_count, 2)

        broken = _FakePool([ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)], OSError("ssh down"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="e" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"again\n")) as local:
            recovered = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="auto", compute_pool=broken,
            )
        self.assertEqual(recovered.host, "local")
        self.assertEqual(recovered.output_tail, "again\n")
        self.assertEqual(len(broken.commands), 1)
        local.assert_called_once()

    def test_dirty_tree_stays_local_even_when_caller_sets_a_host(self):
        pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=2)],
            self._pass_result(),
        )
        self._write_pool(enabled=True, mode="auto")
        with patch("hflow.resources._clean_git_tree_sha", return_value=""), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"local\n")) as local:
            dirty = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", compute_pool=pool,
            )
        local.assert_called_once()
        self.assertEqual(pool.commands, [])
        self.assertEqual(pool.shards, [])
        self.assertEqual(dirty.host, "local")

        pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)],
            self._pass_result(host="builder"),
        )
        with patch("hflow.resources._clean_git_tree_sha", return_value=""), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"local dirty\n")) as local:
            forced = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="builder", compute_pool=pool,
            )
        local.assert_called_once()
        self.assertEqual(pool.commands, [])
        self.assertEqual(forced.host, "local")
        self.assertEqual(forced.output_tail, "local dirty\n")

    def test_host_selection_follows_argument_config_and_mode(self):
        node = [ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)]
        self._write_pool(enabled=True, mode="auto")
        pool = _FakePool(node, self._pass_result())
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            auto = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", compute_pool=pool,
            )
        local.assert_not_called()
        self.assertEqual(pool.commands[0][2]["preferred_host"], "auto")
        self.assertEqual(auto.host, "linux-a")

        pool = _FakePool(node, self._pass_result())
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"local\n")) as local:
            local_only = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="local", compute_pool=pool,
            )
        self.assertEqual(pool.commands, [])
        self.assertEqual(local_only.host, "local")
        local.assert_called_once()

        self._write_pool(enabled=False, verify_host="builder")
        pool = _FakePool(node, self._pass_result(host="builder"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"stayed local\n")) as local:
            configured = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", compute_pool=pool,
            )
        local.assert_called_once()
        self.assertEqual(pool.commands, [])
        self.assertEqual(configured.host, "local")
        self.assertEqual(configured.output_tail, "stayed local\n")

        pool = _FakePool(node, self._pass_result())
        forced_off = {
            "enabled": True, "mode": "off", "verify_host": "", "verify_cache_enabled": False,
            "verify_cache_ttl_secs": 86400, "shard_verify": True,
        }
        with patch("hflow.resources.compute_pool_config", return_value=forced_off), \
                patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"local\n")) as local:
            stayed = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", compute_pool=pool,
            )
        self.assertEqual(pool.commands, [])
        self.assertEqual(stayed.host, "local")
        local.assert_called_once()

    def test_manager_reuses_one_compute_pool(self):
        sentinel = _FakePool(
            [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=2)],
            self._pass_result(),
        )
        with patch("hflow.resources.ComputePool", return_value=sentinel) as ctor, \
                patch("hflow.resources._clean_git_tree_sha", return_value="d" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            self.resources.run_verification("pytest -q", "/work", subject_sha="s1", verify_host="auto")
            self.resources.run_verification("pytest -q", "/work", subject_sha="s2", verify_host="auto")
        self.assertEqual(ctor.call_count, 1)
        self.assertEqual(len(sentinel.shards), 2)
        self.assertEqual(sentinel.commands, [])
        local.assert_not_called()

    def test_aborted_shard_result_does_not_fall_back_local(self):
        aborted = ComputeRunResult(
            ok=False, status="error", host="builder", failure_domain="aborted",
            shard_results=[{"status": "error", "failure_domain": "aborted"}],
        )
        pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=2)], aborted,
        )
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", shard=True,
                verify_host="builder", compute_pool=pool,
            )
        local.assert_not_called()
        self.assertEqual(result.failure_domain, "aborted")

    def test_preaborted_offload_skips_pool_and_local_fallback(self):
        import threading

        class FailingProbePool(_FakePool):
            def list_nodes(self, refresh: bool = False):
                raise AssertionError("pre-aborted verification must not probe pool nodes")

        ledger = _MemoryCache()
        resources = ResourceManager(ledger)
        pool = FailingProbePool([], self._pass_result())
        stop_event = threading.Event()
        stop_event.set()
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run") as local, \
                patch.object(ledger, "get_verify_cache", side_effect=AssertionError("must not hit cache when aborted")):
            result = resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="auto",
                compute_pool=pool, stop_event=stop_event,
            )
        self.assertEqual((pool.commands, pool.shards), ([], []))
        local.assert_not_called()
        self.assertEqual(result.status, "error")
        self.assertEqual(result.failure_domain, "aborted")

    def test_offload_abort_is_forwarded_and_skips_local_fallback(self):
        import threading

        class AbortPool(_FakePool):
            def run_command(self, command, work_dir, *, subject_sha="", preferred_host="auto",
                            required_capabilities=(), timeout_secs=None, env=None, fallback_local=None,
                            check_id="default", stop_event=None):
                self.stop_event = stop_event
                stop_event.set()
                return ComputeRunResult(ok=False, status="error", host="builder", failure_domain="aborted")

        pool = AbortPool([ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)], self._pass_result())
        stop_event = threading.Event()
        with patch("hflow.resources._clean_git_tree_sha", return_value="a" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", verify_host="builder",
                compute_pool=pool, stop_event=stop_event,
            )
        self.assertIs(pool.stop_event, stop_event)
        self.assertEqual(result.failure_domain, "aborted")
        local.assert_not_called()

    def test_remote_env_error_respects_fallback_local_false(self):
        self._write_pool(enabled=True, fallback_local=False, verify_cache_enabled=False)
        node = [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1)]
        env_err = ComputeRunResult(
            ok=False, status="error", host="linux-a",
            failure_domain="remote_env_error", output_tail="ssh down",
        )
        pool = _FakePool(node, env_err)
        with patch("hflow.resources._clean_git_tree_sha", return_value="e" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", compute_pool=pool,
            )
        local.assert_not_called()
        self.assertFalse(result.passed)
        self.assertEqual(result.status, "error")
        self.assertEqual(result.failure_domain, "remote_env_error")
        self.assertEqual(result.host, "linux-a")

    def test_verify_cache_key_includes_working_directory(self):
        nested = self.repo / "pkg"
        nested.mkdir()
        (nested / "keep.txt").write_text("k\n", encoding="utf-8")
        self._git("add", "pkg/keep.txt")
        self._git("commit", "-qm", "track pkg")
        resources = ResourceManager(self._real_ledger())
        root = resources.run_verification("test -f README", str(self.repo), subject_sha="s1")
        child = resources.run_verification("test -f README", str(nested), subject_sha="s2")
        again = resources.run_verification("test -f README", str(self.repo), subject_sha="s3", use_cache=False)
        self.assertTrue(root.passed)
        self.assertFalse(root.cached)
        self.assertFalse(child.passed)
        self.assertFalse(child.cached)
        self.assertTrue(again.passed)
        self.assertFalse(again.cached)

    def test_failing_shard_does_not_mask_remote_env_error(self):
        self._write_pool(enabled=True, fallback_local=True, verify_cache_enabled=False, shard_verify=True)
        masked = ComputeRunResult(
            ok=False, status="fail", host="linux-a", failure_domain="verify_fail",
            failed_targets=["tests/test_a.py::test_one"],
            shard_results=[
                {"status": "fail", "failure_domain": "verify_fail"},
                {"status": "error", "failure_domain": "remote_env_error"},
            ],
        )
        pool = _FakePool(
            [
                ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=2),
                ComputeNodeStatus(host_alias="linux-b", online=True, max_slots=2),
            ],
            masked,
        )
        with patch("hflow.resources._clean_git_tree_sha", return_value="e" * 40), \
                patch("hflow.resources.subprocess.run",
                      return_value=subprocess.CompletedProcess([], 0, b"local suite\n")) as local:
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", shard=True, compute_pool=pool,
            )
        local.assert_called_once()
        self.assertEqual(result.host, "local")
        self.assertEqual(result.output_tail, "local suite\n")
        self.assertEqual(len(pool.shards), 1)

    def test_explicit_shard_true_passes_force_shard_even_when_config_disabled(self):
        self._write_pool(enabled=True, shard_verify=False, verify_cache_enabled=False)
        pool = _FakePool(
            [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=2)],
            self._pass_result(host="linux-a"),
        )
        with patch("hflow.resources._clean_git_tree_sha", return_value="f" * 40), \
                patch("hflow.resources.subprocess.run") as local:
            result = self.resources.run_verification(
                "pytest -q", "/work", subject_sha="abc", shard=True, max_shards=2, compute_pool=pool,
            )
        local.assert_not_called()
        self.assertTrue(result.passed)
        self.assertEqual(len(pool.shards), 1)
        self.assertTrue(pool.shards[0][2].get("force_shard"))
        self.assertEqual(pool.shards[0][2].get("max_shards"), 2)

    def test_remote_cache_isolates_subject_commits_failover_hosts_and_mixed_results(self):
        # Commit 1 vs Commit 2 in real git repo: remote verification of Commit 1 must never satisfy HEAD (Commit 2).
        sha1 = subprocess.run(
            ["git", "-C", str(self.repo), "rev-parse", "HEAD"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()
        (self.repo / "README").write_text("two\n", encoding="utf-8")
        self._git("add", "README")
        self._git("commit", "-qm", "second commit")
        sha2 = subprocess.run(
            ["git", "-C", str(self.repo), "rev-parse", "HEAD"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()

        ledger = self._real_ledger()
        resources = ResourceManager(ledger)
        pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)],
            self._pass_result(host="builder"),
        )
        old_pass = resources.run_verification(
            "pytest -q", str(self.repo), subject_sha=sha1, verify_host="builder", compute_pool=pool,
        )
        head_run = resources.run_verification(
            "pytest -q", str(self.repo), subject_sha=sha2, verify_host="builder", compute_pool=pool,
        )
        head_cached = resources.run_verification(
            "pytest -q", str(self.repo), subject_sha=sha2, verify_host="builder", compute_pool=pool,
        )
        self.assertFalse(old_pass.cached)
        self.assertFalse(head_run.cached)
        self.assertTrue(head_cached.cached)
        self.assertEqual(len(pool.commands), 2)

        # Failover host ("backup") must NOT satisfy a subsequent explicit request for "builder".
        failover_pool = _FakePool(
            [ComputeNodeStatus(host_alias="backup", online=True, max_slots=1)],
            self._pass_result(host="backup"),
        )
        first_failover = resources.run_verification(
            "pytest -q other", str(self.repo), subject_sha=sha2, verify_host="builder", compute_pool=failover_pool,
        )
        second_builder = resources.run_verification(
            "pytest -q other", str(self.repo), subject_sha=sha2, verify_host="builder", compute_pool=failover_pool,
        )
        backup_hit = resources.run_verification(
            "pytest -q other", str(self.repo), subject_sha=sha2, verify_host="backup", compute_pool=failover_pool,
        )
        self.assertFalse(first_failover.cached)
        self.assertFalse(second_builder.cached)
        self.assertTrue(backup_hit.cached)
        self.assertEqual(len(failover_pool.commands), 2)

        # Mixed local + remote execution must NOT be stored as remote cache evidence.
        mixed_pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)],
            self._pass_result(host="local,builder"),
        )
        m1 = resources.run_verification(
            "pytest -q mixed", str(self.repo), subject_sha=sha2, verify_host="builder", compute_pool=mixed_pool,
        )
        m2 = resources.run_verification(
            "pytest -q mixed", str(self.repo), subject_sha=sha2, verify_host="builder", compute_pool=mixed_pool,
        )
        self.assertFalse(m1.cached)
        self.assertFalse(m2.cached)
        self.assertEqual(len(mixed_pool.commands), 2)

        # Changing the available auto fleet must invalidate an auto pass from a different fleet.
        pool_a = _FakePool(
            [ComputeNodeStatus(host_alias="fleet-a", online=True, max_slots=1)],
            self._pass_result(host="fleet-a"),
        )
        pool_b = _FakePool(
            [ComputeNodeStatus(host_alias="fleet-b", online=True, max_slots=1)],
            self._pass_result(host="fleet-b"),
        )
        auto_a = resources.run_verification(
            "pytest -q auto-fleet", str(self.repo), subject_sha=sha2, verify_host="auto", compute_pool=pool_a,
        )
        auto_b = resources.run_verification(
            "pytest -q auto-fleet", str(self.repo), subject_sha=sha2, verify_host="auto", compute_pool=pool_b,
        )
        self.assertFalse(auto_a.cached)
        self.assertFalse(auto_b.cached)
        self.assertEqual(auto_b.host, "fleet-b")

        # Historical commit remote env error must NOT silently fall back to controller HEAD worktree.
        env_err = ComputeRunResult(
            ok=False, status="error", host="builder", failure_domain="remote_env_error", output_tail="ssh down",
        )
        hist_pool = _FakePool([ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)], env_err)
        with patch("hflow.resources.subprocess.run", wraps=subprocess.run) as run_spy:
            hist_res = resources.run_verification(
                "pytest -q hist", str(self.repo), subject_sha=sha1, verify_host="builder", compute_pool=hist_pool,
            )
        self.assertFalse(hist_res.passed)
        self.assertEqual(hist_res.failure_domain, "remote_env_error")
        self.assertFalse(any(call.args and call.args[0] and call.args[0][0] == "/bin/sh" for call in run_spy.call_args_list))

        # Subject ref is pinned once to an immutable commit SHA before offloading.
        pin_pool = _FakePool(
            [ComputeNodeStatus(host_alias="builder", online=True, max_slots=1)],
            self._pass_result(host="builder"),
        )
        resources.run_verification(
            "pytest -q pin-ref", str(self.repo), subject_sha="HEAD", verify_host="builder", compute_pool=pin_pool,
        )
        self.assertEqual(pin_pool.commands[0][2]["subject_sha"], sha2)

    def test_run_verification_force_local_and_s5_kwargs_forwarding(self):
        nodes_one = [
            ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1),
        ]
        nodes_two = [
            ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1),
            ComputeNodeStatus(host_alias="linux-b", online=True, max_slots=1),
        ]
        pool_local = _FakePool(nodes_one, self._pass_result(host="linux-a"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="b" * 40), \
                patch("hflow.resources.subprocess.run") as local_run:
            local_run.return_value = subprocess.CompletedProcess([], 0, stdout="ok", stderr="")
            res = self.resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="abc", verify_host="linux-a",
                compute_pool=pool_local, force_local=True,
            )
        self.assertTrue(res.passed)
        self.assertEqual(res.host, "local")
        self.assertEqual((pool_local.commands, pool_local.shards), ([], []))
        local_run.assert_called_once()

        # Single-slot command offload forwards clean_untracked/preserve_build_outputs.
        pool_cmd = _FakePool(nodes_one, self._pass_result(host="linux-a"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="c" * 40):
            res_cmd = self.resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="abc", verify_host="linux-a",
                compute_pool=pool_cmd, clean_untracked=False, preserve_build_outputs=True,
            )
        self.assertTrue(res_cmd.passed)
        self.assertEqual(len(pool_cmd.commands), 1)
        cmd_kwargs = pool_cmd.commands[0][2]
        self.assertIs(cmd_kwargs["clean_untracked"], False)
        self.assertIs(cmd_kwargs["preserve_build_outputs"], True)

        # Sharded offload forwards clean_untracked/preserve_build_outputs and eligible prefer_host.
        pool_shard = _FakePool(nodes_two, self._pass_result(host="linux-b"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="d" * 40):
            res_shard = self.resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="abc", verify_host="auto",
                compute_pool=pool_shard, clean_untracked=False, preserve_build_outputs=True,
                prefer_host="linux-b",
            )
        self.assertTrue(res_shard.passed)
        self.assertEqual(len(pool_shard.shards), 1)
        shard_kwargs = pool_shard.shards[0][2]
        self.assertEqual(shard_kwargs["preferred_host"], "linux-b")
        self.assertIs(shard_kwargs["clean_untracked"], False)
        self.assertIs(shard_kwargs["preserve_build_outputs"], True)

        # Ineligible prefer_host leaves preferred_host as "auto".
        pool_fallback = _FakePool(nodes_two, self._pass_result(host="linux-a"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="e" * 40):
            self.resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="abc", verify_host="auto",
                compute_pool=pool_fallback, prefer_host="offline-node",
            )
        self.assertEqual(pool_fallback.shards[0][2]["preferred_host"], "auto")

        # Narrow pool methods without s5 kwargs continue to work without TypeError.
        class _NarrowPool:
            def __init__(self, result):
                self.result = result
                self.calls = []

            def list_nodes(self, refresh=False):
                return list(nodes_one)

            def run_command(self, command, work_dir, subject_sha="", preferred_host="auto",
                            required_capabilities=(), timeout_secs=60, fallback_local=False, check_id="default"):
                self.calls.append((command, work_dir, preferred_host))
                return self.result

            def to_verify_result(self, run, *, check_id, command, subject_sha):
                from hflow.compute_pool import ComputePool
                return ComputePool.to_verify_result(
                    self, run, check_id=check_id, command=command, subject_sha=subject_sha,
                )

        narrow = _NarrowPool(self._pass_result(host="linux-a"))
        with patch("hflow.resources._clean_git_tree_sha", return_value="f" * 40):
            res_narrow = self.resources.run_verification(
                "pytest -q", str(self.repo), subject_sha="abc", verify_host="linux-a",
                compute_pool=narrow, clean_untracked=False, preserve_build_outputs=True,
            )
        self.assertTrue(res_narrow.passed)
        self.assertEqual(len(narrow.calls), 1)

    def test_run_verification_sequence_bypasses_step_cache_and_restarts_on_fallback(self):
        import shutil
        from hflow.compute_pool import ComputePool
        from hflow.contracts import FleetNode

        sha = self._git("rev-parse", "HEAD").stdout.strip()
        ledger = self._real_ledger()
        resources = ResourceManager(ledger)
        build_cmd = 'mkdir -p dist && echo built-v1 > dist/artifact.txt'
        test_cmd = 'test "$(cat dist/artifact.txt)" = built-v1'

        # 1) Local sequence with default verify_cache_enabled=True: even if Step 1 is pre-cached
        # as a passing single check, run_verification_sequence MUST STILL execute Step 1 so Step 2
        # sees the artifact!
        self._write_pool(enabled=False, verify_cache_enabled=True)
        seeded = resources.run_verification(build_cmd, str(self.repo), subject_sha=sha, use_cache=True)
        self.assertTrue(seeded.passed)
        shutil.rmtree(self.repo / "dist")
        self.assertFalse((self.repo / "dist").exists())

        # Sanity: single run_verification hits cache and does NOT recreate dist/artifact.txt.
        cached_single = resources.run_verification(build_cmd, str(self.repo), subject_sha=sha, use_cache=True)
        self.assertTrue(cached_single.cached)
        self.assertFalse((self.repo / "dist" / "artifact.txt").exists())

        # Multi-step sequence bypasses per-step cache so Step 1 executes and Step 2 passes!
        local_seq = resources.run_verification_sequence(
            [build_cmd, test_cmd], str(self.repo), subject_sha=sha,
            check_ids=["shard-1", "shard-2"], use_cache=True,
        )
        self.assertEqual(len(local_seq), 2)
        self.assertTrue(all(r.passed for r in local_seq), local_seq)
        self.assertTrue(all(not r.cached for r in local_seq), local_seq)
        self.assertEqual([r.host for r in local_seq], ["local", "local"])
        shutil.rmtree(self.repo / "dist")

        # 2) Remote offload sequence with default verify_cache_enabled=True and real ComputePool:
        # Step 1 pre-seeded in remote cache MUST still execute inside the held remote slot.
        remote_dir_ctx = tempfile.TemporaryDirectory()
        self.addCleanup(remote_dir_ctx.cleanup)
        remote_home = Path(remote_dir_ctx.name) / "seq-remote-home"
        remote_home.mkdir()
        remote_tmp = remote_home / "tmp"
        remote_tmp.mkdir()
        pool_cfg = {
            "enabled": True, "mode": "auto", "hosts": ["remote-a"], "exclude_hosts": [],
            "max_slots": {"remote-a": 2}, "fallback_local": True, "shard_verify": False,
            "verify_cache_enabled": True,
            "remote_timeout_secs": 60, "circuit_cooldown_secs": 300,
            "min_free_mem_mb": 512, "min_free_disk_mb": 512,
        }
        self._write_pool(**pool_cfg)
        node_a = FleetNode("remote-a", "remote-a", online=True, ncpu=4, mem_free_mb=4096, disk_free_mb=4096)

        def run_local_ssh(argv, *, timeout=None, input=None, **kwargs):
            env = {**os.environ, "HOME": str(remote_home), "TMPDIR": str(remote_tmp), **(kwargs.get("env") or {})}
            for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
                env.pop(key, None)
            if argv[0] == "ssh":
                argv = ["sh", "-c", argv[-1]]
            return subprocess.run(
                argv, cwd=kwargs.get("cwd"), env=env, input=input,
                capture_output=True, timeout=max(timeout or 0, 45),
            )

        pool = ComputePool(config={"compute_pool": pool_cfg}, run_cmd=run_local_ssh)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[node_a]):
            # Seed remote cache for Step 1.
            seeded_remote = resources.run_verification(
                build_cmd, str(self.repo), subject_sha=sha, verify_host="remote-a",
                compute_pool=pool, use_cache=True,
            )
            self.assertTrue(seeded_remote.passed, seeded_remote)
            self.assertEqual(seeded_remote.host, "remote-a")
            cached_remote = resources.run_verification(
                build_cmd, str(self.repo), subject_sha=sha, verify_host="remote-a",
                compute_pool=pool, use_cache=True,
            )
            self.assertTrue(cached_remote.cached)

            # Now run sequence: Step 1 cleans slot & builds fresh artifact, Step 2 consumes it.
            remote_seq = resources.run_verification_sequence(
                [build_cmd, test_cmd], str(self.repo), subject_sha=sha, verify_host="remote-a",
                compute_pool=pool, check_ids=["shard-1", "shard-2"], use_cache=True,
            )
            self.assertEqual(len(remote_seq), 2)
            self.assertTrue(all(r.passed for r in remote_seq), remote_seq)
            self.assertTrue(all(not r.cached for r in remote_seq), remote_seq)
            self.assertEqual([r.host for r in remote_seq], ["remote-a", "remote-a"])

            # 3) Remote env error at Step 2 triggers full local fallback from Step 1.
            real_exec = pool._execute

            def drop_step2(cmd, timeout, env, started, *, work_dir, node=None, slot=0, **kw):
                if node is not None and "artifact.txt" in cmd and "mkdir" not in cmd:
                    return pool._result(255, "ssh connection lost", started, node=node, slot=slot)
                return real_exec(cmd, timeout, env, started, work_dir=work_dir, node=node, slot=slot, **kw)

            with patch.object(pool, "_execute", side_effect=drop_step2):
                fallback_seq = resources.run_verification_sequence(
                    [build_cmd, test_cmd], str(self.repo), subject_sha=sha, verify_host="remote-a",
                    compute_pool=pool, check_ids=["shard-1", "shard-2"],
                )
            self.assertEqual(len(fallback_seq), 2)
            self.assertTrue(all(r.passed for r in fallback_seq), fallback_seq)
            self.assertEqual([r.host for r in fallback_seq], ["local", "local"])

    def test_run_verification_sequence_stops_on_log_save_error_and_remote_env_error(self):
        import shutil

        class _SequencePool(_FakePool):
            def __init__(self, nodes, seq_results):
                super().__init__(nodes, seq_results[0] if seq_results else None)
                self.seq_results = list(seq_results)
                self.sequences = []

            def run_command_sequence(self, commands, work_dir, **kwargs):
                self.sequences.append((list(commands), work_dir, dict(kwargs)))
                return list(self.seq_results)

        sha = self._git("rev-parse", "HEAD").stdout.strip()
        nodes = [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1)]

        # 1) Remote log-save failure on Step 1 must fail Step 1 and stop immediately without
        #    appending or persisting Step 2's pass.
        ledger_log = self._real_ledger()
        resources_log = ResourceManager(ledger_log)
        self._write_pool(enabled=True, mode="auto", fallback_local=True, verify_cache_enabled=False)
        pool_log = _SequencePool(
            nodes,
            [
                self._pass_result(host="linux-a", output="step1-ok"),
                self._pass_result(host="linux-a", output="step2-ok"),
            ],
        )
        log_dir = Path(tempfile.mkdtemp(prefix="hflow-seq-log-"))
        self.addCleanup(shutil.rmtree, log_dir, True)
        write_calls = []

        def fail_step1_log(target_dir, payload):
            write_calls.append((target_dir, payload))
            if len(write_calls) == 1:
                raise OSError("disk full")
            return str(target_dir / "step2.log")

        with patch("hflow.resources._write_verify_log", side_effect=fail_step1_log):
            seq = resources_log.run_verification_sequence(
                ["echo step1", "echo step2"],
                str(self.repo),
                subject_sha=sha,
                run_id="run-verify",
                task_id="t-log",
                attempt_id="att-log",
                check_ids=["shard-1", "shard-2"],
                log_dir=log_dir,
                verify_host="linux-a",
                compute_pool=pool_log,
            )

        self.assertEqual(len(pool_log.sequences), 1)
        self.assertEqual(len(write_calls), 1)
        self.assertEqual(len(seq), 1)
        self.assertEqual(seq[0].check_id, "shard-1")
        self.assertEqual(seq[0].status, "error")
        self.assertFalse(seq[0].passed)
        self.assertIn("Could not save verification log", seq[0].output_tail)
        self.assertIn("disk full", seq[0].output_tail)
        saved_log = ledger_log.list_verify_results("run-verify")
        self.assertEqual(len(saved_log), 1)
        self.assertEqual(saved_log[0].check_id, "shard-1")
        self.assertEqual(saved_log[0].status, "error")
        self.assertFalse(saved_log[0].passed)

        # 2) [remote_env_error_step1, pass_step2] with fallback_local=True triggers full local
        #    fallback and never returns or saves the remote Step 2 pass.
        remote_err_runs = [
            ComputeRunResult(
                ok=False, status="error", host="linux-a",
                failure_domain="remote_env_error", output_tail="ssh reset",
            ),
            self._pass_result(host="linux-a", output="remote-step2-pass"),
        ]
        ledger_fb = self._real_ledger()
        resources_fb = ResourceManager(ledger_fb)
        self._write_pool(enabled=True, mode="auto", fallback_local=True, verify_cache_enabled=False)
        pool_fb = _SequencePool(nodes, remote_err_runs)
        fb_seq = resources_fb.run_verification_sequence(
            ["echo local-step1", "echo local-step2"],
            str(self.repo),
            subject_sha=sha,
            run_id="run-verify",
            task_id="t-fb",
            attempt_id="att-fb",
            check_ids=["shard-1", "shard-2"],
            verify_host="linux-a",
            compute_pool=pool_fb,
        )
        self.assertEqual(len(pool_fb.sequences), 1)
        self.assertEqual(len(fb_seq), 2)
        self.assertEqual([r.host for r in fb_seq], ["local", "local"])
        self.assertTrue(all(r.passed for r in fb_seq))
        self.assertIn("local-step1", fb_seq[0].output_tail)
        self.assertIn("local-step2", fb_seq[1].output_tail)
        self.assertNotIn("remote-step2-pass", fb_seq[1].output_tail)
        saved_fb = ledger_fb.list_verify_results("run-verify")
        self.assertEqual([r.host for r in saved_fb], ["local", "local"])
        self.assertTrue(all("remote-step2-pass" not in r.output_tail for r in saved_fb))

        # 3) [remote_env_error_step1, pass_step2] with fallback_local=False returns ONLY
        #    Step 1's remote_env_error and does not append or persist Step 2's pass.
        ledger_nofb = self._real_ledger()
        resources_nofb = ResourceManager(ledger_nofb)
        self._write_pool(enabled=True, mode="auto", fallback_local=False, verify_cache_enabled=False)
        pool_nofb = _SequencePool(nodes, remote_err_runs)
        nofb_seq = resources_nofb.run_verification_sequence(
            ["echo local-step1", "echo local-step2"],
            str(self.repo),
            subject_sha=sha,
            run_id="run-verify",
            task_id="t-nofb",
            attempt_id="att-nofb",
            check_ids=["shard-1", "shard-2"],
            verify_host="linux-a",
            compute_pool=pool_nofb,
        )
        self.assertEqual(len(pool_nofb.sequences), 1)
        self.assertEqual(len(nofb_seq), 1)
        self.assertEqual(nofb_seq[0].check_id, "shard-1")
        self.assertEqual(nofb_seq[0].status, "error")
        self.assertFalse(nofb_seq[0].passed)
        self.assertEqual(nofb_seq[0].failure_domain, "remote_env_error")
        saved_nofb = ledger_nofb.list_verify_results("run-verify")
        self.assertEqual(len(saved_nofb), 1)
        self.assertEqual(saved_nofb[0].check_id, "shard-1")
        self.assertEqual(saved_nofb[0].status, "error")
        self.assertFalse(saved_nofb[0].passed)


class StaleCatalogRefreshWiringTests(ResourceTestCase):
    def test_default_stack_auto_refreshes_only_outside_worker(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("HFLOW_WORKER", None)
            outside = ResourceManager(self.ledger)
            self.assertTrue(outside._stack()._auto_refresh_stale)
        with patch.dict(os.environ, {"HFLOW_WORKER": "1"}):
            inside = ResourceManager(self.ledger)
            self.assertFalse(inside._stack()._auto_refresh_stale)


class VerifyCacheCanonicalRepoKeyTests(ResourceTestCase):
    def _git(self, repo: Path, *args: str) -> str:
        proc = subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return proc.stdout.strip()

    def _init_repo(self, repo: Path) -> str:
        repo.mkdir(parents=True, exist_ok=True)
        self._git(repo, "init", "-q")
        self._git(repo, "config", "user.email", "test@example.com")
        self._git(repo, "config", "user.name", "Test")
        (repo / "README").write_text("hello\n", encoding="utf-8")
        (repo / "pkg").mkdir()
        (repo / "pkg" / "mod.py").write_text("VALUE = 1\n", encoding="utf-8")
        self._git(repo, "add", ".")
        self._git(repo, "commit", "-qm", "init")
        return self._git(repo, "rev-parse", "HEAD")

    def test_same_repo_worktree_and_audit_clone_share_cwd_key_and_hit_verify_cache(self):
        from hflow.ledger import Ledger
        from hflow.resources import canonical_verify_repo_key

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            main_repo = root / "main-repo"
            other_repo = root / "other-repo"
            non_git = root / "plain-dir"
            non_git.mkdir()
            sha = self._init_repo(main_repo)
            self._init_repo(other_repo)

            worktree = root / "hflow-wt" / "worktree"
            worktree.parent.mkdir(parents=True, exist_ok=True)
            self._git(main_repo, "worktree", "add", "-q", str(worktree))

            audit_from_main = root / "hflow-audit-1" / "subject"
            subprocess.run(["git", "clone", "-q", str(main_repo), str(audit_from_main)], check=True)
            audit_from_wt = root / "hflow-audit-2" / "subject"
            subprocess.run(["git", "clone", "-q", str(worktree), str(audit_from_wt)], check=True)

            # 1) Without remote.origin.url on main_repo, main + worktree + audit clones all match.
            main_key = canonical_verify_repo_key(str(main_repo))
            self.assertEqual(canonical_verify_repo_key(str(worktree)), main_key)
            self.assertEqual(canonical_verify_repo_key(str(audit_from_main)), main_key)
            self.assertEqual(canonical_verify_repo_key(str(audit_from_wt)), main_key)
            self.assertEqual(_verify_cache_cwd_key(str(worktree)), _verify_cache_cwd_key(str(main_repo)))
            self.assertEqual(_verify_cache_cwd_key(str(audit_from_main)), _verify_cache_cwd_key(str(main_repo)))
            self.assertEqual(_verify_cache_cwd_key(str(audit_from_wt)), _verify_cache_cwd_key(str(main_repo)))

            # Subdirectories match across worktree & clones but never collide with repo root.
            pkg_key = canonical_verify_repo_key(str(main_repo / "pkg"))
            self.assertNotEqual(pkg_key, main_key)
            self.assertEqual(canonical_verify_repo_key(str(worktree / "pkg")), pkg_key)
            self.assertEqual(canonical_verify_repo_key(str(audit_from_main / "pkg")), pkg_key)
            self.assertEqual(canonical_verify_repo_key(str(audit_from_wt / "pkg")), pkg_key)
            self.assertNotEqual(
                _verify_cache_cwd_key(str(main_repo / "pkg")),
                _verify_cache_cwd_key(str(main_repo)),
            )

            # Distinct repo with identical file tree gets a distinct key.
            self.assertNotEqual(
                _verify_cache_cwd_key(str(other_repo)),
                _verify_cache_cwd_key(str(main_repo)),
            )

            # Non-git directory falls back cleanly to resolved path.
            self.assertEqual(canonical_verify_repo_key(str(non_git)), str(non_git.resolve()))

            # 2) With credentialed remote.origin.url, credentials are stripped and SCP/HTTPS unify.
            cred_url = "https://" + "alice:" + "tok12345" + "@example.test/Acme/App.git"
            scp_url = "git@" + "example.test:Acme/App.git"
            self._git(main_repo, "remote", "add", "origin", cred_url)
            remote_main_key = canonical_verify_repo_key(str(main_repo))
            self.assertNotIn("tok12345", remote_main_key)
            self.assertNotIn("alice:", remote_main_key)
            self.assertEqual(canonical_verify_repo_key(str(worktree)), remote_main_key)
            self.assertEqual(canonical_verify_repo_key(str(audit_from_main)), remote_main_key)
            self.assertEqual(canonical_verify_repo_key(str(audit_from_wt)), remote_main_key)

            ssh_clone = root / "ssh-clone"
            subprocess.run(["git", "clone", "-q", str(main_repo), str(ssh_clone)], check=True)
            self._git(ssh_clone, "remote", "set-url", "origin", scp_url)
            self.assertEqual(canonical_verify_repo_key(str(ssh_clone)), remote_main_key)

            # 3) End-to-end verify_cache hit from worktree -> audit clone, and miss on subdir / other repo.
            ledger = Ledger(root / "ledger.db")
            resources = ResourceManager(ledger)
            shell_calls: list[str] = []
            original_run = subprocess.run

            def fake_run(argv, *args, **kwargs):
                if argv and argv[0] == "git":
                    return original_run(argv, *args, **kwargs)
                shell_calls.append(kwargs.get("cwd", ""))
                return subprocess.CompletedProcess(argv, 0, b"ok\n")

            with patch("hflow.resources.subprocess.run", side_effect=fake_run):
                first = resources.run_verification("pytest -q", str(worktree), subject_sha=sha)
                second = resources.run_verification("pytest -q", str(audit_from_wt), subject_sha=sha)
                third = resources.run_verification("pytest -q", str(audit_from_main / "pkg"), subject_sha=sha)
                fourth = resources.run_verification("pytest -q", str(worktree / "pkg"), subject_sha=sha)
                fifth = resources.run_verification("pytest -q", str(other_repo), subject_sha=sha)

            self.assertTrue(first.passed and not first.cached)
            self.assertTrue(second.passed and second.cached)
            self.assertTrue(third.passed and not third.cached)
            self.assertTrue(fourth.passed and fourth.cached)
            self.assertTrue(fifth.passed and not fifth.cached)
            self.assertEqual(len(shell_calls), 3)

            # 4) file:// origin, relative local origin from subdir, bare .git origin, and local cycle A <-> B.
            bare_repo = root / "mirror.git"
            subprocess.run(["git", "clone", "--bare", "-q", str(main_repo), str(bare_repo)], check=True)
            file_clone = root / "file-clone"
            subprocess.run(["git", "clone", "-q", f"file://{main_repo}", str(file_clone)], check=True)
            rel_clone = root / "rel-clone"
            subprocess.run(["git", "clone", "-q", str(main_repo), str(rel_clone)], check=True)
            self._git(rel_clone, "remote", "set-url", "origin", "../main-repo")
            bare_clone = root / "bare-clone"
            subprocess.run(["git", "clone", "-q", str(bare_repo), str(bare_clone)], check=True)
            self.assertEqual(canonical_verify_repo_key(str(file_clone)), remote_main_key)
            main_repo_id, main_prefix = json.loads(remote_main_key)
            self.assertEqual(main_prefix, "")
            self.assertEqual(
                json.loads(canonical_verify_repo_key(str(rel_clone / "pkg"))),
                [main_repo_id, "pkg"],
            )
            self.assertEqual(canonical_verify_repo_key(str(bare_clone)), remote_main_key)

            # Distinct subdirectories differing only by leading space must never collide.
            leading_dir = main_repo / " leading"
            plain_dir = main_repo / "leading"
            leading_dir.mkdir(exist_ok=True)
            plain_dir.mkdir(exist_ok=True)
            self.assertNotEqual(
                canonical_verify_repo_key(str(leading_dir)),
                canonical_verify_repo_key(str(plain_dir)),
            )

            # Initializing a nested Git repository inside a previously cached subdir must invalidate cache.
            nested_sub = main_repo / "nested-child"
            nested_sub.mkdir(exist_ok=True)
            before_nested = canonical_verify_repo_key(str(nested_sub))
            self.assertEqual(json.loads(before_nested), [main_repo_id, "nested-child"])
            self._init_repo(nested_sub)
            after_nested = canonical_verify_repo_key(str(nested_sub))
            self.assertNotEqual(after_nested, before_nested)
            self.assertEqual(json.loads(after_nested)[1], "")

            # Local origin cycle A <-> B without upstream remote still canonicalizes identically.
            cyc_a = root / "cyc-a"
            cyc_b = root / "cyc-b"
            self._init_repo(cyc_a)
            self._init_repo(cyc_b)
            self._git(cyc_a, "remote", "add", "origin", str(cyc_b))
            self._git(cyc_b, "remote", "add", "origin", str(cyc_a))
            self.assertEqual(canonical_verify_repo_key(str(cyc_a)), canonical_verify_repo_key(str(cyc_b)))

            # GIT_DIR in environment must not hijack unrelated non-git or target repos.
            with patch.dict(os.environ, {"GIT_DIR": str(main_repo / ".git")}):
                self.assertEqual(canonical_verify_repo_key(str(non_git)), str(non_git.resolve()))
                self.assertNotEqual(canonical_verify_repo_key(str(other_repo)), remote_main_key)


class CliProbeDedupAndCacheTests(ResourceTestCase):
    def test_five_cursor_slots_deduplicate_help_and_list_models_concurrent_and_disk_cache(self):
        import threading
        import time as pytime
        from hflow import model_stack

        fake_bin = Path(os.environ["HFLOW_HOME"]) / "bin" / "cursor-agent"
        fake_bin.parent.mkdir(parents=True, exist_ok=True)
        fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_bin.chmod(0o755)

        slots = ("cursor-high", "cursor-mid", "cursor-sonnet", "cursor-low", "cursor-glm")
        models = sorted({v1_driver.resolve_cursor_model(slot, unified=False) for slot in slots})
        help_payload = b"--print --trust --approve-mcps --mode --force --sandbox --model\n"
        models_payload = (
            "Available models:\n" + "\n".join(f"  - {m}" for m in models) + "\n"
        ).encode("utf-8")

        calls_lock = threading.Lock()
        calls: list[tuple[str, ...]] = []

        def fake_run(argv, *args, **kwargs):
            # Small sleep exercises single-flight waiting across concurrent healthy_runners threads.
            pytime.sleep(0.02)
            with calls_lock:
                calls.append(tuple(argv))
            if "--help" in argv:
                return subprocess.CompletedProcess(argv, 0, help_payload, b"")
            if "--list-models" in argv:
                return subprocess.CompletedProcess(argv, 0, models_payload, b"")
            return subprocess.CompletedProcess(argv, 1, b"", b"unexpected")

        with patch("hflow.resources.shutil.which", return_value=str(fake_bin)), \
                patch("hflow.resources.subprocess.run", side_effect=fake_run):
            healthy = self.resources.healthy_runners(list(slots))
            self.assertEqual(len(healthy), 5)
            help_calls = [c for c in calls if c[-1] == "--help"]
            list_calls = [c for c in calls if c[-1] == "--list-models"]
            self.assertEqual(len(help_calls), 1)
            self.assertEqual(len(list_calls), 1)

            cache_file = model_stack.cli_probe_cache_path()
            self.assertTrue(cache_file.is_file())

            # Simulate cold process: clear in-memory cache and use a fresh ResourceManager + Ledger.
            model_stack.clear_cli_probe_cache(memory_only=True)
            fresh_rm = ResourceManager(FakeLedger())
            healthy_cold = fresh_rm.healthy_runners(list(slots))
            self.assertEqual(len(healthy_cold), 5)
            self.assertEqual(len(calls), 2, "Disk TTL cache should avoid re-spawning subprocesses")

            # Binary mtime change invalidates both memory and disk caches.
            st = fake_bin.stat()
            os.utime(fake_bin, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
            fresh_rm2 = ResourceManager(FakeLedger())
            healthy_updated = fresh_rm2.healthy_runners(list(slots))
            self.assertEqual(len(healthy_updated), 5)
            self.assertEqual(len(calls), 4)

            # force=True bypasses cache and re-probes immediately.
            forced = fresh_rm2.probe_runner_health("cursor-mid", force=True)
            self.assertTrue(forced.is_usable())
            self.assertEqual(len(calls), 6)

    def test_cross_module_probe_cache_shared_across_symlinked_hflow_home(self):
        from hflow import model_stack

        real_home = Path(os.environ["HFLOW_HOME"]) / "real-home"
        real_home.mkdir(parents=True, exist_ok=True)
        link_home = Path(os.environ["HFLOW_HOME"]) / "link-home"
        link_home.symlink_to(real_home)

        fake_bin = real_home / "bin" / "cursor-agent"
        fake_bin.parent.mkdir(parents=True, exist_ok=True)
        fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_bin.chmod(0o755)

        model_id = v1_driver.resolve_cursor_model("cursor-mid", unified=False)
        help_text = "--print --trust --approve-mcps --mode --force --sandbox --model\n"
        models_text = f"Available models:\n  - {model_id} (default)\n"
        calls: list[tuple[str, ...]] = []

        def fake_run(argv, *args, **kwargs):
            calls.append(tuple(argv))
            if "--version" in argv:
                return subprocess.CompletedProcess(argv, 0, "cursor-agent 1.0.0\n", "")
            if "--help" in argv:
                return subprocess.CompletedProcess(argv, 0, help_text, "")
            if "--list-models" in argv:
                return subprocess.CompletedProcess(argv, 0, models_text, "")
            return subprocess.CompletedProcess(argv, 1, "", "unexpected")

        probe_env = {
            "HOME": str(real_home),
            "HFLOW_HOME": str(link_home),
            "XDG_CONFIG_HOME": "",
        }
        with patch.dict(os.environ, probe_env), \
                patch("hflow.model_stack.subprocess.run", side_effect=fake_run), \
                patch("hflow.resources.shutil.which", return_value=str(fake_bin)), \
                patch("hflow.resources.subprocess.run", side_effect=fake_run):
            entry = model_stack.discover_cli(
                "cursor-agent",
                which=lambda _: str(fake_bin),
                env=dict(os.environ),
            )
            self.assertTrue(entry.ok)
            self.assertEqual(len(calls), 3)

            rm = ResourceManager(
                FakeLedger(),
                model_stack_instance=model_stack.ModelStack(
                    env={**os.environ, "HOME": str(real_home), "HFLOW_HOME": str(real_home)},
                    auto_refresh_stale=False,
                ),
            )
            health = rm.probe_runner_health("cursor-mid")
            self.assertTrue(health.is_usable(), health.reason)
            # Reused both --help and --list-models from discover_cli via canonicalized cache path.
            self.assertEqual(len(calls), 3)

            # Different account HOME isolates --list-models cache entries (prevents cross-account pollution).
            alt_home = real_home / "alt-account"
            alt_home.mkdir(exist_ok=True)
            entry_alt = model_stack.discover_cli(
                "cursor-agent",
                which=lambda _: str(fake_bin),
                env={**os.environ, "HOME": str(alt_home), "HFLOW_HOME": str(link_home)},
            )
            self.assertTrue(entry_alt.ok)
            # --help and --version stay cached (pure binary probes), only --list-models re-runs for alt HOME.
            self.assertEqual(len(calls), 4)


class QuotaFalsePositiveAndCooldownTests(ResourceTestCase):
    def test_quota_detection_skips_handoff_prompts_blockquotes_and_quoted_literals(self):
        from hflow.contracts import DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS
        from hflow.resources import detect_quota_exhausted, is_quota_exhausted

        false_positives = [
            "[Failover Handoff #1] Previous runner `cursor-high` stopped due to quota exhaustion (usage balance exhausted). Continue.",
            "❯ [Failover Handoff #1] Previous runner `cursor-high` stopped due to quota exhaustion (usage balance exhausted).",
            "[Failover Handoff #2] Previous runner `cursor-high` stopped due to quota\nexhaustion (You've reached your monthly usage limit). You are taking over.",
            "[Quota Failover Handoff] Previous runner 'cursor-mid' exhausted quota: credit balance is too low.\nContinue the same task in the existing worktree.",
            "# Briefing: w1-resources-probes-cache (shard · decompose)\n- **run_id**: `run-1`\n## 目标说明\n1. 彻底杜绝把含 usage balance exhausted 的提示词误判为真实 CLI 额度耗尽\n   * 也要忽略 credit balance is too low 样例\n## 背景与问题\n这里记录了 quota_exhausted 背景",
            "Task: harden quota detector against usage balance exhausted false positives",
            "> Error: credit balance is too low",
            "  > > usage balance exhausted",
            '任务正文含 "usage balance exhausted" 字样不应触发熔断',
            "提示词包含 'credit balance is too low' 字符串字面量",
            "The CLI printed 'You've hit your usage limit' in the doc example",
            "说明文档包含 `usage balance exhausted` 与 `insufficient_quota`",
            "中文引号「usage balance exhausted」和“额度已用完”",
            'assert detect_quota_exhausted("usage balance exhausted") is None',
            'expect(result.error).not.toMatch("credit balance is too low")',
            'pattern = r"usage balance exhausted"',
            'quota_regex = re.compile("insufficient_quota")',
        ]
        for sample in false_positives:
            with self.subTest(false_positive=sample):
                self.assertIsNone(detect_quota_exhausted(sample))
                self.assertFalse(is_quota_exhausted(sample))

        real_errors = [
            "Error: usage balance exhausted",
            "APIError: credit balance is too low",
            'Error: 400 {"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low"}}',
            "anthropic.BadRequestError: Error code: 400 - {'type': 'error', 'error': {'message': 'Your credit balance is too low'}}",
            'Error: rpc error: code = ResourceExhausted desc = "You have exhausted your capacity on this model."',
            "Error: Unusual usage pattern detected — quota exhausted",
            "You've hit your usage limit. We're sorry.",
            "# Briefing: test\n## 目标\n- 忽略 usage balance exhausted 提示词\n\nError: usage balance exhausted",
            "# Briefing: test\n## 目标\n```text\nusage balance exhausted\n```\nYou've hit your usage limit.",
            "# Briefing: test\n## 目标\n- bullet\n\n  You've hit your usage limit.",
            "[Failover Handoff #1] Previous runner `cursor-high` stopped due to quota exhaustion (usage balance exhausted). Continue.\nYou've hit your usage limit.",
            "[Failover Handoff #1] Previous runner `cursor-high` stopped due to quota exhaustion (usage balance exhausted).\nAPIError: credit balance is too low",
        ]
        for sample in real_errors:
            with self.subTest(real_error=sample):
                self.assertIsNotNone(detect_quota_exhausted(sample))
                self.assertTrue(is_quota_exhausted(sample))

        # record_runtime_failure ignores false-positive handoff echo as quota_exhausted,
        # while persisting real quota_exhausted with DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS (1800s).
        with patch("hflow.resources.time.time", return_value=50_000):
            echo_health = self.resources.record_runtime_failure(
                "cursor-mid",
                "[Failover Handoff #1] Previous runner `cursor-high` stopped due to quota exhaustion (usage balance exhausted).",
            )
            self.assertNotEqual(echo_health.failure_domain, "quota_exhausted")

            real_health = self.resources.record_runtime_failure(
                "cursor-high",
                "Error: usage balance exhausted",
            )
            self.assertEqual(real_health.failure_domain, "quota_exhausted")
            self.assertEqual(real_health.status, "blocked")
            self.assertEqual(real_health.retry_after, 50_000 + DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS)

    def test_cross_run_quota_bucket_cooldown_blocks_sibling_slots_but_isolates_model_capacity(self):
        from hflow.contracts import DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS
        from hflow.ledger import Ledger

        db_path = Path(os.environ["HFLOW_HOME"]) / "ledger.db"
        ledger1 = Ledger(db_path)
        rm1 = ResourceManager(ledger1)

        with patch("hflow.resources.time.time", return_value=10_000) as now:
            # cursor-sonnet was previously probed healthy in run 1.
            ledger1.upsert_runner_health(RunnerHealth("cursor-sonnet", status="healthy", checked_at=10_000))

            # At t=10_020, cursor-high hits account-wide quota exhaustion in the shared 'cursor' bucket.
            now.return_value = 10_020
            exhausted = rm1.record_runtime_failure("cursor-high", "Error: usage balance exhausted")
            self.assertEqual(exhausted.failure_domain, "quota_exhausted")
            self.assertEqual(exhausted.retry_after, 10_020 + DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS)

            # Run 2 opens a fresh Ledger + ResourceManager at t=10_050.
            now.return_value = 10_050
            rm2 = ResourceManager(Ledger(db_path))
            with patch("hflow.resources.shutil.which", return_value="/bin/cursor-agent") as which, \
                    patch("hflow.resources.subprocess.run") as run:
                sibling = rm2.probe_runner_health("cursor-sonnet")
                self.assertEqual(sibling.status, "blocked")
                self.assertEqual(sibling.failure_domain, "quota_exhausted")
                self.assertEqual(sibling.retry_after, exhausted.retry_after)
                self.assertFalse(sibling.is_usable(now=10_050))
                which.assert_not_called()
                run.assert_not_called()

            # Unrelated bucket ('openai' for codex) is NOT blocked by 'cursor' bucket cooldown.
            with patch("hflow.resources.shutil.which", return_value="/bin/codex"), \
                    patch(
                        "hflow.resources.subprocess.run",
                        return_value=subprocess.CompletedProcess([], 0, b"--sandbox --json --model"),
                    ):
                codex = rm2.probe_runner_health("codex")
                self.assertTrue(codex.is_usable(now=10_050))

            # Once the 1800s TTL expires, cursor-sonnet probes normally again.
            now.return_value = 10_020 + DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS + 1
            sonnet_model = v1_driver.resolve_cursor_model("cursor-sonnet", unified=False)
            with patch("hflow.resources.shutil.which", return_value="/bin/cursor-agent"), \
                    patch(
                        "hflow.resources.subprocess.run",
                        side_effect=[
                            subprocess.CompletedProcess(
                                [], 0, b"--print --trust --approve-mcps --mode --force --sandbox --model",
                            ),
                            subprocess.CompletedProcess([], 0, f"- {sonnet_model}\n".encode("utf-8")),
                        ],
                    ):
                recovered = rm2.probe_runner_health("cursor-sonnet")
                self.assertTrue(recovered.is_usable(now=now.return_value))

        # Model-scoped capacity error must NOT block sibling slots in the same quota bucket.
        db_path_model = Path(os.environ["HFLOW_HOME"]) / "ledger-model-cap.db"
        ledger_m = Ledger(db_path_model)
        rm_m1 = ResourceManager(ledger_m)
        with patch("hflow.resources.time.time", return_value=20_000) as now:
            cap_health = rm_m1.record_runtime_failure(
                "cursor-high", "You have exhausted your capacity on this model.",
            )
            self.assertEqual(cap_health.failure_domain, "quota_exhausted")
            self.assertEqual(cap_health.status, "blocked")

            now.return_value = 20_030
            rm_m2 = ResourceManager(Ledger(db_path_model))
            self.assertFalse(rm_m2.probe_runner_health("cursor-high").is_usable(now=20_030))
            sonnet_model = v1_driver.resolve_cursor_model("cursor-sonnet", unified=False)
            with patch("hflow.resources.shutil.which", return_value="/bin/cursor-agent"), \
                    patch(
                        "hflow.resources.subprocess.run",
                        side_effect=[
                            subprocess.CompletedProcess(
                                [], 0, b"--print --trust --approve-mcps --mode --force --sandbox --model",
                            ),
                            subprocess.CompletedProcess([], 0, f"- {sonnet_model}\n".encode("utf-8")),
                        ],
                    ):
                sibling_ok = rm_m2.probe_runner_health("cursor-sonnet")
                self.assertTrue(sibling_ok.is_usable(now=20_030))


class LatencyComplexityRankingTests(ResourceTestCase):
    def test_rank_runners_by_latency_and_complexity_modes_and_health_ordering(self):
        from hflow.resources import rank_runners_by_latency_and_complexity

        telemetry = {
            "agy": {"total": 12, "reliability": 0.92, "p50_duration_ms": 1_086_000, "degraded": False},
            "codex": {"total": 15, "reliability": 0.90, "p50_duration_ms": 120_000, "degraded": False},
            "cursor-mid": {"total": 20, "reliability": 0.88, "avg_duration_ms": 60_000, "degraded": False},
            "grok": {"total": 8, "reliability": 0.55, "p50_duration_ms": 15_000, "degraded": False},
            "omp": {"total": 10, "reliability": 0.35, "duration_ms": 8_000, "degraded": True},
        }
        candidates = ["agy", "omp", "grok", "codex", "cursor-mid", "agy"]

        # simple / medium: fast & steady healthy candidates lead; slow P50 18.1m agy trails healthy slots;
        # low-reliability (grok) and degraded (omp) always trail all healthy runners.
        for mode in ("simple", "medium"):
            with self.subTest(complexity=mode):
                ranked = rank_runners_by_latency_and_complexity(candidates, telemetry, complexity=mode)
                self.assertEqual(ranked, ["cursor-mid", "codex", "agy", "grok", "omp"])

        # complex: high-tier + high-reliability lead (agy > codex > cursor-mid), unhealthy still last.
        ranked_complex = rank_runners_by_latency_and_complexity(candidates, telemetry, complexity="complex")
        self.assertEqual(ranked_complex, ["agy", "codex", "cursor-mid", "grok", "omp"])

        # Quality-first guard on medium: healthy low-tier slot (omp) must never jump ahead of
        # healthy high/mid slots even if omp reports faster latency.
        low_fast = {
            "omp": {"total": 10, "reliability": 0.95, "p50_duration_ms": 5_000, "degraded": False},
            "cursor-mid": {"total": 10, "reliability": 0.90, "p50_duration_ms": 60_000, "degraded": False},
            "codex": {"total": 10, "reliability": 0.90, "p50_duration_ms": 90_000, "degraded": False},
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["omp", "codex", "cursor-mid"], low_fast, complexity="medium"),
            ["cursor-mid", "codex", "omp"],
        )

        # complex tie-break: same tier and same reliability -> faster latency wins (codex over agy).
        tied = {
            "agy": RunnerTelemetryStats(key="agy", total=10, reliability=0.92, avg_duration_secs=1086.0),
            "codex": RunnerTelemetryStats(key="codex", total=10, reliability=0.92, avg_duration_secs=120.0),
            "cursor-mid": RunnerTelemetryStats(key="cursor-mid", total=10, reliability=0.95, avg_duration_secs=45.0),
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["agy", "cursor-mid", "codex"], tied, complexity="complex"),
            ["codex", "agy", "cursor-mid"],
        )

        # Insufficient samples (< 3) stay in healthy band, while latency_weight=False ignores latency.
        sparse = {
            "agy": {"total": 10, "reliability": 0.90, "p50_duration_ms": 1_000_000},
            "cursor-mid": {"total": 1, "reliability": 0.60, "p50_duration_ms": 40_000},
            "grok": {"total": 6, "reliability": 0.60, "p50_duration_ms": 10_000},
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["agy", "grok", "cursor-mid"], sparse, complexity="medium"),
            ["cursor-mid", "agy", "grok"],
        )
        self.assertEqual(
            rank_runners_by_latency_and_complexity(
                ["cursor-mid", "agy", "grok"], sparse, complexity="medium", latency_weight=False,
            ),
            ["agy", "cursor-mid", "grok"],
        )

        # Edge cases: empty candidates, None telemetry, ok_count fallback, bool guard, profiles override.
        self.assertEqual(rank_runners_by_latency_and_complexity([], telemetry), [])
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["cursor-mid", "agy"], None, complexity="complex"),
            ["agy", "cursor-mid"],
        )
        ok_only = {
            "codex": {"total": 10, "ok_count": 9, "duration_ms": 50_000},
            "agy": {"total": True, "reliability": False, "p50_duration_ms": 1_000_000},
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["agy", "codex"], ok_only, complexity="unknown-mode"),
            ["codex", "agy"],
        )
        custom_profiles = {
            "cursor-mid": RunnerProfile(
                id="cursor-mid", adapter="headless", binary="cursor-agent",
                model_id="grok-4.7", model_family="grok", tier="high", quota_bucket="cursor",
            ),
            "agy": RunnerProfile(
                id="agy", adapter="headless", binary="agy",
                model_id="", model_family="gemini", tier="low", quota_bucket="google-agy",
            ),
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(
                ["agy", "cursor-mid"], None, complexity="complex", profiles=custom_profiles,
            ),
            ["cursor-mid", "agy"],
        )

        # Sparse (< 3 samples) and sub-second mock durations (< 1000ms) fall back to prior latency.
        sparse_vs_measured = {
            "codex": {"total": 10, "reliability": 0.90, "p50_duration_ms": 60_000, "degraded": False},
            "grok": {"total": 2, "reliability": 0.90, "p50_duration_ms": 5_000, "degraded": False},
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["grok", "codex"], sparse_vs_measured, complexity="medium"),
            ["codex", "grok"],
        )
        subsecond_noise = {
            "cursor-mid": {"total": 8, "reliability": 0.95, "avg_duration_ms": 120.0, "degraded": False},
            "grok": {"total": 4, "reliability": 0.90, "avg_duration_ms": 380.0, "degraded": False},
        }
        self.assertEqual(
            rank_runners_by_latency_and_complexity(["cursor-mid", "grok"], subsecond_noise, complexity="medium"),
            ["cursor-mid", "grok"],
        )

        # Unmeasured 0.0s telemetry rows do not dilute measured avg_duration_secs in Ledger summaries.
        from hflow.ledger import Ledger
        ledger = Ledger(Path(os.environ["HFLOW_HOME"]) / "dur-summary.db")
        for _ in range(6):
            ledger.record_runner_telemetry(runner_id="cursor-mid", ok=True, duration_secs=0.0)
        for _ in range(2):
            ledger.record_runner_telemetry(runner_id="cursor-mid", ok=True, duration_secs=12.0)
        self.assertEqual(ledger.summarize_runner_telemetry()["cursor-mid"].avg_duration_secs, 12.0)



