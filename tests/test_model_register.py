"""Offline contracts for model discovery, slot registration and subsequent resolution."""

from __future__ import annotations

from copy import deepcopy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from hflow import model_stack as ms


HELIUM = "gemini-helium-xhigh"
RESERVED = ("mid", "mock", "high", "low", "audit", "all", "auto")


def _catalog(*groups: tuple[str, ...]) -> ms.CatalogSnapshot:
    return ms.CatalogSnapshot(clis={
        cli: ms.CliCatalogEntry(
            binary=cli, ok=True, models=[ms.parse_model_attributes(cli, mid) for mid in ids],
        )
        for cli, *ids in groups
    })


class ModelIdentityTests(unittest.TestCase):
    def test_helium_and_tier_precedence(self) -> None:
        model = ms.parse_model_attributes("agy", HELIUM)
        self.assertEqual((model.family, model.subfamily, model.effort), ("gemini", "helium", "xhigh"))
        for mid, expected in (
            (HELIUM, "mid"), ("gemini-hydrogen-xhigh", "mid"),
            ("gemini-neon", "high"), ("claude-opus-5", "high"), ("gpt-6.3-astra", "high"),
            ("gpt-6-mini-xhigh", "low"), ("gemini-flash-xhigh", "low"), ("gemini-neon-fast", "low"),
        ):
            with self.subTest(model=mid):
                self.assertEqual(ms.infer_slot_tier(ms.parse_model_attributes("omp", mid)), expected)

    def test_suggestion_normalizes_cli_provider_modifiers_and_punctuation(self) -> None:
        mid = "gateway/google/Gemini_3.2++Helium-thinking-xhigh@500k[fast=true]"
        self.assertEqual(ms.suggest_slot_id("cursor-agent", mid), "cursor-gemini-3-2-helium")
        self.assertEqual(ms.suggest_slot_id("cursor-agent", mid, subfamily="helium"), "cursor-helium")
        for name in RESERVED:
            with self.subTest(name=name):
                self.assertNotIn(ms.suggest_slot_id("omp", name), RESERVED)

    def test_suggestion_avoids_collisions_even_after_truncation(self) -> None:
        used = [" CURSOR-GEMINI-HELIUM "]
        for suffix in ("-2", "-3"):
            slot = ms.suggest_slot_id("cursor-agent", HELIUM, existing_slots=used)
            self.assertEqual(slot, "cursor-gemini-helium" + suffix)
            used.append(slot)
        mid = "vendor/" + "x" * 80
        first = ms.suggest_slot_id("omp", mid)
        second = ms.suggest_slot_id("omp", mid, existing_slots=[first])
        for slot in (first, second):
            self.assertRegex(slot, r"^omp-x+(-2)?$")
            self.assertLessEqual(len(slot), 48)
        self.assertTrue(second.endswith("-2"))
        self.assertNotEqual(first, second)


class IsolatedModelTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        env = patch.dict(os.environ, {
            "HOME": str(self.home), "HFLOW_HOME": str(self.home), "HFLOW_WORKER": "1",
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)


class ModelDiscoveryTests(IsolatedModelTests):
    def setUp(self) -> None:
        super().setUp()
        # Only the rules under test should consume catalog candidates.
        self.config = {"model_stack": {"disabled_slots": list(ms.DEFAULT_SLOT_RULES)}}

    def test_old_catalog_recovers_missing_helium_subfamily(self) -> None:
        catalog = _catalog(("agy", HELIUM))
        catalog.clis["agy"].models[0].subfamily = ""
        ms.save_catalog(catalog)
        stack = ms.ModelStack(config=self.config)
        row, = ms.discover_unregistered_models(stack)
        self.assertEqual(row["subfamily"], "helium")
        self.assertEqual(row["suggested_slot"], "agy-helium")
        self.assertEqual(row["suggested_tier"], "mid")
        self.assertEqual(row["suggested_include_patterns"], ["*helium*"])
        result = ms.register_model_slot_into_config(self.config, "agy", HELIUM)
        self.assertEqual(result["slot"], row["suggested_slot"])
        self.assertEqual(self.config["model_stack"]["slots"]["agy-helium"]["subfamilies"], ["helium"])

    def test_active_override_and_shadowed_pin_cover_effort_variants_only_on_their_cli(self) -> None:
        active, pinned = "gemini-4-neon-high", "gemini-4-carbon-low"
        ids = (active, "gemini-4-neon-xhigh", pinned, "gemini-4-carbon-high", "gemini-5-neon-high")
        catalog = _catalog(("agy", *ids), ("omp", *ids))
        self.config["model_stack"]["disabled_slots"].remove("agy")
        self.config["model_stack"]["pins"] = {"agy": pinned}
        with patch.dict(os.environ, HFLOW_AGY_MODEL=active):
            stack = ms.ModelStack(catalog=catalog, config=self.config)
            self.assertEqual(stack.resolve_slot("agy").effective_model, active)
            rows = ms.discover_unregistered_models(stack)
        self.assertCountEqual([(r["cli"], r["model_id"]) for r in rows], [
            ("agy", "gemini-5-neon-high"), ("omp", "gemini-4-neon-xhigh"),
            ("omp", "gemini-4-carbon-high"), ("omp", "gemini-5-neon-high"),
        ])

    def test_family_coverage_requires_matching_cli_family_and_subfamily(self) -> None:
        active = "gpt-5-pro-high"
        catalog = _catalog(("codex", active, "gpt-5-pro-xhigh", "gpt-6-pro", "gpt-6-astra", "gemini-6-pro"),
                           ("omp", "gpt-6-pro"))
        catalog.clis["codex"].default_model = active
        self.config["model_stack"]["disabled_slots"].remove("codex")
        stack = ms.ModelStack(config=self.config, catalog=catalog)
        rows = ms.discover_unregistered_models(stack)
        self.assertEqual({(r["cli"], r["model_id"]): r["already_covered_family"] for r in rows}, {
            ("codex", "gpt-6-pro"): True,
            ("codex", "gpt-6-astra"): False,
            ("codex", "gemini-6-pro"): False,
            ("omp", "gpt-6-pro"): False,
        })

    def test_best_effort_per_provider_and_base_is_independent_of_input_order(self) -> None:
        ids = ("a/gpt-6-astra-medium", "a/gpt-6-astra-xhigh", "a/gpt-6-astra-high",
               "b/gpt-6-astra-low", "b/gpt-6-astra-high", "b/gpt-6-astra-medium")
        for order in (ids, ids[::-1]):
            with self.subTest(order=order):
                stack = ms.ModelStack(config=self.config, catalog=_catalog(("omp", *order)))
                rows = ms.discover_unregistered_models(stack)
                self.assertCountEqual([(r["model_id"], r["effort"]) for r in rows], [
                    ("a/gpt-6-astra-xhigh", "xhigh"), ("b/gpt-6-astra-high", "high"),
                ])
                self.assertCountEqual([r["suggested_slot"] for r in rows], ["omp-astra", "omp-astra-2"])

    def test_provider_qualified_active_model_does_not_hide_other_providers_same_slug(self) -> None:
        active, sibling, other = "a/gpt-6-astra-high", "a/gpt-6-astra-xhigh", "b/gpt-6-astra-high"
        catalog = _catalog(("omp", active, sibling, other))
        self.config["model_stack"]["disabled_slots"].remove("omp")
        self.config["model_stack"]["pins"] = {"omp": active}
        stack = ms.ModelStack(config=self.config, catalog=catalog)
        self.assertEqual(stack.resolve_slot("omp").effective_model, active)
        rows = ms.discover_unregistered_models(stack)
        model_ids = [r["model_id"] for r in rows]
        self.assertIn(other, model_ids)
        self.assertNotIn(active, model_ids)
        self.assertNotIn(sibling, model_ids)

    def test_filters_are_independent_and_never_include_policy_bans(self) -> None:
        fast, disabled = "gpt-6-astra-fast", "gemini-neon-high"
        catalog = _catalog(("cursor-agent", HELIUM, fast, disabled, "auto", "composer-2"),
                           ("grok", "grok-4.7@256k", "grok-4.8@500k"))
        self.config["executors"] = {"cursor-agent": {"disabled_models": [disabled]}}
        stack = ms.ModelStack(config=self.config, catalog=catalog)
        for options, expected in (
            ({}, [HELIUM, "grok-4.8@500k"]),
            ({"cli": "cursor", "include_fast": True}, [HELIUM, fast]),
            ({"cli": "cursor-agent", "include_disabled": True}, [HELIUM, disabled]),
            ({"include_fast": True, "include_disabled": True}, [HELIUM, fast, disabled, "grok-4.8@500k"]),
        ):
            with self.subTest(options=options):
                rows = ms.discover_unregistered_models(stack, **options)
                self.assertCountEqual([r["model_id"] for r in rows], expected)
                by_id = {r["model_id"]: r for r in rows}
                if disabled in by_id:
                    self.assertTrue(by_id[disabled]["disabled"])
                    self.assertTrue(by_id[disabled]["requires_force"])
                    self.assertTrue(by_id[disabled]["disabled_reason"])
                if HELIUM in by_id:
                    self.assertFalse(by_id[HELIUM]["disabled"])
                    self.assertFalse(by_id[HELIUM]["requires_force"])
                    self.assertEqual(by_id[HELIUM]["disabled_reason"], "")


class ModelRegistrationTests(IsolatedModelTests):
    def test_pin_then_overwrite_with_tracking_allows_a_newer_sibling(self) -> None:
        old, newer = "gemini-4-helium-high", "gemini-5-helium-high"
        catalog = _catalog(("agy", old, newer, "gemini-6-neon-xhigh"))
        cfg = {"model_stack": {"pins": {"codex": "gpt-6"}, "tiers": {"mid": ["agy"]}}}
        result = ms.register_model_slot_into_config(cfg, "agy", old, catalog=catalog)
        self.assertEqual(result["slot"], "agy-helium")
        self.assertEqual(result["tier"], "mid")
        self.assertEqual(result["policy"], "pin")
        self.assertEqual(result["resolved"]["effective_model"], old)
        self.assertTrue(result["resolved"]["pinned"])
        section = cfg["model_stack"]
        self.assertEqual(section["pins"]["agy-helium"], old)
        self.assertEqual(section["tiers"]["mid"], ["agy", "agy-helium"])
        before = deepcopy(cfg)
        with self.assertRaisesRegex(ValueError, "already exists"):
            ms.register_model_slot_into_config(cfg, "agy", newer, slot="agy-helium", catalog=catalog)
        self.assertEqual(cfg, before)

        result = ms.register_model_slot_into_config(
            cfg, "agy", old, slot="agy-helium", catalog=catalog, policy="track_family", overwrite=True,
        )
        section = cfg["model_stack"]
        rule = section["slots"]["agy-helium"]
        self.assertEqual(rule["policy"], "track_family")
        self.assertEqual(rule["include_patterns"], ["*helium*"])
        self.assertEqual(section["pins"], {"codex": "gpt-6"})
        self.assertEqual(section["tiers"]["mid"], ["agy", "agy-helium"])
        self.assertFalse(result["resolved"]["pinned"])
        self.assertEqual(result["resolved"]["effective_model"], newer)

    def test_tier_position_extras_and_opt_out(self) -> None:
        catalog = _catalog(("agy", HELIUM))
        for position, add, mid, audit in (
            ("append", True, ["agy", "trial"], ["codex", "trial"]),
            ("prepend", True, ["trial", "agy"], ["trial", "codex"]),
            ("append", False, ["agy"], ["codex"]),
        ):
            with self.subTest(position=position, add=add):
                cfg = {"model_stack": {"tiers": {"mid": ["agy"], "audit": ["codex"]}}}
                result = ms.register_model_slot_into_config(
                    cfg, "agy", HELIUM, catalog=catalog, slot="trial", add_to_tier=add,
                    tier_position=position, extra_tiers=("audit", "mid", "audit"),
                )
                self.assertEqual(cfg["model_stack"]["tiers"], {"mid": mid, "audit": audit})
                self.assertEqual(result["tiers_updated"], ["mid", "audit"] if add else [])
                self.assertEqual(cfg["model_stack"]["pins"]["trial"], HELIUM)

    def test_custom_models_register_when_cached_catalog_lacks_them(self) -> None:
        custom = "gemini-custom-lab"
        catalog = _catalog(("agy", HELIUM))
        cfg = {"executors": {"agy": {"custom_models": [{"model_id": custom, "family": "gemini"}]}}}
        result = ms.register_model_slot_into_config(cfg, "agy", custom, catalog=catalog, slot="lab")
        self.assertTrue(result["ok"])
        self.assertEqual(result["model_id"], custom)
        self.assertEqual(cfg["model_stack"]["pins"]["lab"], custom)
        self.assertEqual(cfg["model_stack"]["slots"]["lab"]["fallback_model"], custom)
        string_cfg = {"executors": {"agy": {"custom_models": [custom]}}}
        string_result = ms.register_model_slot_into_config(
            string_cfg, "agy", custom, catalog=catalog, slot="lab-str",
        )
        self.assertEqual(string_result["resolved"]["effective_model"], custom)

    def test_non_readonly_executor_rejects_direct_audit_and_skips_extra_audit(self) -> None:
        cfg = {"executors": {"agy": {"supports_readonly": False}},
               "model_stack": {"tiers": {"mid": [], "audit": ["codex"]}}}
        catalog = _catalog(("agy", HELIUM))
        with self.assertRaisesRegex(ValueError, "non-readonly"):
            ms.register_model_slot_into_config(cfg, "agy", HELIUM, catalog=catalog, tier="audit")
        result = ms.register_model_slot_into_config(
            cfg, "agy", HELIUM, catalog=catalog, slot="trial", extra_tiers=("audit", "low"),
        )
        self.assertFalse(result["readonly_capable"])
        self.assertIn("audit", result["warning"])
        self.assertEqual(result["tiers_updated"], ["mid", "low"])
        self.assertEqual(cfg["model_stack"]["tiers"], {"mid": ["trial"], "low": ["trial"], "audit": ["codex"]})

    def test_blocked_models_require_force_to_store_a_pin(self) -> None:
        for cli, mid, error in (
            ("agy", HELIUM, "disabled"),
            ("cursor-agent", "auto", "blocked by policy"),
            ("cursor-agent", "vendor/composer-2", "blocked by policy"),
            ("grok", "gpt-6@500k", "disallowed"),
            ("grok", "grok-4.7@256k", "disallowed"),
            ("grok", "grok-4.7-fast@500k", "disallowed"),
        ):
            with self.subTest(cli=cli, model=mid):
                cfg = {"model_stack": {}, "executors": {"agy": {"disabled_models": [HELIUM]}}}
                catalog = _catalog((cli, mid))
                with self.assertRaisesRegex(ValueError, error):
                    ms.register_model_slot_into_config(cfg, cli, mid, slot="trial", catalog=catalog)
                self.assertEqual(cfg["model_stack"], {})
                result = ms.register_model_slot_into_config(cfg, cli, mid, slot="trial", catalog=catalog, force=True)
                self.assertTrue(result["ok"])
                self.assertEqual(cfg["model_stack"]["pins"]["trial"], mid)
                self.assertEqual(cfg["model_stack"]["slots"]["trial"]["fallback_model"], mid)

    def test_reserved_names_are_rejected_even_when_forced(self) -> None:
        catalog = _catalog(("agy", HELIUM))
        for slot in (*RESERVED, "bad.slot", "x" * 49):
            with self.subTest(slot=slot), self.assertRaisesRegex(ValueError, "Invalid slot name"):
                ms.register_model_slot_into_config({}, "agy", HELIUM, slot=slot, catalog=catalog, force=True)

    def test_failed_registration_does_not_mutate_empty_or_existing_config(self) -> None:
        catalog = _catalog(("agy", HELIUM))
        invalids = (
            {"policy": "canary"},
            {"slot": "mid", "force": True},
            {"slot": "bad.slot", "force": True},
        )
        for options in invalids:
            with self.subTest(options=options, config="empty"):
                cfg = {}
                with self.assertRaises(ValueError):
                    ms.register_model_slot_into_config(cfg, "agy", HELIUM, catalog=catalog, **options)
                self.assertEqual(cfg, {})
        cfg = {"executors": {"agy": {"enabled": True}}, "model_stack": {"pins": {"codex": "gpt-6"}}}
        before = deepcopy(cfg)
        for options in invalids:
            with self.subTest(options=options, config="existing"):
                with self.assertRaises(ValueError):
                    ms.register_model_slot_into_config(cfg, "agy", HELIUM, catalog=catalog, **options)
                self.assertEqual(cfg, before)

    def test_missing_catalog_requires_force(self) -> None:
        missing = r"(?i)catalog.*force|force.*catalog"
        cfg = {}
        with self.assertRaisesRegex(ValueError, missing):
            ms.register_model_slot_into_config(cfg, "agy", HELIUM)
        self.assertEqual(cfg, {})
        result = ms.register_model_slot_into_config(cfg, "agy", HELIUM, force=True)
        self.assertTrue(result["ok"])
        self.assertEqual(cfg["model_stack"]["slots"][result["slot"]]["fallback_model"], HELIUM)
        path = self.home / "config.json"
        with self.assertRaisesRegex(ValueError, missing):
            ms.register_model_slot("agy", HELIUM)
        self.assertFalse(path.exists())
        result = ms.register_model_slot("agy", HELIUM, force=True)
        self.assertTrue(result["ok"])
        saved = json.loads(path.read_text(encoding="utf-8"))["model_stack"]
        self.assertEqual(saved["pins"][result["slot"]], HELIUM)
        self.assertEqual(saved["slots"][result["slot"]]["fallback_model"], HELIUM)

    def test_failed_validation_preserves_deleted_slot_until_successful_registration(self) -> None:
        cfg = {"model_stack": {"disabled_slots": ["trial", "codex"], "tiers": {"mid": ["agy"]}}}
        catalog = _catalog(("agy", HELIUM))
        before = deepcopy(cfg)
        for invalid in ({"tier": "urgent"}, {"tier_position": "first"}, {"extra_tiers": ("low", "bad")}):
            with self.subTest(options=invalid):
                with self.assertRaises(ValueError):
                    ms.register_model_slot_into_config(cfg, "agy", HELIUM, slot="trial", catalog=catalog, **invalid)
                self.assertEqual(cfg, before)
        ms.register_model_slot_into_config(cfg, "agy", HELIUM, slot="trial", catalog=catalog)
        self.assertEqual(cfg["model_stack"]["disabled_slots"], ["codex"])
        self.assertEqual(ms.ModelStack(config=cfg, catalog=catalog).resolve_slot("trial").effective_model, HELIUM)

    def test_dry_run_neither_creates_nor_rewrites_config(self) -> None:
        path = self.home / "config.json"
        ms.save_catalog(_catalog(("agy", HELIUM)))
        result = ms.register_model_slot("agy", HELIUM, dry_run=True)
        self.assertTrue(result["dry_run"])
        self.assertEqual(result["resolved"]["effective_model"], HELIUM)
        self.assertFalse(path.exists())
        original = b'{"model_stack": {"tiers": {"mid": ["agy"]}}}\n'
        path.write_bytes(original)
        ms.register_model_slot("agy", HELIUM, dry_run=True)
        self.assertEqual(path.read_bytes(), original)

    def test_disk_registration_round_trips_through_a_fresh_stack(self) -> None:
        path = self.home / "config.json"
        ms.save_catalog(_catalog(("agy", HELIUM, "gemini-5-helium-xhigh")))
        with self.assertRaisesRegex(ValueError, "not found"):
            ms.register_model_slot("agy", "gemini-absent", slot="lab")
        self.assertFalse(path.exists())
        result = ms.register_model_slot("agy", HELIUM, slot="lab", tier="high")
        self.assertFalse(result["dry_run"])
        self.assertEqual(result["config_path"], str(path))
        saved = json.loads(path.read_text(encoding="utf-8"))["model_stack"]
        self.assertEqual(saved["pins"]["lab"], HELIUM)
        self.assertIn("lab", saved["tiers"]["high"])
        resolved = ms.ModelStack().resolve_slot("lab")
        self.assertEqual(resolved.source, "pin")
        self.assertEqual(resolved.tier, "high")
        self.assertEqual(resolved.effective_model, HELIUM)

    def test_overwrite_canonicalizes_case_variant_and_alias_keys(self) -> None:
        cursor_model = "gpt-6-astra-high"
        catalog = _catalog(("agy", HELIUM), ("cursor-agent", cursor_model))
        cfg = {
            "model_stack": {
                "slots": {
                    "Lab": {
                        "cli": "agy", "tier": "low", "family": "gemini",
                        "include_patterns": ["*old*"], "policy": "pin",
                    },
                    "cursor": {
                        "cli": "cursor-agent", "tier": "mid", "family": "gpt",
                        "include_patterns": ["*old*"], "policy": "pin",
                    },
                },
                "pins": {"Lab": "gemini-old", "cursor": "old-cursor", "codex": "gpt-6"},
                "tiers": {"mid": ["Lab", "cursor", "agy"], "high": ["Lab"]},
            }
        }
        result = ms.register_model_slot_into_config(
            cfg, "agy", HELIUM, slot="lab", catalog=catalog, overwrite=True, tier="mid",
        )
        section = cfg["model_stack"]
        self.assertEqual(result["slot"], "lab")
        self.assertNotIn("Lab", section["slots"])
        self.assertEqual(section["slots"]["lab"]["fallback_model"], HELIUM)
        self.assertNotIn("Lab", section["pins"])
        self.assertEqual(section["pins"]["lab"], HELIUM)
        self.assertEqual(section["pins"]["codex"], "gpt-6")
        self.assertNotIn("Lab", section["tiers"]["mid"])
        self.assertNotIn("Lab", section["tiers"]["high"])
        self.assertIn("lab", section["tiers"]["mid"])
        self.assertEqual(section["tiers"]["mid"].count("lab"), 1)

        result = ms.register_model_slot_into_config(
            cfg, "cursor-agent", cursor_model, slot="cursor", catalog=catalog,
            overwrite=True, tier="mid",
        )
        section = cfg["model_stack"]
        self.assertEqual(result["slot"], "cursor-mid")
        self.assertNotIn("cursor", section["slots"])
        self.assertIn("cursor-mid", section["slots"])
        self.assertNotIn("cursor", section["pins"])
        self.assertEqual(section["pins"]["cursor-mid"], cursor_model)
        self.assertNotIn("cursor", section["tiers"]["mid"])
        self.assertIn("cursor-mid", section["tiers"]["mid"])
        self.assertEqual(section["tiers"]["mid"].count("cursor-mid"), 1)
