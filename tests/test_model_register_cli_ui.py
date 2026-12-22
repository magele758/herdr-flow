"""Offline end-to-end contracts for `hflow models register` and the Config Center register action."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from hflow import cli, config_ui, model_stack as ms
from hflow.contracts import EXIT_FORBIDDEN, EXIT_INVALID_INPUT, EXIT_OK


NEON = "gemini-4-neon-high"
HELIUM = "gemini-helium-xhigh"
ASTRA = "openai/gpt-6-astra-high"
MINI_FAST = "openai/gpt-6-mini-fast"


def _catalog(**groups: tuple[str, ...]) -> ms.CatalogSnapshot:
    """Build a fresh catalog whose first model per CLI is that CLI's native default."""
    return ms.CatalogSnapshot(clis={
        name: ms.CliCatalogEntry(
            binary=name, ok=True, default_model=ids[0],
            models=[ms.parse_model_attributes(name, mid) for mid in ids],
        )
        for name, ids in groups.items()
    })


class RegisterTestCase(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        self.user_home = root / "user"
        self.user_home.mkdir()
        self.home = root / "hflow"
        self.config_path = self.home / "config.json"
        # clear=True also drops the HFLOW_WORKER/HFLOW_LEDGER_DB of a surrounding worker session.
        env = patch.dict(os.environ, {"HOME": str(self.user_home), "HFLOW_HOME": str(self.home)}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        # Discovery swallows exceptions, so a raising stub alone could hide a spawned CLI.
        popen = patch.object(subprocess, "Popen", side_effect=OSError("offline test"))
        self.popen = popen.start()
        self.addCleanup(popen.stop)
        ms.save_catalog(_catalog(agy=(NEON, HELIUM), omp=("xai/grok-4.8", ASTRA, MINI_FAST)))

    def tearDown(self) -> None:
        self.popen.assert_not_called()
        self.assertEqual(list(self.user_home.iterdir()), [], "nothing may be written under $HOME")

    def write_config(self, config: dict) -> bytes:
        self.config_path.write_text(json.dumps(config), encoding="utf-8")
        return self.config_path.read_bytes()

    def saved_stack(self) -> dict:
        return json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]

    def call(self, *args: str) -> tuple[int, str, str]:
        stdout, stderr = StringIO(), StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(["models", *args])
        return code, stdout.getvalue(), stderr.getvalue()

    def invoke(self, *args: str) -> dict:
        code, out, err = self.call(*args, "--json")
        self.assertEqual(code, EXIT_OK, err or out)
        return json.loads(out)

    def register(self, *args: str) -> dict:
        return self.invoke("register", "agy", HELIUM, *args)

    def shown(self, slot: str) -> dict:
        return {row["slot"]: row for row in self.invoke("show")["slots"]}[slot]

    def discovered(self, *args: str) -> list[tuple[str, str]]:
        payload = self.invoke("register", "--discover", *args)
        self.assertEqual(payload["count"], len(payload["models"]))
        return [(row["cli"], row["model_id"]) for row in payload["models"]]


class CliDiscoverTests(RegisterTestCase):
    def test_json_lists_suggestions_and_is_the_default_mode(self) -> None:
        payload = self.invoke("register", "--discover")
        self.assertEqual((payload["ok"], payload["mode"], payload["cli"], payload["count"]), (True, "discover", "", 2))
        self.assertEqual(
            [(r["cli"], r["model_id"], r["suggested_slot"], r["suggested_tier"], r["suggested_policy"])
             for r in payload["models"]],
            [("agy", HELIUM, "agy-helium", "mid", "pin"), ("omp", ASTRA, "omp-astra", "high", "pin")],
        )
        self.assertEqual(self.invoke("register"), payload)
        self.assertFalse(self.config_path.exists())

    def test_cli_filter_and_fast_or_disabled_opt_in(self) -> None:
        self.write_config({"executors": {"agy": {"disabled_models": [HELIUM]}}})
        helium, astra, mini = ("agy", HELIUM), ("omp", ASTRA), ("omp", MINI_FAST)
        for args, expected in (
            ((), [astra]),
            (("--cli", "agy"), []),
            (("--cli", "omp"), [astra]),
            (("--cli", "omp", "--include-fast"), [astra, mini]),
            (("--cli", "agy", "--include-disabled"), [helium]),
            (("--include-fast", "--include-disabled"), [helium, astra, mini]),
        ):
            with self.subTest(args=args):
                self.assertEqual(self.discovered(*args), expected)

    def test_human_table_has_copyable_commands(self) -> None:
        code, out, err = self.call("register", "--discover", "--cli", "agy")
        self.assertEqual(code, EXIT_OK, err)
        header, _, row, *_ = out.splitlines()
        self.assertEqual(header.split(), ["CLI", "MODEL", "FAMILY", "SUGGESTED_SLOT", "TIER", "COMMAND"])
        command = f"hflow models register agy {HELIUM}"
        self.assertEqual(row.split(), ["agy", HELIUM, "gemini", "agy-helium", "mid", *command.split()])
        self.assertIn(f"hflow models register agy:{HELIUM} --dry-run", out)

    def test_human_output_distinguishes_missing_catalog_from_full_coverage(self) -> None:
        self.register()
        code, out, err = self.call("register", "--discover", "--cli", "agy")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("未发现未注册的新模型", out)
        ms.catalog_path().unlink()
        code, out, err = self.call("register", "--discover")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("no cached catalog", out)

    def test_refresh_probes_only_the_requested_cli(self) -> None:
        fresh = _catalog(agy=(NEON, HELIUM, "gemini-5-argon-high"))
        with patch.object(ms, "discover_all_clis", return_value=fresh) as probe:
            rows = self.discovered("--cli", "agy", "--refresh")
        self.assertCountEqual(rows, [("agy", HELIUM), ("agy", "gemini-5-argon-high")])
        self.assertEqual(list(probe.call_args.kwargs["clis"]), ["agy"])

    def test_empty_cli_filter_is_rejected(self) -> None:
        code, out, err = self.call("register", "--discover", "--cli", " ")
        self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
        self.assertIn("--cli", err)


class CliRegisterTests(RegisterTestCase):
    def test_registration_is_persisted_and_resolved_by_show(self) -> None:
        result = self.register("--tier", "mid")
        self.assertEqual(
            {key: result[key] for key in ("ok", "dry_run", "slot", "cli", "model_id", "tier", "policy", "tiers_updated")},
            {"ok": True, "dry_run": False, "slot": "agy-helium", "cli": "agy", "model_id": HELIUM,
             "tier": "mid", "policy": "pin", "tiers_updated": ["mid"]},
        )
        self.assertEqual(result["config_path"], str(self.config_path))
        saved = self.saved_stack()
        self.assertEqual(saved["pins"], {"agy-helium": HELIUM})
        self.assertEqual(saved["tiers"]["mid"], [*ms.INTENT_TIERS["mid"], "agy-helium"])
        row = self.shown("agy-helium")
        self.assertEqual(
            (row["cli"], row["tier"], row["effective_model"], row["source"], row["policy"], row["pinned"]),
            ("agy", "mid", HELIUM, "pin", "pin", True),
        )
        self.assertEqual(self.discovered("--cli", "agy"), [])

    def test_registration_preserves_unrelated_config(self) -> None:
        self.write_config({"default_view": "split", "model_stack": {"pins": {"codex": "gpt-6"}}})
        self.register()
        config = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertEqual(config["default_view"], "split")
        self.assertEqual(config["model_stack"]["pins"], {"codex": "gpt-6", "agy-helium": HELIUM})

    def test_shorthand_dry_run_previews_without_writing(self) -> None:
        shorthand = ("register", f"agy:{HELIUM}", "--dry-run")
        result = self.invoke(*shorthand)
        self.assertEqual((result["dry_run"], result["slot"], result["model_id"]), (True, "agy-helium", HELIUM))
        self.assertEqual(result["resolved"]["effective_model"], HELIUM)
        self.assertFalse(self.config_path.exists())
        before = self.write_config({"model_stack": {"tiers": {"mid": ["agy"]}}})
        code, out, err = self.call(*shorthand)
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("[DRY-RUN] Registered agy-helium", out)
        self.assertEqual(self.config_path.read_bytes(), before)

    def test_track_family_follows_a_newer_sibling_instead_of_pinning(self) -> None:
        older, newer = "gemini-4-helium-high", "gemini-5-helium-high"
        ms.save_catalog(_catalog(agy=(NEON, older, newer)))
        self.invoke("register", "agy", older, "--slot", "agy-helium")
        result = self.invoke(
            "register", "agy", older, "--slot", "agy-helium", "--overwrite",
            "--policy", "track_family", "--include-pattern", "*-helium-*",
        )
        self.assertEqual((result["policy"], result["resolved"]["effective_model"]), ("track_family", newer))
        self.assertEqual(result["include_patterns"], ["*-helium-*"])
        self.assertEqual(self.saved_stack()["pins"], {}, "the earlier pin must not shadow the family policy")
        row = self.shown("agy-helium")
        self.assertEqual((row["policy"], row["pinned"], row["effective_model"]), ("track_family", False, newer))

    def test_slot_tiers_and_position_options(self) -> None:
        # The inferred tier is mid, so "high" proves that --tier is honoured.
        base = {"high": ["codex"], "low": ["omp"]}
        for flags, tiers, updated in (
            ((), {"high": ["codex", "lab"], "low": ["omp"]}, ["high"]),
            (("--extra-tier", "low"), {"high": ["codex", "lab"], "low": ["omp", "lab"]}, ["high", "low"]),
            (("--extra-tier", "low", "--prepend"), {"high": ["lab", "codex"], "low": ["lab", "omp"]}, ["high", "low"]),
            (("--extra-tier", "low", "--no-tier"), base, []),
        ):
            with self.subTest(flags=flags):
                self.write_config({"model_stack": {"tiers": base}})
                result = self.register("--slot", "lab", "--tier", "high", *flags)
                self.assertEqual((result["slot"], result["tiers_updated"]), ("lab", updated))
                saved = self.saved_stack()
                self.assertEqual(saved["tiers"], tiers)
                self.assertEqual(saved["pins"], {"lab": HELIUM})
                self.assertEqual(self.shown("lab")["effective_model"], HELIUM)

    def test_existing_slot_requires_overwrite(self) -> None:
        self.register("--slot", "lab")
        before = self.config_path.read_bytes()
        code, out, err = self.call("register", "agy", NEON, "--slot", "lab", "--json")
        self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
        self.assertIn("'lab' already exists", err)
        self.assertEqual(self.config_path.read_bytes(), before)
        result = self.invoke("register", "agy", NEON, "--slot", "lab", "--tier", "mid", "--overwrite")
        self.assertEqual((result["slot"], result["model_id"]), ("lab", NEON))
        saved = self.saved_stack()
        self.assertEqual(saved["pins"], {"lab": NEON})
        self.assertEqual(saved["tiers"]["mid"].count("lab"), 1)
        self.assertEqual(self.shown("lab")["effective_model"], NEON)

    def test_registering_a_deleted_slot_restores_it(self) -> None:
        self.write_config({"model_stack": {"disabled_slots": ["agy-helium"]}})
        self.register("--slot", "agy-helium")
        self.assertNotIn("disabled_slots", self.saved_stack())
        self.assertEqual(self.shown("agy-helium")["effective_model"], HELIUM)

    def test_refresh_makes_a_just_released_model_registrable(self) -> None:
        argon = "gemini-5-argon-high"
        self.assertEqual(self.call("register", "agy", argon)[0], EXIT_INVALID_INPUT)
        with patch.object(ms, "discover_all_clis", return_value=_catalog(agy=(NEON, argon))) as probe:
            result = self.invoke("register", "agy", argon, "--refresh")
        self.assertEqual(list(probe.call_args.kwargs["clis"]), ["agy"])
        self.assertEqual(self.shown(result["slot"])["effective_model"], argon)

    def test_invalid_arguments_fail_without_writing(self) -> None:
        for args, message in (
            (("agy",), "<cli> <model_id>"),
            (("agy:",), "<cli> <model_id>"),
            (("agy", " "), "model_id"),
            ((f"agy:{HELIUM}", HELIUM), "<cli>:<model_id>"),
            (("unknown-cli", HELIUM), "Unknown CLI executor"),
            (("agy", "gemini-absent"), "无法注册模型 agy:gemini-absent，Model 'gemini-absent' not found in agy catalog"),
            (("agy", HELIUM, "--slot", " "), "--slot"),
            (("agy", HELIUM, "--slot", "mid"), "Invalid slot name"),
            (("agy", HELIUM, "--include-pattern", ""), "--include-pattern"),
            (("agy", HELIUM, "--tier", "urgent"), "--tier"),
            (("agy", HELIUM, "--extra-tier", "urgent"), "--extra-tier"),
            (("agy", HELIUM, "--policy", "canary"), "--policy"),
        ):
            with self.subTest(args=args):
                code, out, err = self.call("register", *args)
                self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
                self.assertIn(message, err)
                self.assertFalse(self.config_path.exists())

    def test_disabled_executor_or_model_is_rejected_until_forced(self) -> None:
        for executor in ({"enabled": False}, {"disabled_models": [HELIUM]}):
            with self.subTest(executor=executor):
                before = self.write_config({"executors": {"agy": executor}})
                code, out, err = self.call("register", "agy", HELIUM, "--json")
                self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
                self.assertIn("disabled", err)
                self.assertEqual(self.config_path.read_bytes(), before)
                self.assertEqual(self.register("--force")["slot"], "agy-helium")
                self.assertEqual(self.saved_stack()["pins"], {"agy-helium": HELIUM})

    def test_missing_catalog_requires_force(self) -> None:
        ms.catalog_path().unlink()
        for args in (("agy", HELIUM), ("agy", HELIUM, "--dry-run")):
            with self.subTest(args=args):
                code, out, err = self.call("register", *args)
                self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
                self.assertRegex(err, r"(?i)catalog")
                self.assertFalse(self.config_path.exists())
        result = self.register("--force")
        self.assertEqual((result["slot"], result["model_id"]), ("agy-helium", HELIUM))
        self.assertEqual(self.saved_stack()["pins"], {"agy-helium": HELIUM})


class CliDiffAndWorkerTests(RegisterTestCase):
    def test_diff_adds_unregistered_count_and_keeps_existing_fields(self) -> None:
        payload = self.invoke("diff")
        self.assertEqual(set(payload), {
            "ok", "cli", "count", "drifts", "hints", "stale_auto_refresh", "stale_clis", "unregistered_count",
        })
        self.assertIs(payload["ok"], True)
        self.assertEqual(payload["count"], len(payload["drifts"]))
        self.assertTrue(payload["hints"])
        self.assertEqual((payload["stale_auto_refresh"], payload["stale_clis"]), (True, []))
        self.assertEqual(payload["unregistered_count"], 2)
        filtered = self.invoke("diff", "--cli", "agy")
        self.assertEqual((filtered["cli"], filtered["unregistered_count"]), ("agy", 1))

    def test_diff_cli_filter_still_applies_to_drifts(self) -> None:
        ms.save_catalog(_catalog(agy=(NEON, "gemini-5-helium-high"), omp=("xai/grok-4.8", ASTRA)))
        self.assertIn("agy", [item["cli"] for item in self.invoke("diff")["drifts"]])
        filtered = self.invoke("diff", "--cli", "omp")
        self.assertNotIn("agy", [item["cli"] for item in filtered["drifts"]])
        self.assertEqual(filtered["unregistered_count"], 1)

    def test_diff_hint_disappears_once_everything_is_registered(self) -> None:
        hint = "hflow models register --discover"
        code, out, err = self.call("diff", "--cli", "agy")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("[Drifts]", out)
        self.assertIn(hint, out)
        self.register()
        self.assertEqual(self.invoke("diff", "--cli", "agy")["unregistered_count"], 0)
        self.assertNotIn(hint, self.call("diff", "--cli", "agy")[1])

    def test_worker_cannot_discover_or_register(self) -> None:
        self.assertEqual(EXIT_FORBIDDEN, 3)
        for args in (("--discover",), ("agy", HELIUM), (f"agy:{HELIUM}", "--dry-run")):
            with self.subTest(args=args), patch.dict(os.environ, {"HFLOW_WORKER": "1"}):
                code, out, err = self.call("register", *args)
                self.assertEqual((code, out), (EXIT_FORBIDDEN, ""))
                self.assertIn("HFLOW_WORKER=1", err)
                self.assertFalse(self.config_path.exists())


class ConfigUiRegisterTests(RegisterTestCase):
    def mutate(self, **payload: object) -> dict:
        reply = config_ui.apply_config_mutation("register_model_slot", {"cli": "agy", "model_id": HELIUM, **payload})
        self.assertEqual((reply["ok"], reply["action"]), (True, "register_model_slot"))
        return reply["state"]

    def unregistered(self, state: dict) -> list[tuple[str, str]]:
        return [(row["cli"], row["model_id"]) for row in state["unregistered_models"]]

    def slot(self, state: dict, name: str) -> dict:
        return {row["slot"]: row for row in state["slots"]}[name]

    def test_state_exposes_the_same_models_as_the_cli(self) -> None:
        rows = config_ui.get_config_state()["unregistered_models"]
        self.assertEqual(rows, self.invoke("register", "--discover")["models"])
        self.assertEqual([row["suggested_slot"] for row in rows], ["agy-helium", "omp-astra"])
        self.assertFalse(self.config_path.exists())

    def test_state_survives_discovery_failure(self) -> None:
        with patch.object(ms, "discover_unregistered_models", side_effect=RuntimeError("broken catalog")):
            state = config_ui.get_config_state()
        self.assertEqual(state["unregistered_models"], [])
        self.assertTrue(state["slots"])

    def test_registration_updates_config_slots_tiers_and_unregistered_models(self) -> None:
        state = self.mutate()
        row = self.slot(state, "agy-helium")
        self.assertEqual((row["cli"], row["tier"], row["policy"], row["model_id"]), ("agy", "mid", "pin", HELIUM))
        self.assertEqual(row["resolved"]["effective_model"], HELIUM)
        self.assertEqual(state["tiers"]["mid"], [*ms.INTENT_TIERS["mid"], "agy-helium"])
        self.assertEqual(self.unregistered(state), [("omp", ASTRA)])
        saved = self.saved_stack()
        self.assertEqual(saved["pins"], {"agy-helium": HELIUM})
        self.assertEqual(saved["slots"]["agy-helium"]["cli"], "agy")
        self.assertEqual(saved["tiers"]["mid"], state["tiers"]["mid"])
        self.assertEqual(self.unregistered(config_ui.get_config_state()), [("omp", ASTRA)])
        self.assertEqual(self.shown("agy-helium")["effective_model"], HELIUM)

    def test_registration_forwards_every_editor_option(self) -> None:
        self.write_config({"model_stack": {"tiers": {"high": ["codex"], "low": ["omp"]}}})
        state = self.mutate(
            slot="lab", tier="high", policy="track_family", add_to_tier=True, tier_position="prepend",
            extra_tiers=["low"], include_patterns=["*helium-x*"],
        )
        row = self.slot(state, "lab")
        self.assertEqual((row["tier"], row["policy"], row["model_id"]), ("high", "track_family", ""))
        self.assertEqual(row["include_patterns"], ["*helium-x*"])
        self.assertEqual(row["resolved"]["effective_model"], HELIUM)
        self.assertEqual(self.saved_stack()["tiers"], {"high": ["lab", "codex"], "low": ["lab", "omp"]})

        state = self.mutate(slot="solo", add_to_tier=False)
        self.assertEqual(self.slot(state, "solo")["model_id"], HELIUM)
        self.assertFalse(any("solo" in names for names in self.saved_stack()["tiers"].values()))

    def test_conflicting_slot_requires_overwrite(self) -> None:
        self.mutate(slot="lab")
        before = self.config_path.read_bytes()
        with self.assertRaisesRegex(ValueError, "'lab' already exists"):
            self.mutate(slot="lab", model_id=NEON)
        self.assertEqual(self.config_path.read_bytes(), before)
        state = self.mutate(slot="lab", model_id=NEON, overwrite=True)
        self.assertEqual(self.slot(state, "lab")["model_id"], NEON)
        self.assertEqual(self.saved_stack()["pins"], {"lab": NEON})

    def test_force_registers_a_disabled_model(self) -> None:
        self.write_config({"executors": {"agy": {"disabled_models": [HELIUM]}}})
        self.assertEqual(self.slot(self.mutate(force=True), "agy-helium")["model_id"], HELIUM)

    def _save_policy_catalog(self) -> None:
        catalog = _catalog(agy=(NEON, HELIUM), omp=("xai/grok-4.8", ASTRA, MINI_FAST))
        catalog.clis["cursor-agent"] = ms.CliCatalogEntry(
            binary="cursor-agent", ok=True, default_model="claude-opus-5",
            models=[ms.parse_model_attributes("cursor-agent", mid)
                    for mid in ("claude-opus-5", "auto", "composer-2")],
        )
        catalog.clis["grok"] = ms.CliCatalogEntry(
            binary="grok", ok=True, default_model="grok-4.8@500k",
            models=[ms.parse_model_attributes("grok", mid)
                    for mid in ("grok-4.8@500k", "grok-4.7@256k", "gpt-6@500k")],
        )
        ms.save_catalog(catalog)

    def test_missing_catalog_requires_force(self) -> None:
        ms.catalog_path().unlink()
        with self.assertRaisesRegex(ValueError, r"(?i)catalog"):
            config_ui.apply_config_mutation("register_model_slot", {"cli": "agy", "model_id": HELIUM})
        self.assertFalse(self.config_path.exists())
        before = self.write_config({"default_view": "split"})
        with self.assertRaisesRegex(ValueError, r"(?i)catalog"):
            config_ui.apply_config_mutation("register_model_slot", {"cli": "agy", "model_id": HELIUM})
        self.assertEqual(self.config_path.read_bytes(), before)
        self.assertEqual(self.slot(self.mutate(force=True), "agy-helium")["model_id"], HELIUM)

    def test_state_marks_policy_banned_models_not_registrable(self) -> None:
        self._save_policy_catalog()
        executors = {row["id"]: row for row in config_ui.get_config_state()["executors"]}
        cursor_models = {row["model_id"]: row for row in executors["cursor-agent"]["models"]}
        for mid in ("claude-opus-5", "auto", "composer-2"):
            self.assertIn(mid, cursor_models)
            self.assertIn("registrable", cursor_models[mid])
        self.assertIs(cursor_models["auto"]["registrable"], False)
        self.assertIs(cursor_models["composer-2"]["registrable"], False)
        self.assertIs(cursor_models["claude-opus-5"]["registrable"], True)
        grok_models = {row["model_id"]: row for row in executors["grok"]["models"]}
        self.assertIn("grok-4.8@500k", grok_models)
        self.assertIs(grok_models["grok-4.8@500k"]["registrable"], True)
        for mid in ("grok-4.7@256k", "gpt-6@500k"):
            if mid in grok_models:
                self.assertIs(grok_models[mid]["registrable"], False)

    def test_banned_cursor_model_requires_force(self) -> None:
        self._save_policy_catalog()
        with self.assertRaisesRegex(ValueError, r"(?i)blocked by policy|auto/composer"):
            config_ui.apply_config_mutation(
                "register_model_slot", {"cli": "cursor-agent", "model_id": "auto"},
            )
        self.assertFalse(self.config_path.exists())

    def test_explicit_config_path_uses_the_catalog_beside_it(self) -> None:
        argon, other = "gemini-5-argon-high", self.home / "other" / "config.json"
        ms.save_catalog(_catalog(agy=(NEON, argon)), path=other.with_name("model-catalog.json"))
        reply = config_ui.apply_config_mutation(
            "register_model_slot", {"cli": "agy", "model_id": argon, "slot": "lab"}, config_path=other,
        )
        self.assertEqual(self.slot(reply["state"], "lab")["resolved"]["effective_model"], argon)
        self.assertTrue(other.is_file())
        self.assertFalse(self.config_path.exists())

    def test_invalid_payloads_are_rejected_without_writing(self) -> None:
        before = self.write_config({"executors": {"omp": {"disabled_models": [ASTRA]}}})
        for payload, message in (
            ({"surprise": 1}, "Unexpected mutation fields"),
            ({"dry_run": True}, "Unexpected mutation fields"),
            ({"cli": " "}, "cli must be a non-empty string"),
            ({"model_id": None}, "model_id must be a non-empty string"),
            ({"slot": 7}, "slot must be a string"),
            ({"slot": "bad.slot"}, "Invalid slot name"),
            ({"tier": "urgent"}, "Invalid tier"),
            ({"policy": "canary"}, "policy must be"),
            ({"tier_position": "first"}, "tier_position must be"),
            ({"add_to_tier": "yes"}, "add_to_tier must be true or false"),
            ({"extra_tiers": "low"}, "extra_tiers must be a list"),
            ({"model_id": "gemini-absent"}, "not found in agy catalog"),
            ({"cli": "omp", "model_id": ASTRA}, "disabled"),
        ):
            with self.subTest(payload=payload):
                with self.assertRaisesRegex(ValueError, message):
                    self.mutate(**payload)
                self.assertEqual(self.config_path.read_bytes(), before)

    def test_page_wires_the_one_click_banner(self) -> None:
        # An empty state proves the markers come from the page itself, not from bootstrap data.
        page = config_ui.render_config_html(initial_state={})
        for marker in (
            "card.id='unregistered-banner'",
            "function unregisteredBanner()",
            "unregistered=unregisteredBanner()",
            "button('一键注册 Slot',()=>mutate('register_model_slot',{cli:item.cli,model_id:item.model_id,"
            "slot:slot.value.trim(),tier:tier.value,policy:policy.value,",
            "button('+ 注册 Slot',()=>mutate('register_model_slot'",
            "button('注册为新 Slot',()=>mutate('register_model_slot'",
            "m.registrable",
        ):
            with self.subTest(marker=marker):
                self.assertIn(marker, page)
        button_at = page.find("button('+ 注册 Slot'")
        self.assertGreaterEqual(button_at, 0)
        self.assertIn("m.registrable", page[max(0, button_at - 160):button_at])
        self.assertEqual(page.count("[banner,unregistered,adapt,"), 2, "both the executor and slot tabs show the banner")
        self.assertNotIn(HELIUM, page)
        self.assertIn(HELIUM, config_ui.render_config_html(initial_state=config_ui.get_config_state()))


if __name__ == "__main__":
    unittest.main()
