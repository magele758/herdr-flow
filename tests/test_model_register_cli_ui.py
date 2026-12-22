"""Offline end-to-end contracts for `hflow models register` and the Config Center register action."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import http.client
from io import StringIO
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import threading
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
        env = patch.dict(os.environ, {
            "HOME": str(self.user_home), "HFLOW_HOME": str(self.home),
            "PATH": os.environ.get("PATH", os.defpath),
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)
        # Discovery swallows exceptions, so a raising stub alone could hide a spawned CLI.
        self._popen_patch = patch.object(subprocess, "Popen", side_effect=OSError("offline test"))
        self.popen = self._popen_patch.start()
        self.addCleanup(self._popen_patch.stop)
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

    def test_human_table_marks_disabled_models_and_emits_force_commands(self) -> None:
        self.write_config({"executors": {"agy": {"disabled_models": [HELIUM]}}})
        code, out, err = self.call("register", "--discover", "--cli", "agy", "--include-disabled")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn(f"{HELIUM} [disabled]", out)
        self.assertIn(f"hflow models register agy {HELIUM} --force", out)
        self.assertIn(f"hflow models register agy:{HELIUM} --force --dry-run", out)
        self.assertIn("--force", out)
        # Advertised dry-run command with --force succeeds, whereas omitting --force fails.
        code_ok, out_ok, err_ok = self.call("register", f"agy:{HELIUM}", "--force", "--dry-run", "--json")
        self.assertEqual(code_ok, EXIT_OK, err_ok)
        self.assertTrue(json.loads(out_ok)["dry_run"])
        code_fail, _, err_fail = self.call("register", f"agy:{HELIUM}", "--dry-run")
        self.assertEqual(code_fail, EXIT_INVALID_INPUT)
        self.assertIn("disabled", err_fail.lower())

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

    def test_discover_rejects_positional_targets(self) -> None:
        for args in (
            ("--discover", "agy", HELIUM),
            ("--discover", f"agy:{HELIUM}"),
            ("agy", HELIUM, "--discover"),
        ):
            with self.subTest(args=args):
                code, out, err = self.call("register", *args)
                self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
                self.assertRegex(err, r"(?i)discover")
                self.assertFalse(self.config_path.exists())

    def test_discover_rejects_register_only_policy_flag(self) -> None:
        for args in (
            ("--discover", "--policy", "track_family"),
            ("--discover", "--policy", "pin"),
            ("--policy", "track_family"),
        ):
            with self.subTest(args=args):
                code, out, err = self.call("register", *args)
                self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
                self.assertIn("--policy", err)
                self.assertFalse(self.config_path.exists())
        self.assertEqual(self.discovered(), [("agy", HELIUM), ("omp", ASTRA)])

    def test_direct_registration_rejects_discovery_only_flags(self) -> None:
        for args in (
            ("agy", HELIUM, "--cli", "agy"),
            ("agy", HELIUM, "--include-fast"),
            ("agy", HELIUM, "--include-disabled"),
            (f"agy:{HELIUM}", "--cli", "omp"),
        ):
            with self.subTest(args=args):
                code, out, err = self.call("register", *args)
                self.assertEqual((code, out), (EXIT_INVALID_INPUT, ""))
                self.assertRegex(err, r"--cli|--include-fast|--include-disabled")
                self.assertFalse(self.config_path.exists())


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

    def test_custom_models_are_registrable_when_absent_from_cached_catalog(self) -> None:
        custom = "gemini-custom-lab"
        self.write_config({"executors": {"agy": {"custom_models": [{"model_id": custom, "family": "gemini"}]}}})
        state = config_ui.get_config_state()
        agy_models = {row["model_id"]: row for row in {item["id"]: item for item in state["executors"]}["agy"]["models"]}
        self.assertIn(custom, agy_models)
        self.assertTrue(agy_models[custom]["custom"])
        self.assertIs(agy_models[custom]["registrable"], True)
        registered = self.mutate(model_id=custom, slot="lab")
        self.assertEqual(self.slot(registered, "lab")["resolved"]["effective_model"], custom)
        self.assertEqual(self.saved_stack()["pins"]["lab"], custom)
        code, out, err = self.call("register", "agy", custom, "--slot", "lab-cli", "--json")
        self.assertEqual(code, EXIT_OK, err or out)
        self.assertEqual(json.loads(out)["model_id"], custom)

    def test_discover_cards_hide_audit_for_non_readonly_executors(self) -> None:
        rows = {(row["cli"], row["model_id"]): row for row in config_ui.get_config_state()["unregistered_models"]}
        self.assertTrue(rows[("agy", HELIUM)]["readonly_capable"])
        self.assertFalse(rows[("omp", ASTRA)]["readonly_capable"])
        page = config_ui.render_config_html(initial_state={})
        self.assertIn("item.readonly_capable", page)
        self.assertIn("t!=='audit'", page.replace(" ", ""))
        with self.assertRaisesRegex(ValueError, "non-readonly"):
            config_ui.apply_config_mutation(
                "register_model_slot", {"cli": "omp", "model_id": ASTRA, "tier": "audit"},
            )
        self.assertFalse(self.config_path.exists())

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
        drift_guard = page[page.find("d.kind==='new_flagship'"):page.find("function unregisteredBanner")]
        self.assertIn("model.registrable", drift_guard)
        self.assertNotIn("!model||model.registrable", drift_guard.replace(" ", ""))

    def test_state_hides_register_for_excluded_and_alias_bound_models(self) -> None:
        banned = "claude-opus-banned"
        catalog = _catalog(agy=(NEON, HELIUM), omp=("xai/grok-4.8", ASTRA, MINI_FAST))
        catalog.clis["claude"] = ms.CliCatalogEntry(
            binary="claude", ok=True, default_model="opus",
            models=[ms.parse_model_attributes("claude", mid) for mid in ("opus", banned, "claude-sonnet-5")],
        )
        ms.save_catalog(catalog)
        self.write_config({"model_stack": {"global_exclude_patterns": [f"*{HELIUM}*", banned]}})
        with patch.dict(os.environ, {"ANTHROPIC_DEFAULT_OPUS_MODEL": banned}):
            state = config_ui.get_config_state()
            executors = {row["id"]: row for row in state["executors"]}
            agy_models = {row["model_id"]: row for row in executors["agy"]["models"]}
            if HELIUM in agy_models:
                self.assertIs(agy_models[HELIUM]["registrable"], False)
            claude_models = {row["model_id"]: row for row in executors["claude"]["models"]}
            if "opus" in claude_models:
                self.assertIs(claude_models["opus"]["registrable"], False)
            if banned in claude_models:
                self.assertIs(claude_models[banned]["registrable"], False)
            with self.assertRaisesRegex(ValueError, r"(?i)exclu|disabled|pattern"):
                config_ui.apply_config_mutation("register_model_slot", {"cli": "agy", "model_id": HELIUM})
            with self.assertRaisesRegex(ValueError, r"(?i)exclu|disabled|pattern|bound"):
                config_ui.apply_config_mutation("register_model_slot", {"cli": "claude", "model_id": "opus"})

    def _http(self, server, method="GET", path="/api/config", headers=(), body=None):
        conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        try:
            conn.putrequest(method, path, skip_host=True)
            for key, value in headers:
                conn.putheader(key, value)
            if body is not None:
                conn.putheader("Content-Type", "application/json")
                conn.putheader("Content-Length", str(len(body)))
            conn.endheaders(body)
            reply = conn.getresponse()
            return reply.status, reply.read().decode("utf-8")
        finally:
            conn.close()

    def test_http_register_requires_token_and_updates_config(self) -> None:
        with config_ui.create_config_server(config_path=self.config_path, rules_home=self.home) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            try:
                loopback = ("Host", f"127.0.0.1:{server.server_port}")
                origin = ("Origin", server.origin)
                status, page = self._http(server, path="/config", headers=[loopback, origin])
                self.assertEqual(status, 200)
                boot = json.loads(re.search(
                    r'<script id="bootstrap" type="application/json">(.*?)</script>', page, re.S,
                ).group(1))
                self.assertEqual(boot["token"], server.token)
                payload = json.dumps({
                    "action": "register_model_slot",
                    "payload": {"cli": "agy", "model_id": HELIUM},
                }).encode()
                status, reply = self._http(server, "POST", headers=[loopback, origin], body=payload)
                self.assertEqual(status, 403)
                self.assertIn("Token", json.loads(reply)["error"])
                self.assertFalse(self.config_path.exists())
                status, reply = self._http(
                    server, "POST",
                    headers=[loopback, origin, ("X-Hflow-Token", "invalid")],
                    body=payload,
                )
                self.assertEqual(status, 403)
                self.assertFalse(self.config_path.exists())
                status, reply = self._http(
                    server, "POST",
                    headers=[loopback, origin, ("X-Hflow-Token", boot["token"])],
                    body=payload,
                )
                self.assertEqual(status, 200, reply)
                body = json.loads(reply)
                self.assertTrue(body["ok"])
                self.assertEqual(self.slot(body["state"], "agy-helium")["model_id"], HELIUM)
                self.assertEqual(self.saved_stack()["pins"]["agy-helium"], HELIUM)
                status, reply = self._http(server, headers=[loopback])
                self.assertEqual(status, 200)
                state = json.loads(reply)["state"]
                self.assertEqual(self.unregistered(state), [("omp", ASTRA)])
            finally:
                server.shutdown()
                thread.join(3)

    def _run_dom(self, html: str, spec: dict) -> str:
        node_binary = shutil.which("node")
        if not node_binary:
            self.skipTest("Node.js is unavailable for Config Center DOM tests")
        html_path = self.home / "config-page.html"
        spec_path = self.home / "config-dom-spec.json"
        html_path.write_text(html, encoding="utf-8")
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        self._popen_patch.stop()
        try:
            result = subprocess.run(
                [node_binary, "--no-warnings", "-e", _CONFIG_DOM_HARNESS, str(html_path), str(spec_path)],
                capture_output=True, text=True, timeout=20,
            )
        finally:
            self.popen = self._popen_patch.start()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def test_dom_click_registers_through_http_and_hides_ineligible_actions(self) -> None:
        banned = "claude-opus-banned"
        catalog = _catalog(agy=(NEON, HELIUM), omp=("xai/grok-4.8", ASTRA, MINI_FAST))
        catalog.clis["claude"] = ms.CliCatalogEntry(
            binary="claude", ok=True, default_model="opus",
            models=[ms.parse_model_attributes("claude", mid) for mid in ("opus", banned)],
        )
        ms.save_catalog(catalog)
        self.write_config({"model_stack": {"global_exclude_patterns": [banned]}})
        with config_ui.create_config_server(config_path=self.config_path, rules_home=self.home) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()
            try:
                loopback = ("Host", f"127.0.0.1:{server.server_port}")
                origin = ("Origin", server.origin)
                status, page = self._http(server, path="/config", headers=[loopback, origin])
                self.assertEqual(status, 200)
                listed = self._run_dom(page, {"origin": server.origin, "op": "list"})
                buttons = json.loads(listed)
                self.assertTrue(any(item["text"] == "一键注册 Slot" for item in buttons))
                helium_row = [item for item in buttons if HELIUM in item.get("row", "")]
                self.assertTrue(
                    any(item["text"] == "+ 注册 Slot" for item in helium_row)
                    or any(item["text"] == "一键注册 Slot" and HELIUM in item.get("row", "") for item in buttons)
                )
                self.assertFalse(any(
                    item["text"] in {"+ 注册 Slot", "注册为新 Slot"}
                    and any(token in item.get("row", "") for token in (banned, "opus"))
                    for item in buttons
                ))
                clicked = self._run_dom(page, {
                    "origin": server.origin, "op": "click", "text": "一键注册 Slot", "model_id": HELIUM,
                })
                self.assertIn("已保存", clicked)
                self.assertEqual(self.saved_stack()["pins"]["agy-helium"], HELIUM)
            finally:
                server.shutdown()
                thread.join(3)

        missing = config_ui.get_config_state()
        missing["drifts"] = [{
            "kind": "new_flagship", "cli": "agy", "target_model": "gemini-absent",
            "severity": "info", "slot": "agy", "message": "missing",
        }]
        page = config_ui.render_config_html(initial_state=missing, api_token="tok")
        listed = json.loads(self._run_dom(page, {"origin": "http://127.0.0.1", "op": "list"}))
        self.assertFalse(any(item["text"] == "注册为新 Slot" for item in listed))


_CONFIG_DOM_HARNESS = r'''
const fs = require('fs');
const html = fs.readFileSync(process.argv[1], 'utf8');
const spec = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const nativeFetch = global.fetch;
class TokenList {
  constructor(node){ this.node = node; }
  toggle(name, force){
    const parts = new Set(String(this.node.className||'').split(/\s+/).filter(Boolean));
    const on = force===undefined ? !parts.has(name) : Boolean(force);
    if(on) parts.add(name); else parts.delete(name);
    this.node.className = [...parts].join(' ');
    return on;
  }
}
class El {
  constructor(tag){
    this.tagName = String(tag||'div').toUpperCase();
    this.children = [];
    this.parent = null;
    this.attrs = {};
    this.className = '';
    this._text = '';
    this.value = '';
    this.checked = false;
    this.disabled = false;
    this.required = false;
    this.readOnly = false;
    this.type = '';
    this.onclick = null;
    this.onchange = null;
    this.onsubmit = null;
    this.inert = false;
    this.dataset = {};
    this.style = {};
    this.options = [];
    this.classList = new TokenList(this);
  }
  get textContent(){
    if(this.children.length) return this.children.map(child => child.textContent).join('');
    return this._text;
  }
  set textContent(value){ this._text = value==null ? '' : String(value); this.children = []; }
  get childElementCount(){ return this.children.length; }
  append(...nodes){
    for(let node of nodes){
      if(node==null || node===false) continue;
      if(typeof node !== 'object'){
        const text = new El('#text');
        text._text = String(node);
        node = text;
      }
      node.parent = this;
      this.children.push(node);
    }
    return this;
  }
  replaceChildren(...nodes){
    for(const child of this.children) child.parent = null;
    this.children = [];
    this.append(...nodes);
  }
  setAttribute(key, value){ this.attrs[key] = String(value); }
  add(option){ this.options.push(option); this.append(option); }
  querySelector(sel){
    const want = String(sel||'').toLowerCase();
    const walk = node => {
      if(node.tagName && node.tagName.toLowerCase()===want) return node;
      for(const child of node.children||[]){
        const found = walk(child);
        if(found) return found;
      }
      return null;
    };
    return walk(this);
  }
  focus(){}
}
class OptionEl extends El {
  constructor(text, value){ super('option'); this.textContent = text; this.value = value; }
}
const elements = {};
function ensure(id){
  if(!elements[id]){ elements[id] = new El('div'); elements[id].attrs.id = id; }
  return elements[id];
}
const bootMatch = html.match(/<script id="bootstrap" type="application\/json">([\s\S]*?)<\/script>/);
const scriptMatch = html.match(/<script>\n'use strict';([\s\S]*?)<\/script><\/body>/);
if(!bootMatch || !scriptMatch) { console.error('missing bootstrap or page script'); process.exit(1); }
ensure('bootstrap').textContent = bootMatch[1];
ensure('path'); ensure('nav'); ensure('notice'); ensure('content');
global.Option = OptionEl;
global.document = {
  getElementById: ensure,
  createElement: tag => new El(tag),
};
global.fetch = async (url, opts={}) => {
  const target = new URL(url, spec.origin);
  const headers = Object.assign({Host: target.host}, opts.headers||{});
  return nativeFetch(target, {method: opts.method||'GET', headers, body: opts.body});
};
eval(scriptMatch[1]);
function walk(node, visit){
  visit(node);
  for(const child of node.children||[]) walk(child, visit);
}
function rowText(node){
  let cursor = node;
  while(cursor){
    if(cursor.className === 'row') return cursor.textContent;
    cursor = cursor.parent;
  }
  return node.textContent;
}
function collectButtons(){
  const found = [];
  walk(ensure('content'), node => {
    if(node.tagName === 'BUTTON') found.push({text: node.textContent, row: rowText(node)});
  });
  return found;
}
function findButton(text, modelId){
  const buttons = [];
  walk(ensure('content'), node => {
    if(node.tagName==='BUTTON' && node.textContent===text) buttons.push(node);
  });
  if(!modelId) return buttons[0] || null;
  return buttons.find(button => rowText(button).includes(modelId)) || null;
}
(async () => {
  if(spec.op === 'list'){
    process.stdout.write(JSON.stringify(collectButtons()));
    return;
  }
  if(spec.op === 'click'){
    const button = findButton(spec.text, spec.model_id);
    if(!button || typeof button.onclick !== 'function'){
      console.error('button not found: '+spec.text+' '+(spec.model_id||''));
      process.exit(1);
    }
    await button.onclick();
    process.stdout.write(ensure('notice').textContent + '\n' + JSON.stringify(collectButtons()));
    return;
  }
  console.error('unknown op');
  process.exit(1);
})().catch(err => { console.error(err && err.stack || err); process.exit(1); });
'''


if __name__ == "__main__":
    unittest.main()
