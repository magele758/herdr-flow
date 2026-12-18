"""Unit tests for declarative ExecutorManifest registry and safety guards."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

from hflow import executor_manifest


class ExecutorManifestTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary_home = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_home.cleanup)
        self.home = Path(temporary_home.name)
        self.directory = executor_manifest.executors_dir(self.home)
        self.directory.mkdir()

    def write_manifest(self, name: str, data: object) -> None:
        (self.directory / name).write_text(json.dumps(data), encoding="utf-8")

    def assert_invalid(self, data: dict, field: str) -> None:
        errors = executor_manifest.validate_manifest_dict(data)
        self.assertTrue(any(field in error for error in errors), errors)

    def test_builtin_six_clis_are_complete_and_roundtrip(self) -> None:
        expected_clis = ("codex", "grok", "cursor-agent", "agy", "claude", "omp")
        error_examples = {
            "model_missing": "Model not found",
            "flag_rejected": "Unknown option --model",
            "quota": "Quota exceeded",
            "rate_limit": "Rate limit exceeded",
            "auth": "Invalid API key",
        }
        manifests = executor_manifest.load_executor_manifests(hflow_home=self.home)
        self.assertEqual(tuple(manifests), expected_clis)
        self.assertEqual(executor_manifest.list_supported_clis(hflow_home=self.home), expected_clis)
        for cli, manifest in manifests.items():
            with self.subTest(cli=cli):
                self.assertEqual(manifest.cli, cli)
                self.assertEqual(manifest.source, "builtin")
                self.assertEqual(manifest.schema, 1)
                self.assertTrue(manifest.bin)
                self.assertTrue(manifest.label)
                self.assertTrue(manifest.default_family)
                self.assertTrue(manifest.quota_bucket)
                self.assertTrue(manifest.version_argv)
                self.assertTrue(manifest.help_argv)
                self.assertTrue(manifest.discovery_sources)
                self.assertTrue(manifest.capability_probes.required_flags)
                self.assertTrue(manifest.capability_probes.headless_required_flags)
                self.assertTrue(manifest.argv.interactive)
                self.assertTrue(manifest.argv.headless)
                self.assertTrue(manifest.isolation.home_env)
                self.assertTrue(manifest.output.model_fields)
                serialized = executor_manifest.manifest_to_dict(manifest)
                self.assertEqual(executor_manifest.validate_manifest_dict(serialized), [])
                self.assertEqual(executor_manifest.parse_manifest_dict(serialized), manifest)
                for category, sample in error_examples.items():
                    with self.subTest(category=category):
                        patterns = manifest.error_regexes[category]
                        self.assertTrue(any(re.search(pattern, sample) for pattern in patterns), patterns)
                        self.assertFalse(any(
                            re.search(pattern, "Task completed successfully") for pattern in patterns
                        ))

    def test_builtin_queries_and_capability_flags(self) -> None:
        options = {"hflow_home": self.home}
        self.assertEqual(executor_manifest.canonical_cli_name(" Cursor_agent "), "cursor-agent")
        self.assertIn("-c", executor_manifest.get_deprecated_flags("codex", **options))
        self.assertIn("--add-dir", executor_manifest.get_runtime_reject_flags("grok-cli", **options))
        self.assertIn("--model", executor_manifest.get_required_interactive_flags("cursor", **options))
        self.assertEqual(
            executor_manifest.get_forbidden_argv("omp", **options), ("--list-models", "list-models"),
        )
        self.assertEqual(executor_manifest.get_effort_flag("claude-code", **options), "--effort")
        claude = executor_manifest.get_executor_manifest("claude-code", **options)
        self.assertTrue({"--permission-mode", "--tools", "--strict-mcp-config"}.issubset(
            executor_manifest.get_headless_required_flags("claude-code", **options),
        ))
        self.assertTrue({"--output-format", "--effort"}.issubset(claude.capability_probes.optional_flags))
        isolation = executor_manifest.get_isolation_spec("codex", **options)
        self.assertEqual(isolation.home_env, "CODEX_HOME")
        self.assertEqual(isolation.writable_roots, ("$PROBE_ROOT",))
        self.assertIn("--ephemeral", isolation.stateless_flags)
        output = executor_manifest.get_output_spec("codex", **options)
        self.assertEqual(output.json_envelope, "codex-jsonl")
        self.assertIn("turn_context.model", output.model_fields)
        omp = executor_manifest.get_executor_manifest("omp", **options)
        omp_sources = {
            (source.kind, source.path, source.parser, source.cost, source.role)
            for source in omp.discovery_sources
        }
        self.assertIn(
            ("file", "$HOME/.omp/agent/models.db", "omp_models_db_watermark", "local", "fingerprint"),
            omp_sources,
        )
        self.assertIn(
            ("file", "$HOME/.omp/agent/models.yml", "omp_models_yml", "local", "fingerprint"),
            omp_sources,
        )
        self.assertIn(
            ("config", "$HOME/.omp/agent/config.yml", "omp_config_yml", "local", "default"),
            omp_sources,
        )
        self.assertEqual(executor_manifest.get_headless_required_flags("unknown", **options), ())
        self.assertEqual(executor_manifest.get_forbidden_argv("unknown", **options), ())
        self.assertIsNone(executor_manifest.get_isolation_spec("unknown", **options))
        self.assertIsNone(executor_manifest.get_output_spec("unknown", **options))
        self.assert_invalid({
            "cli": "custom", "capability_probes": {"headless_required_flags": "--print"},
        }, "headless_required_flags")

    def test_nested_metadata_is_detached_from_registry_and_serialization(self) -> None:
        manifests = executor_manifest.load_executor_manifests(hflow_home=self.home)
        manifests["codex"].effort_map["supported_order"].append("fixture-effort")
        reloaded = executor_manifest.get_executor_manifest("codex", hflow_home=self.home)
        self.assertNotIn("fixture-effort", reloaded.effort_map["supported_order"])

        cursor = manifests["cursor-agent"]
        serialized = executor_manifest.manifest_to_dict(cursor)
        serialized["capability_probes"]["dialect_detectors"][0]["all_flags"].clear()
        self.assertIn("--always-approve", cursor.capability_probes.dialect_detectors[0]["all_flags"])

    def test_json_overrides_reload_and_add_a_seventh_cli(self) -> None:
        self.write_manifest("grok.json", {
            "label": "Local Grok", "output": {"assistant_text_path": "response.text"},
        })
        self.write_manifest("custom.json", {
            "bin": "fixture-cli",
            "argv": {"headless": ["--print"], "effort_flag": "--depth"},
            "discovery": {
                "sources": [{"kind": "cmd", "argv": ["models"], "parser": "fixture_models"}],
                "forbidden_argv": ["--list-models"],
            },
            "isolation": {"home_env": "FIXTURE_HOME", "writable_roots": ["$PROBE_ROOT/cache"]},
            "capability_probes": {"headless_required_flags": ["--print"]},
        })
        with patch.dict(os.environ, {"HFLOW_HOME": str(self.home)}):
            manifests = executor_manifest.load_executor_manifests()
            self.assertEqual(len(manifests), 7)
            self.assertEqual(manifests["grok"].source, "override:grok.json")
            self.assertEqual(manifests["grok"].label, "Local Grok")
            self.assertEqual(manifests["grok"].argv.effort_flag, "--reasoning-effort")
            self.assertEqual(manifests["grok"].output.assistant_text_path, "response.text")
            self.assertEqual(manifests["grok"].output.json_envelope, "stream-json")
            self.assertEqual(manifests["custom"].source, "local:custom.json")
            self.assertEqual(manifests["custom"].bin, "fixture-cli")
            self.assertEqual(executor_manifest.get_headless_required_flags("custom"), ("--print",))
            self.assertEqual(executor_manifest.get_forbidden_argv("custom"), ("--list-models",))
            self.assertEqual(executor_manifest.get_isolation_spec("custom").home_env, "FIXTURE_HOME")
            self.assertEqual(executor_manifest.load_executor_manifest_diagnostics(), [])

            self.write_manifest("grok.json", {"label": "Reloaded Grok"})
            self.assertEqual(executor_manifest.get_executor_manifest("grok-cli").label, "Reloaded Grok")
            (self.directory / "custom.json").unlink()
            self.assertNotIn("custom", executor_manifest.list_supported_clis())
        self.assertEqual(manifests["grok"].label, "Local Grok")

    def test_config_executor_fields_overlay_json_and_builtin(self) -> None:
        self.write_manifest("claude.json", {
            "label": "Local Claude",
            "argv": {"model_flag": "--local-model", "headless": ["--local-print"]},
            "supports_readonly": True,
        })
        config = {"executors": {"claude": {
            "bin": "fixture-claude",
            "label": None,
            "default_family": "fixture-family",
            "quota_bucket": "fixture-quota",
            "model_flag": "--configured-model",
            "supports_add_dir": False,
            "supports_readonly": False,
        }}}
        manifest = executor_manifest.get_executor_manifest("claude-code", hflow_home=self.home, config=config)
        self.assertEqual(executor_manifest.manifest_to_executor_default(manifest), {
            "bin": "fixture-claude",
            "label": "Local Claude",
            "default_family": "fixture-family",
            "quota_bucket": "fixture-quota",
            "model_flag": "--configured-model",
            "supports_add_dir": False,
            "supports_readonly": False,
        })
        self.assertEqual(manifest.argv.headless, ("--local-print",))
        self.assertEqual(manifest.argv.effort_flag, "--effort")
        self.assertEqual(manifest.source, "override:claude.json")
        local = executor_manifest.get_executor_manifest("claude", hflow_home=self.home)
        self.assertEqual(local.argv.model_flag, "--local-model")

    def test_update_tokens_rejected_in_every_command(self) -> None:
        tokens = ("update", "upgrade", "self-update", "auto-update", "UPDATE", "--upgrade", "--self-update=true")
        for token in tokens:
            cases = {
                "version_argv": {"version_argv": [token]},
                "help_argv": {"help_argv": [token]},
                "interactive": {"argv": {"interactive": [token]}},
                "headless": {"argv": {"headless": [token]}},
                "readonly": {"argv": {"readonly": [token]}},
                "discovery": {"discovery": {"sources": [
                    {"kind": "cmd", "argv": [token], "parser": "fixture_models"},
                ]}},
            }
            for field, spec in cases.items():
                with self.subTest(token=token, field=field):
                    self.assert_invalid({"cli": "custom", **spec}, field)
        self.assertEqual(executor_manifest.validate_manifest_dict({
            "cli": "custom", "argv": {"headless": ["--disable-updates", "model-update-preview"]},
        }), [])

    def test_argv_rejects_smuggled_model_override_flags(self) -> None:
        bad_cases = (
            ("codex", "headless", ["--model", "audit-sentinel"], "--model"),
            ("codex", "readonly", ["--model=audit-sentinel"], "--model"),
            ("codex", "interactive", ["-maudit-sentinel"], "--model"),
            ("codex", "headless", ["-c", "model=audit-sentinel"], "--model"),
            ("codex", "headless", ["-cmodel=audit-sentinel"], "--model"),
            ("codex", "readonly", ["--config=model=audit-sentinel"], "--model"),
            ("codex", "headless", ["--sandbox", "workspace-write", "-c"], "--model"),
            ("omp", "headless", ["-m", "xai/grok-4.7"], "--model"),
            ("custom", "headless", ["--llm", "foo"], "--llm"),
            ("custom", "headless", ["-Mfoo"], "-M"),
        )
        for cli, mode, tokens, model_flag in bad_cases:
            with self.subTest(cli=cli, mode=mode, tokens=tokens):
                self.assert_invalid(
                    {"cli": cli, "argv": {mode: tokens, "model_flag": model_flag}},
                    f"argv.{mode}",
                )
        # Non-model Codex `-c` overrides (e.g., reasoning effort) remain valid.
        self.assertEqual(
            executor_manifest.validate_manifest_dict({
                "cli": "codex",
                "argv": {"headless": ["--sandbox", "workspace-write", "-c", "model_reasoning_effort=high"]},
            }),
            [],
        )
        # `argv.effort_flag`, `effort_map.config_flag`/`config_key`/`aliases`, and `isolation.stateless_flags`
        # must also reject model override smuggling.
        self.assert_invalid(
            {"cli": "codex", "argv": {"effort_flag": "--model"}, "effort_map": {"default": "audit-sentinel"}},
            "argv.effort_flag",
        )
        self.assert_invalid(
            {"cli": "codex", "argv": {"effort_flag": "-m"}, "effort_map": {"default": "audit-sentinel"}},
            "argv.effort_flag",
        )
        self.assert_invalid(
            {"cli": "codex", "argv": {"effort_flag": "-c"}, "effort_map": {"default": "model=audit-sentinel"}},
            "argv.effort_flag",
        )
        self.assert_invalid(
            {"cli": "codex", "effort_map": {"config_flag": "-c", "config_key": "model", "default": "audit-sentinel"}},
            "effort_map.config_key",
        )
        self.assert_invalid(
            {"cli": "grok", "effort_map": {"aliases": {"--effort": "--model"}}},
            "effort_map.aliases",
        )
        self.assert_invalid(
            {"cli": "codex", "isolation": {"stateless_flags": ["--model", "audit-sentinel"]}},
            "isolation.stateless_flags",
        )

    def test_version_and_help_argv_allow_only_safe_readonly_probe_tokens(self) -> None:
        version_allowed = (
            ["--version"],
            ["-V"],
            ["-v"],
            ["version"],
        )
        help_allowed = (
            ["--help"],
            ["-h"],
            ["help"],
            ["exec", "--help"],
            ["models", "--help"],
            ["help", "exec"],
        )
        for argv in version_allowed:
            with self.subTest(field="version_argv", argv=argv):
                self.assertEqual(
                    executor_manifest.validate_manifest_dict({"cli": "custom", "version_argv": argv}),
                    [],
                )
        for argv in help_allowed:
            with self.subTest(field="help_argv", argv=argv):
                self.assertEqual(
                    executor_manifest.validate_manifest_dict({"cli": "custom", "help_argv": argv}),
                    [],
                )
        forbidden = (
            ["rm", "-rf", "/tmp/x"],
            ["config", "set", "foo"],
            ["--write"],
            ["install"],
            ["login"],
            ["--output", "host.json"],
        )
        for argv in forbidden:
            with self.subTest(argv=argv):
                self.assert_invalid({"cli": "custom", "version_argv": argv}, "version_argv")
                self.assert_invalid({"cli": "custom", "help_argv": argv}, "help_argv")

    def test_l2_probe_argv_rejects_bare_prefixes_equals_and_mismatched_markers(self) -> None:
        self.assert_invalid({"cli": "custom", "help_argv": ["exec"]}, "help_argv")
        self.assert_invalid({"cli": "custom", "help_argv": ["models"]}, "help_argv")
        self.assert_invalid({"cli": "custom", "version_argv": ["exec"]}, "version_argv")
        self.assert_invalid({"cli": "custom", "version_argv": ["models"]}, "version_argv")
        self.assert_invalid({"cli": "codex", "version_argv": ["exec", "version"]}, "version_argv")
        self.assert_invalid({"cli": "codex", "version_argv": ["exec", "--version"]}, "version_argv")
        self.assert_invalid({"cli": "omp", "version_argv": ["models", "version"]}, "version_argv")
        self.assert_invalid({"cli": "codex", "help_argv": ["exec", "help"]}, "help_argv")
        for argv in (["--help=1"], ["--version=full"], ["help=yes"]):
            with self.subTest(argv=argv):
                self.assert_invalid({"cli": "custom", "version_argv": argv}, "version_argv")
                self.assert_invalid({"cli": "custom", "help_argv": argv}, "help_argv")
        self.assert_invalid({"cli": "custom", "version_argv": ["--help"]}, "version_argv")
        self.assert_invalid({"cli": "custom", "help_argv": ["--version"]}, "help_argv")
        # Exact whitespace and case matching required (no trailing spaces or wrong case)
        for argv in (["--help "], [" --help"], ["--HELP"], ["--VERSION"], ["-H"]):
            with self.subTest(exact_argv=argv):
                self.assert_invalid({"cli": "custom", "version_argv": argv}, "version_argv")
                self.assert_invalid({"cli": "custom", "help_argv": argv}, "help_argv")

    def test_writable_roots_reject_host_directories_absolute_paths_and_escape(self) -> None:
        host_dirs = (".codex", ".grok", ".cursor", ".claude", ".gemini", ".omp")
        roots = [f"{prefix}/{name}/cache" for prefix in ("$HOME", "shadow") for name in host_dirs] + [
            "/fixture/cache", "C:\\fixture\\cache", "../cache", "$PROBE_ROOT/../cache", "~/cache",
            "shadow\\.CODEX. \\cache",
        ]
        for root in roots:
            with self.subTest(root=root):
                self.assert_invalid({"cli": "custom", "isolation": {"writable_roots": [root]}}, "root")
        self.assertEqual(executor_manifest.validate_manifest_dict({
            "cli": "custom", "isolation": {"writable_roots": ["$PROBE_ROOT", "$PROBE_ROOT/cache"]},
        }), [])

    def test_discovery_rejects_malformed_source_schema(self) -> None:
        invalid_sources = (
            "sources", {}, [False], [{"kind": "remote"}],
            [{"kind": "cmd", "argv": []}], [{"kind": "cmd", "argv": "models"}],
            [{"kind": "cmd", "argv": ["models", 1]}], [{"kind": "file"}],
            [{"kind": "config", "path": 17}],
            [{"kind": "file", "path": "models.json", "cost": "paid"}],
            [{"kind": "config", "path": "settings.json", "role": "unknown"}],
            [{"kind": "file", "path": "models.json", "parser": []}],
            [{"kind": "file", "path": "models.json", "argv": ["models"]}],
            [{"kind": "cmd", "argv": ["models"], "path": "models.json"}],
        )
        for sources in invalid_sources:
            with self.subTest(sources=sources):
                self.assert_invalid({"cli": "custom", "discovery": {"sources": sources}}, "discovery")

    def test_discovery_cannot_execute_declared_forbidden_argv(self) -> None:
        for forbidden in ("--list-models", "list-models"):
            with self.subTest(forbidden=forbidden):
                self.assert_invalid({"cli": "omp", "discovery": {
                    "forbidden_argv": ["--list-models", "list-models"],
                    "sources": [{"kind": "cmd", "argv": [forbidden]}],
                }}, "discovery")

    def test_error_regexes_reject_malformed_patterns_and_types(self) -> None:
        excessive_repeat = "a{" + "9" * 4500 + "}"
        cases = ([], {"quota": "quota"}, {"quota": [1]}, {"quota": ["("]}, {"quota": [excessive_repeat]})
        for index, regexes in enumerate(cases):
            with self.subTest(index=index):
                self.assert_invalid({"cli": "custom", "error_regexes": regexes}, "error_regexes")

    def test_bad_override_diagnostics_are_isolated(self) -> None:
        (self.directory / "bad-json.json").write_text("{", encoding="utf-8")
        (self.directory / "bad-encoding.json").write_bytes(b"\xff")
        self.write_manifest("bad-object.json", ["not an object"])
        self.write_manifest("bad-regex.json", {
            "cli": "codex", "label": "Ignored", "error_regexes": {"quota": ["("]},
        })
        self.write_manifest("bad-schema.json", {"schema": {}})
        self.write_manifest("bad-update.json", {"cli": "grok", "argv": {"headless": ["upgrade"]}})
        self.write_manifest("valid.json", {"cli": "codex", "label": "Valid Codex Override"})
        self.write_manifest("z-invalid.json", {
            "cli": "codex", "isolation": {"writable_roots": ["/fixture/cache"]},
        })
        nested_array = "[" * 650 + "0" + "]" * 650
        (self.directory / "zz-too-deep.json").write_text(
            '{"cli":"codex","label":"Too Deep","effort_map":{"nested":' + nested_array + "}}",
            encoding="utf-8",
        )

        manifests = executor_manifest.load_executor_manifests(hflow_home=self.home)
        self.assertEqual(len(manifests), 6)
        self.assertEqual(manifests["codex"].label, "Valid Codex Override")
        self.assertEqual(manifests["codex"].source, "override:valid.json")
        self.assertEqual(manifests["grok"].source, "builtin")
        diagnostics = executor_manifest.load_executor_manifest_diagnostics(hflow_home=self.home)
        for filename, expected in {
            "bad-json.json": "expecting",
            "bad-encoding.json": "utf",
            "bad-object.json": "object",
            "bad-regex.json": "error_regexes.quota",
            "bad-schema.json": "schema",
            "bad-update.json": "upgrade",
            "z-invalid.json": "root",
        }.items():
            with self.subTest(filename=filename):
                self.assertTrue(
                    any(filename in message and expected in message.lower() for message in diagnostics),
                    diagnostics,
                )
        self.assertTrue(any(
            "zz-too-deep.json" in message and re.search(r"nest|depth|recurs", message, re.I)
            for message in diagnostics
        ), diagnostics)
        self.assertFalse(any(re.search(r"(?<![-\w])valid\.json\b", message) for message in diagnostics))

    def test_cursor_dialect_requires_both_standalone_flags(self) -> None:
        help_examples = (
            ("  --always-approve\n  --permission-mode=<mode>", "unified"),
            ("\x1b[1m--always-approve\x1b[0m, --permission-mode", "unified"),
            ("  --permission-mode <mode>", "legacy"),
            ("  --always-approve\n  --permission-mode-default", "legacy"),
            ("  --no-always-approve\n  --permission-mode", "legacy"),
            ("  --print --force --trust", "legacy"),
        )
        for help_text, dialect in help_examples:
            with self.subTest(help_text=help_text):
                self.assertEqual(
                    executor_manifest.detect_dialect("cursor", help_text, hflow_home=self.home), dialect,
                )

    def test_local_dialect_is_driven_by_manifest(self) -> None:
        self.write_manifest("custom.json", {"capability_probes": {"dialect_detectors": [
            {"name": "fixture", "all_flags": ["--details", "--format"]},
        ]}})
        options = {"hflow_home": self.home}
        self.assertEqual(executor_manifest.detect_dialect("custom", "--details, --format", **options), "fixture")
        self.assertEqual(executor_manifest.detect_dialect("custom", "--format", **options), "")
        self.assertEqual(executor_manifest.detect_dialect("claude", "--details, --format", **options), "")

    def test_effort_args_clamp_to_supported_levels(self) -> None:
        examples = (
            ("grok-cli", "xhigh", ("medium", "high"), ("--reasoning-effort", "high")),
            ("grok", "xhigh", (), ("--reasoning-effort", "xhigh")),
            ("agy", "low", ("medium", "high"), ("--effort", "medium")),
            ("claude-code", "high", ("low", "high"), ("--effort", "high")),
            ("claude", "medium", ("low", "high"), ("--effort", "low")),
            ("omp", "minimal", ("off", "minimal"), ("--thinking", "minimal")),
            ("cursor-agent", "high", (), ()),
            ("grok", "", (), ()),
            ("grok", "--upgrade", ("--upgrade",), ()),
        )
        for cli, effort, supported, expected in examples:
            with self.subTest(cli=cli, effort=effort, supported=supported):
                self.assertEqual(
                    executor_manifest.resolve_effort_args(cli, effort, supported, hflow_home=self.home),
                    expected,
                )

    def test_codex_requires_opt_in_for_deprecated_effort_args(self) -> None:
        self.assertEqual(executor_manifest.get_effort_flag("codex", hflow_home=self.home), "")
        self.assertEqual(executor_manifest.resolve_effort_args("codex", "high", hflow_home=self.home), ())
        self.assertEqual(
            executor_manifest.resolve_effort_args("codex", "high", allow_deprecated=True, hflow_home=self.home),
            ("-c", 'model_reasoning_effort="high"'),
        )


if __name__ == "__main__":
    unittest.main()
