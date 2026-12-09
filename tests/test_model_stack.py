"""Comprehensive unit tests for `hflow.model_stack` (stdlib-only, deterministic, isolated HFLOW_HOME)."""

from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from hflow.contracts import RunnerTelemetryStats
from hflow import model_stack as ms


SYNTHETIC_CURSOR_LEGACY = """\
Available models

auto - Auto (default)
composer-2.5 - Composer 2.5
claude-opus-5-5-low - Claude Opus 5.5 1M Low
claude-opus-5-5-medium - Claude Opus 5.5 1M
claude-opus-5-5-high - Claude Opus 5.5 1M High
claude-opus-5-5-high-fast - Claude Opus 5.5 1M High Fast
claude-opus-5-5-xhigh - Claude Opus 5.5 1M Extra High
claude-opus-5-high - Claude Opus 5 1M
claude-opus-5-thinking-high - Claude Opus 5 1M Thinking
claude-opus-4-8-thinking-high - Claude Opus 4.8 1M Thinking
claude-fable-5-thinking-high - Claude Fable 5 1M Thinking (NO ZDR)
claude-sonnet-5-5-low - Claude Sonnet 5.5  Low
claude-sonnet-5-5-high - Claude Sonnet 5.5  High
claude-sonnet-5-5-high-fast - Claude Sonnet 5.5  High Fast
claude-sonnet-5-thinking-high - Claude Sonnet 5 1M Thinking
grok-4.7-low - Grok 4.7  Low
grok-4.7-low-fast - Grok 4.7  Low Fast\u200b\u200b
grok-4.7-medium - Grok 4.7  Medium
grok-4.7-medium-fast - Grok 4.7  Medium Fast\u200b\u200b
grok-4.7-high - Grok 4.7  High
grok-4.7-high-fast - Grok 4.7  High Fast\u200b\u200b
grok-4.7-xhigh - Grok 4.7  Extra High
grok-4.7-xhigh-fast - Grok 4.7  Extra High Fast\u200b\u200b
cursor-grok-4.6-xhigh-fast - Grok 4.6 Extra High Fast
cursor-grok-4.5-high - Grok 4.5
glm-5.2-high - GLM 5.2
glm-5.2-max - GLM 5.2 Max

Tip: use --model <id> to switch models. Parameterized models accept overrides like --model 'claude-opus-5-5[effort=high]'.
"""

SYNTHETIC_CURSOR_UNIFIED = """\
You are logged in with gateway.example.

Default model: gateway/vendor/grok-4.7-build-fast@500k

Available models:
  - claude-opus-5-5-high
  - claude-sonnet-5-5-high
  - grok-4.7-xhigh-fast
  - grok-4.7-medium-fast
  - glm-5.2-high
  * gateway/vendor/grok-4.7-build-fast@500k (default)
"""

SYNTHETIC_GROK_OUTPUT = """\
You are logged in with grok.example.

Default model: gateway/vendor/grok-4.7-build-fast@500k

Available models:
  - grok-4.7
  - grok-4.7-build-fast
  - grok-4.6
  - gateway/vendor/grok-4.7@500k
  - gateway/vendor/auto-grok-4-7-500k
  - gateway/vendor/gpt-6.2-sol
  - gateway/vendor/claude-opus-5-5@1m
  - gateway/vendor/claude-fable-5.1@256k
"""

BLOCKED_GROK_MODELS = (
    "gateway/vendor/grok-4.7-build-fast@500k",
    "gateway/vendor/kimi-k2.5",
    "gateway/vendor/deepseek-v4",
    "gateway/vendor/claude-opus-5-5",
    "gateway/vendor/gpt-6.2-sol",
    "gateway/vendor/glm-5.3",
    "auto",
    "cursor/grok-4.7@500k",
    "gateway/group/grok-4.7@500k",
    "grok-4.7@256k",
)

SYNTHETIC_OMP_JSON = json.dumps(
    {
        "models": [
            {
                "provider": "huggingface",
                "kind": "chat",
                "id": "zai-org/GLM-4.5-Air",
                "selector": "huggingface/zai-org/GLM-4.5-Air",
                "name": "GLM-4.5-Air",
                "contextWindow": 131072,
                "reasoning": True,
                "thinking": ["low", "high"],
            },
            {
                "provider": "huggingface",
                "kind": "chat",
                "id": "zai-org/GLM-4.5V",
                "selector": "huggingface/zai-org/GLM-4.5V",
                "name": "GLM-4.5V",
                "contextWindow": 65536,
                "reasoning": True,
                "thinking": ["low", "high"],
            },
            {
                "provider": "huggingface",
                "kind": "chat",
                "id": "zai-org/GLM-5.2",
                "selector": "huggingface/zai-org/GLM-5.2",
                "name": "GLM-5.2",
                "contextWindow": 262144,
                "reasoning": True,
                "thinking": ["low", "high", "max"],
            },
            {
                "provider": "huggingface",
                "kind": "chat",
                "id": "zai-org/GLM-5.3",
                "selector": "huggingface/zai-org/GLM-5.3",
                "name": "GLM-5.3",
                "contextWindow": 1048576,
                "reasoning": True,
                "thinking": ["low", "high", "max"],
            },
            {
                "provider": "huggingface",
                "kind": "chat",
                "id": "zai-org/GLM-5.3-Flash",
                "selector": "huggingface/zai-org/GLM-5.3-Flash",
                "name": "GLM-5.3-Flash",
                "contextWindow": 1048576,
                "reasoning": True,
                "thinking": ["low", "high", "max"],
            },
            {
                "provider": "gateway",
                "kind": "chat",
                "id": "vendor/grok-4.7-build-fast@500k",
                "selector": "gateway/vendor/grok-4.7-build-fast@500k",
                "name": "Grok 4.7 Fast @ 500k",
                "contextWindow": 500000,
                "reasoning": True,
                "thinking": ["minimal", "low", "medium", "high", "xhigh"],
            },
            {
                "provider": "huggingface",
                "kind": "chat",
                "id": "deepseek-ai/DeepSeek-V3.2",
                "selector": "huggingface/deepseek-ai/DeepSeek-V3.2",
                "name": "DeepSeek V3.2",
                "contextWindow": 163840,
                "reasoning": True,
                "thinking": ["high", "max"],
            },
        ]
    }
)

SYNTHETIC_OMP_TEXT = """\
huggingface (3)
┌─────────────────────────────────┬─────────┬─────────┬──────────────┬────────┐
│ model                           │ context │ max-out │ thinking     │ images │
├─────────────────────────────────┼─────────┼─────────┼──────────────┼────────┤
│ zai-org/GLM-5.3                 │      1M │    131K │ low,high,max │ no     │
│ deepseek-ai/DeepSeek-V3-0324    │    164K │    164K │ -            │ no     │
│ deepseek-ai/DeepSeek-V3.2       │    164K │     66K │ high,max     │ no     │
└─────────────────────────────────┴─────────┴─────────┴──────────────┴────────┘
gateway (1)
┌─────────────────────────────────┬─────────┬─────────┬──────────────┬────────┐
│ vendor/grok-4.7-build-fast@500k │    500K │     64K │ high,xhigh   │ no     │
└─────────────────────────────────┴─────────┴─────────┴──────────────┴────────┘
"""

SYNTHETIC_AGY_TSV = """\
gemini-4-neon-high\tGemini 4 Neon (High)
gemini-4-neon-xhigh\tGemini 4 Neon (XHigh)
gemini-4-neon-medium\tGemini 4 Neon (Medium)
gemini-4-carbon-high\tGemini 4 Carbon (High)
gemini-4-hydrogen-xhigh\tGemini 4 Hydrogen (XHigh)
gemini-pro-orchestrator-neon\tOrchestrator (Neon)
claude-opus-5-5-high\tClaude Opus 5.5 (High)
"""


class FakeProc:
    def __init__(self, returncode: int = 0, stdout: str = "", stderr: str = ""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class ModelStackBaseTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory(prefix="hflow-model-stack-test-")
        self.tmp_path = Path(self._tmpdir.name)
        self._old_hflow_home = os.environ.get("HFLOW_HOME")
        os.environ["HFLOW_HOME"] = str(self.tmp_path / "hflow-home")

    def tearDown(self) -> None:
        if self._old_hflow_home is None:
            os.environ.pop("HFLOW_HOME", None)
        else:
            os.environ["HFLOW_HOME"] = self._old_hflow_home
        self._tmpdir.cleanup()

    def _build_full_catalog(self, cursor_text: str = SYNTHETIC_CURSOR_LEGACY, *, unified: bool = False) -> ms.CatalogSnapshot:
        c_models, c_def = ms.parse_cursor_models(cursor_text, unified=unified)
        g_models, g_def = ms.parse_grok_models(SYNTHETIC_GROK_OUTPUT)
        o_models, o_def = ms.parse_omp_models(SYNTHETIC_OMP_JSON)
        a_models, a_def = ms.parse_agy_models(SYNTHETIC_AGY_TSV, default_model="Gemini 4 Carbon (High)")
        codex_m = ms.parse_model_attributes("codex", "gpt-6.2-sol", effort="xhigh", is_default=True, source="config")
        claude_models = [
            ms.parse_model_attributes("claude", "claude-opus-5-5", is_default=True, source="config"),
            ms.parse_model_attributes("claude", "opus", source="alias"),
            ms.parse_model_attributes("claude", "sonnet", source="alias"),
            ms.parse_model_attributes("claude", "haiku", source="alias"),
        ]
        return ms.CatalogSnapshot(
            clis={
                "cursor-agent": ms.CliCatalogEntry(
                    binary="cursor-agent", version="2026.12.02", unified=unified, ok=True, default_model=c_def, models=c_models
                ),
                "grok": ms.CliCatalogEntry(
                    binary="grok", version="1.0.100", ok=True, default_model=g_def, models=g_models
                ),
                "omp": ms.CliCatalogEntry(
                    binary="omp", version="18.13.2", ok=True, default_model=o_def, models=o_models
                ),
                "agy": ms.CliCatalogEntry(
                    binary="agy", version="1.5.23", ok=True, default_model=a_def, models=a_models
                ),
                "codex": ms.CliCatalogEntry(
                    binary="codex", version="0.172.0", ok=True, default_model="gpt-6.2-sol", models=[codex_m]
                ),
                "claude": ms.CliCatalogEntry(
                    binary="claude", version="2.1.335", ok=True, default_model="claude-opus-5-5", models=claude_models
                ),
            }
        )


class TestModuleHygieneAndDataclasses(ModelStackBaseTestCase):
    def test_stdlib_and_contracts_only_no_circular_imports(self) -> None:
        src_path = Path(ms.__file__).resolve()
        tree = ast.parse(src_path.read_text(encoding="utf-8"))
        forbidden_internal = {"v1_driver", "resources", "ledger", "cli", "formations", "executor", "qa_closeout"}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.level >= 1:
                self.assertEqual(node.module, "contracts", f"Unexpected relative import: {node.module}")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for bad in forbidden_internal:
                        self.assertNotIn(bad, alias.name)

    def test_dataclass_serialization_round_trips(self) -> None:
        m = ms.parse_model_attributes(
            "cursor-agent",
            "claude-opus-5-5-high",
            display_name="Claude Opus 5.5 1M High\u200b",
        )
        self.assertEqual(ms.DiscoveredModel.from_dict(m.to_dict()), m)

        rule = ms.DEFAULT_SLOT_RULES["cursor-high"]
        self.assertEqual(ms.SlotRule.from_dict(rule.to_dict()), rule)
        overridden = ms.SlotRule.from_dict({"effort_preference": ["xhigh", "high"]}, base=rule)
        self.assertEqual(overridden.effort_preference, ("xhigh", "high"))
        self.assertEqual(overridden.family, "claude")

        resolved = ms.ResolvedSlot(
            slot="cursor-high",
            cli="cursor-agent",
            tier="high",
            model_id="claude-opus-5-5-high",
            effective_model="claude-opus-5-5-high",
            model_family="claude",
            quota_bucket="cursor",
            source="catalog",
            score=0.88,
            candidates_considered=5,
            runners_up=("claude-opus-5-5-xhigh",),
        )
        self.assertEqual(ms.ResolvedSlot.from_dict(resolved.to_dict()), resolved)

        snap = self._build_full_catalog()
        restored = ms.CatalogSnapshot.from_dict(snap.to_dict())
        self.assertEqual(set(restored.clis.keys()), set(snap.clis.keys()))
        self.assertEqual(len(restored.models_for("cursor-agent")), len(snap.models_for("cursor-agent")))
        self.assertEqual(restored.default_model_for("agy"), "gemini-4-carbon-high")


class TestFamilyVersionAndAttributes(ModelStackBaseTestCase):
    def test_detect_model_family_all_supported_and_boundaries(self) -> None:
        cases = {
            "claude-opus-5-5-high": "claude",
            "opus": "claude",
            "sonnet": "claude",
            "haiku": "claude",
            "claude-fable-5.1": "claude",
            "grok-4.7-build-fast@500k": "grok",
            "cursor-grok-4.6-xhigh-fast": "grok",
            "gemini-4-neon-xhigh": "gemini",
            "huggingface/zai-org/GLM-5.3": "glm",
            "gpt-6.2-sol": "openai",
            "gpt-5.3-codex-high": "openai",
            "o3-pro": "openai",
            "o4-mini": "openai",
            "o1": "openai",
            "deepseek-ai/DeepSeek-V3.2": "deepseek",
            "qwen3-235b-a22b": "qwen",
            "qwq-32b": "qwen",
            "kimi-k3": "kimi",
            "meta-llama-3.3-70b": "llama",
            "codestral-2501": "mistral",
            "devstral-small": "mistral",
            "magistral-medium": "mistral",
            "MiniMax-M2.5": "minimax",
            "muse-spark": "muse",
            "composer-2.5": "composer",
            # Leaf-first isolation (gateway/provider prefix must NOT misclassify leaf)
            "gateway/codex/claude-opus-5-5[effort=high]@1m": "claude",
            "gateway/openai/glm-5.3\u200b": "glm",
            "gateway/codex/mystery-model": "unknown",
            # Boundary guard: o12 / foo3 must NOT match openai o1/o3
            "o12-custom": "unknown",
            "foo3-bar": "unknown",
            "auto": "unknown",
            "default[]": "unknown",
        }
        for model_id, expected in cases.items():
            with self.subTest(model_id=model_id):
                self.assertEqual(ms.detect_model_family(model_id), expected)

    def test_extract_version_strict_ordering_and_formats(self) -> None:
        ordered_models = [
            ("gpt-6.5-sol", (6, 5, 0)),
            ("gateway/vendor/gpt-6.2-sol", (6, 2, 0)),
            ("gpt-5.6-sol-high", (5, 6, 0)),
            ("claude-opus-5-5-high", (5, 5, 0)),
            ("huggingface/zai-org/GLM-5.3", (5, 3, 0)),
            ("glm-5.2-high", (5, 2, 0)),
            ("claude-opus-5-thinking-high", (5, 0, 0)),
            ("claude-opus-4-8-thinking-high", (4, 8, 0)),
            ("gateway/vendor/grok-4.7-build-fast@500k", (4, 7, 0)),
            ("cursor-grok-4.5-high", (4, 5, 0)),
        ]
        versions = []
        for mid, expected in ordered_models:
            with self.subTest(model_id=mid):
                ver = ms.extract_version(mid)
                self.assertEqual(ver, expected)
                versions.append(ver)
        for idx in range(len(versions) - 1):
            self.assertGreater(versions[idx], versions[idx + 1])

        # Additional compact, date-stripped, param-stripped, and single-major cases
        self.assertEqual(ms.extract_version("deepseek-v41-flash"), (4, 1, 0))
        self.assertEqual(ms.extract_version("deepseek-ai/DeepSeek-V3-0324"), (3, 0, 0))
        self.assertEqual(ms.extract_version("deepseek-ai/DeepSeek-R1-0528"), (1, 0, 0))
        self.assertEqual(ms.extract_version("claude-opus-4-8-20260514"), (4, 8, 0))
        self.assertEqual(ms.extract_version("command-a-plus-05-2026-bf16"), (0, 0, 0))
        self.assertEqual(ms.extract_version("kimi-k3"), (3, 0, 0))
        self.assertEqual(ms.extract_version("qwen3-235b-a22b"), (3, 0, 0))
        self.assertEqual(ms.extract_version("gemini-4-neon-xhigh"), (4, 0, 0))
        self.assertEqual(ms.extract_version("gateway/vendor/auto-grok-4-7-500k"), (4, 7, 0))
        self.assertEqual(ms.extract_version("zai-org/GLM-4.5V"), (4, 5, 0))
        self.assertEqual(ms.extract_version("gpt-4o-2024-11-20"), (4, 0, 0))
        self.assertEqual(ms.extract_version("model-v5.3.2-preview"), (5, 3, 2))

    def test_parse_model_attributes_brackets_zdr_and_invisibles(self) -> None:
        m = ms.parse_model_attributes(
            "cursor-agent",
            "claude-opus-5-5[context=1m,effort=high,fast=false]",
            display_name="Claude Opus 5.5 (NO ZDR)\u200b\u200b",
        )
        self.assertEqual(m.family, "claude")
        self.assertEqual(m.subfamily, "opus")
        self.assertEqual(m.version, (5, 5, 0))
        self.assertEqual(m.effort, "high")
        self.assertFalse(m.fast)
        self.assertEqual(m.context_tokens, 1_000_000)
        self.assertTrue(m.no_zdr)
        self.assertNotIn("\u200b", m.display_name)

        g = ms.parse_model_attributes("grok", "gateway/vendor/grok-4.7-build-fast@500k")
        self.assertEqual(g.provider, "gateway/vendor")
        self.assertEqual(g.family, "grok")
        self.assertEqual(g.version, (4, 7, 0))
        self.assertTrue(g.fast)
        self.assertEqual(g.context_tokens, 500_000)


class TestParsersAndDiscovery(ModelStackBaseTestCase):
    def test_parse_cursor_models_legacy_and_unified(self) -> None:
        legacy_models, legacy_def = ms.parse_cursor_models(SYNTHETIC_CURSOR_LEGACY, unified=False)
        self.assertEqual(legacy_def, "auto")
        ids = {m.model_id for m in legacy_models}
        self.assertIn("claude-opus-5-5-high", ids)
        self.assertIn("grok-4.7-xhigh-fast", ids)
        self.assertNotIn("Tip:", ids)
        self.assertNotIn("Available", ids)

        grok_fast = next(m for m in legacy_models if m.model_id == "grok-4.7-xhigh-fast")
        self.assertNotIn("\u200b", grok_fast.display_name)
        self.assertEqual(grok_fast.effort, "xhigh")
        self.assertTrue(grok_fast.fast)

        fable = next(m for m in legacy_models if m.model_id == "claude-fable-5-thinking-high")
        self.assertTrue(fable.no_zdr)
        self.assertTrue(fable.thinking)
        self.assertEqual(fable.context_tokens, 1_000_000)

        uni_models, uni_def = ms.parse_cursor_models(SYNTHETIC_CURSOR_UNIFIED, unified=True)
        self.assertEqual(uni_def, "gateway/vendor/grok-4.7-build-fast@500k")
        default_entry = next(m for m in uni_models if m.model_id == uni_def)
        self.assertTrue(default_entry.is_default)
        self.assertEqual(default_entry.context_tokens, 500_000)

    def test_parse_grok_models(self) -> None:
        models, default_model = ms.parse_grok_models(SYNTHETIC_GROK_OUTPUT)
        self.assertEqual(default_model, "gateway/vendor/grok-4.7-build-fast@500k")
        by_id = {m.model_id: m for m in models}
        self.assertIn(default_model, by_id)
        self.assertTrue(by_id[default_model].is_default)
        self.assertEqual(by_id[default_model].context_tokens, 500_000)
        self.assertEqual(by_id["grok-4.7"].provider, "")
        self.assertEqual(by_id["gateway/vendor/claude-opus-5-5@1m"].context_tokens, 1_000_000)
        self.assertEqual(by_id["gateway/vendor/claude-opus-5-5@1m"].family, "claude")

    def test_parse_omp_models_json_and_text_fallback(self) -> None:
        j_models, _ = ms.parse_omp_models(SYNTHETIC_OMP_JSON)
        by_id = {m.model_id: m for m in j_models}
        glm53 = by_id["huggingface/zai-org/GLM-5.3"]
        self.assertEqual(glm53.family, "glm")
        self.assertEqual(glm53.version, (5, 3, 0))
        self.assertEqual(glm53.context_tokens, 1048576)
        self.assertTrue(glm53.thinking)
        self.assertEqual(by_id["huggingface/zai-org/GLM-4.5V"].subfamily, "vision")

        t_models, _ = ms.parse_omp_models(SYNTHETIC_OMP_TEXT)
        t_by_id = {m.model_id: m for m in t_models}
        self.assertIn("huggingface/zai-org/GLM-5.3", t_by_id)
        self.assertEqual(t_by_id["huggingface/zai-org/GLM-5.3"].context_tokens, 1_000_000)
        self.assertTrue(t_by_id["huggingface/zai-org/GLM-5.3"].thinking)
        self.assertFalse(t_by_id["huggingface/deepseek-ai/DeepSeek-V3-0324"].thinking)
        self.assertIn("gateway/vendor/grok-4.7-build-fast@500k", t_by_id)

    def test_parse_agy_models_reconciles_display_name_and_id_default(self) -> None:
        models, default_model = ms.parse_agy_models(
            "Fetching available models...\n" + SYNTHETIC_AGY_TSV,
            default_model="Gemini 4 Carbon (High)",
        )
        self.assertEqual(default_model, "gemini-4-carbon-high")
        self.assertEqual(len(models), 7)
        carbon = next(m for m in models if m.model_id == "gemini-4-carbon-high")
        self.assertTrue(carbon.is_default)
        self.assertEqual(carbon.subfamily, "carbon")
        self.assertEqual(carbon.effort, "high")

        _, default_by_id = ms.parse_agy_models(SYNTHETIC_AGY_TSV, default_model="gemini-4-neon-xhigh")
        self.assertEqual(default_by_id, "gemini-4-neon-xhigh")

    def test_discover_codex_config_toml_and_regex_fallback(self) -> None:
        codex_dir = self.tmp_path / "codex-home"
        codex_dir.mkdir()
        toml_text = (
            'model = "gpt-6.2-sol"\n'
            'model_reasoning_effort = "xhigh"\n'
            '\n'
            '[projects."/tmp/example"]\n'
            'model = "should-be-ignored"\n'
        )
        (codex_dir / "config.toml").write_text(toml_text, encoding="utf-8")

        models, default_model = ms.discover_codex_config(env={"CODEX_HOME": str(codex_dir)})
        self.assertEqual(default_model, "gpt-6.2-sol")
        self.assertEqual(len(models), 1)
        self.assertEqual(models[0].effort, "xhigh")
        self.assertEqual(models[0].family, "openai")
        self.assertEqual(models[0].version, (6, 2, 0))

        # Explicitly verify Python 3.10 regex fallback matches tomllib result and ignores subsections
        m_regex, e_regex = ms._parse_codex_toml(toml_text, force_regex=True)
        self.assertEqual((m_regex, e_regex), ("gpt-6.2-sol", "xhigh"))

    def test_discover_claude_config_model_env_and_aliases(self) -> None:
        settings_file = self.tmp_path / "claude-settings.json"
        settings_file.write_text(json.dumps({"env": {"ANTHROPIC_MODEL": "claude-opus-5-5"}}), encoding="utf-8")
        models, default_model = ms.discover_claude_config(settings_path=settings_file)
        self.assertEqual(default_model, "claude-opus-5-5")
        ids = [m.model_id for m in models]
        self.assertIn("claude-opus-5-5", ids)
        for alias in ms.CLAUDE_ROLLING_ALIASES:
            self.assertIn(alias, ids)

        # Missing settings file still returns rolling aliases without default
        missing_models, missing_def = ms.discover_claude_config(settings_path=self.tmp_path / "absent.json")
        self.assertEqual(missing_def, "")
        self.assertEqual([m.model_id for m in missing_models], list(ms.CLAUDE_ROLLING_ALIASES))

    def test_discover_all_clis_parallel_contracts_and_safety(self) -> None:
        codex_cfg = self.tmp_path / "codex.toml"
        codex_cfg.write_text('model = "gpt-6.2-sol"\nmodel_reasoning_effort = "high"\n', encoding="utf-8")
        claude_cfg = self.tmp_path / "claude.json"
        claude_cfg.write_text(json.dumps({"model": "opus"}), encoding="utf-8")
        agy_cfg = self.tmp_path / "agy.json"
        agy_cfg.write_text(json.dumps({"model": "Gemini 4 Carbon (High)"}), encoding="utf-8")

        invocations: list[tuple[list[str], float]] = []

        def fake_run(args, **kwargs):
            invocations.append((list(args), float(kwargs.get("timeout", 0))))
            exe = Path(args[0]).name
            rest = args[1:]
            if rest == ["--version"]:
                return FakeProc(0, f"{exe} 1.0.0\n")
            if exe == "cursor-agent" and rest == ["--help"]:
                return FakeProc(0, "Usage: cursor-agent --sandbox --trust --model\n")
            if exe == "cursor-agent" and rest == ["--list-models"]:
                return FakeProc(0, SYNTHETIC_CURSOR_LEGACY)
            if exe == "grok" and rest == ["--list-models"]:
                return FakeProc(0, SYNTHETIC_GROK_OUTPUT)
            if exe == "omp" and rest == ["models", "--json"]:
                return FakeProc(0, SYNTHETIC_OMP_JSON)
            if exe == "agy" and rest == ["models"]:
                return FakeProc(0, SYNTHETIC_AGY_TSV, "Fetching available models...\n")
            return FakeProc(1, "", f"unexpected: {args}")

        snap = ms.discover_all_clis(
            run_cmd=fake_run,
            which=lambda name: f"/mock/bin/{name}",
            codex_config_path=codex_cfg,
            claude_settings_path=claude_cfg,
            agy_settings_path=agy_cfg,
        )
        for cli in ms.SUPPORTED_CLIS:
            self.assertTrue(snap.clis[cli].ok, f"{cli} failed: {snap.clis[cli].error}")

        # Contract: omp must NEVER invoke --list-models or list-models
        omp_calls = [args for args, _ in invocations if Path(args[0]).name == "omp"]
        self.assertTrue(any(args[1:] == ["models", "--json"] for args in omp_calls))
        for args in omp_calls:
            self.assertNotIn("--list-models", args)
            self.assertNotIn("list-models", args)

        # Contract: agy models must use timeout >= 12s
        agy_calls = [(args, t) for args, t in invocations if Path(args[0]).name == "agy" and args[1:] == ["models"]]
        self.assertEqual(len(agy_calls), 1)
        self.assertGreaterEqual(agy_calls[0][1], 12.0)

    def test_discover_cli_handles_timeout_and_missing_binary(self) -> None:
        missing = ms.discover_cli("grok", which=lambda _: None)
        self.assertFalse(missing.ok)
        self.assertIn("not found", missing.error.lower())

        def timeout_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "agy 1.5.23")
            raise subprocess.TimeoutExpired(cmd=args, timeout=kwargs.get("timeout", 12))

        timed_out = ms.discover_cli("agy", run_cmd=timeout_run, which=lambda n: f"/mock/bin/{n}")
        self.assertFalse(timed_out.ok)
        self.assertIn("timed out", timed_out.error.lower())


class TestCatalogPersistenceAndTTL(ModelStackBaseTestCase):
    def test_missing_catalog_ignores_empty_and_disabled_executor_models(self) -> None:
        for config in (
            {},
            {"executors": {"sample": {"custom_models": []}}},
            {"executors": {"sample": {"enabled": False, "custom_models": ["sample-local"]}}},
        ):
            with self.subTest(config=config):
                stack = ms.ModelStack(config=config, catalog_file=self.tmp_path / "missing.json")
                self.assertIsNone(stack.catalog())

    def test_custom_models_supply_a_catalog_for_resolution_and_pin_validation(self) -> None:
        cfg_file = self.tmp_path / "config.json"
        cfg = {
            "executors": {
                "sample": {"bin": "sample-wrapper", "default_family": "openai", "custom_models": [
                    "gpt-lab", {"model_id": "gpt-secondary", "display_name": "Secondary"},
                ], "disabled_models": ["GPT-SECONDARY"]},
                "offline": {"enabled": False, "custom_models": ["gpt-offline"]},
            },
            "model_stack": {"slots": {"sample-slot": {"cli": "sample", "family": "openai"}}},
        }
        cfg_file.write_text(json.dumps(cfg), encoding="utf-8")
        catalog_file = cfg_file.with_name("model-catalog.json")
        stack = ms.ModelStack(config=cfg, catalog_file=catalog_file)
        catalog = stack.catalog()
        self.assertTrue(catalog.cli_entry("sample").ok)
        self.assertEqual(catalog.cli_entry("sample").binary, "sample-wrapper")
        self.assertIsNone(catalog.cli_entry("offline"))
        resolved = stack.resolve_slot("sample-slot")
        self.assertEqual((resolved.model_id, resolved.source), ("gpt-lab", "catalog"))
        self.assertFalse(catalog_file.exists())
        with self.assertRaisesRegex(ValueError, "not found"):
            ms.pin_slot("sample-slot", "gpt-secondary", config_path=cfg_file)
        self.assertEqual(ms.pin_slot("sample-slot", "gpt-lab", config_path=cfg_file)["warning"], "")

        discovered = ms.CatalogSnapshot(clis={"sample": ms.CliCatalogEntry(
            binary="sample-wrapper", ok=False, error="discovery unavailable",
            models=[ms.DiscoveredModel(cli="sample", model_id="GPT-LAB")],
        )})
        merged = ms.ModelStack(config=cfg, catalog=discovered).catalog().cli_entry("sample")
        self.assertTrue(merged.ok)
        self.assertEqual(len(merged.models), 1)
        self.assertFalse(discovered.cli_entry("sample").ok)

    def test_atomic_save_load_ttl_and_partial_refresh(self) -> None:
        snap = self._build_full_catalog()
        saved = ms.save_catalog(snap)
        self.assertEqual(saved, ms.catalog_path())
        self.assertTrue(saved.is_file())
        # Ensure no stray temp files remain
        self.assertEqual(list(saved.parent.glob("*.tmp")), [])

        loaded = ms.load_catalog(max_age_secs=3600)
        self.assertIsNotNone(loaded)
        assert loaded is not None
        self.assertEqual(loaded.default_model_for("codex"), "gpt-6.2-sol")

        # Expired TTL returns None
        future_now = time.time() + 99999
        self.assertIsNone(ms.load_catalog(max_age_secs=60, now=future_now))
        # No max_age_secs still returns persisted snapshot
        self.assertIsNotNone(ms.load_catalog(max_age_secs=None, now=future_now))

        # Partial refresh of only `grok` preserves other CLIs in saved catalog
        def fake_grok_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.1.0")
            return FakeProc(0, "Default model: grok-4.8\nAvailable models:\n  * grok-4.8 (default)\n")

        refreshed = ms.refresh_catalog(
            clis=["grok"],
            run_cmd=fake_grok_run,
            which=lambda n: f"/mock/bin/{n}",
        )
        self.assertEqual(refreshed.default_model_for("grok"), "grok-4.8")
        self.assertIn("cursor-agent", refreshed.clis)
        self.assertIn("omp", refreshed.clis)

        # Corrupt JSON fails safely to None
        saved.write_text("{corrupt json", encoding="utf-8")
        self.assertIsNone(ms.load_catalog())


class TestModelStackResolutionAndTelemetry(ModelStackBaseTestCase):
    def test_offline_fallback_without_catalog_preserves_backward_compat(self) -> None:
        stack = ms.ModelStack(config={}, env={})
        self.assertEqual(stack.resolve_slot("cursor-high").model_id, "claude-opus-5-5-high")
        self.assertEqual(stack.resolve_slot("cursor-high").source, "fallback")
        cursor_mid = stack.resolve_slot("cursor-mid")
        self.assertEqual((cursor_mid.model_id, cursor_mid.source), ("grok-4.7-xhigh", "fallback"))
        unified_mid = stack.resolve_slot("cursor-mid", unified_cursor=True)
        self.assertEqual((unified_mid.model_id, unified_mid.source), ("grok-4.7@500k", "fallback"))
        self.assertEqual(stack.resolve_slot("cursor-sonnet").model_id, "claude-sonnet-5-5-high")
        self.assertEqual(stack.resolve_slot("cursor-low").model_id, "grok-4.7-medium-fast")
        self.assertEqual(stack.resolve_slot("cursor-glm").model_id, "glm-5.2-high")
        self.assertEqual(stack.resolve_slot("omp").model_id, "grok-4.7")
        self.assertEqual(stack.resolve_slot("omp-glm").model_id, "zai-org/GLM-5.3")
        self.assertEqual(stack.resolve_slot("glm-5.3").slot, "omp-glm")
        self.assertEqual(stack.resolve_slot("glm-5.3").model_id, "zai-org/GLM-5.3")

        grok = stack.resolve_slot("grok")
        self.assertEqual(grok.model_id, "grok-4.7@500k")
        self.assertEqual(grok.effective_model, grok.model_id)
        self.assertEqual(grok.source, "fallback")

        # prefer_native slots omit --model (model_id == "")
        for native_slot in ("codex", "claude", "agy"):
            res = stack.resolve_slot(native_slot)
            self.assertEqual(res.model_id, "")
            self.assertEqual(res.source, "native")

    def test_live_catalog_resolution_for_all_builtin_slots(self) -> None:
        snap = self._build_full_catalog()
        stack = ms.ModelStack(catalog=snap, config={}, env={})

        self.assertEqual(stack.resolve_slot("cursor-high").model_id, "claude-opus-5-5-high")
        cursor_mid = stack.resolve_slot("cursor-mid")
        self.assertEqual((cursor_mid.model_id, cursor_mid.source), ("grok-4.7-xhigh", "catalog"))
        self.assertEqual(stack.resolve_slot("cursor-sonnet").model_id, "claude-sonnet-5-5-high")
        self.assertEqual(stack.resolve_slot("cursor-low").model_id, "grok-4.7-medium-fast")
        self.assertEqual(stack.resolve_slot("cursor-glm").model_id, "glm-5.2-high")
        self.assertEqual(stack.resolve_slot("omp-glm").model_id, "huggingface/zai-org/GLM-5.3")
        self.assertEqual(stack.resolve_slot("omp").model_id, "gateway/vendor/grok-4.7-build-fast@500k")

        grok = stack.resolve_slot("grok")
        self.assertEqual(grok.model_id, "gateway/vendor/grok-4.7@500k")
        self.assertEqual(grok.effective_model, grok.model_id)
        self.assertEqual(grok.source, "catalog")

        codex = stack.resolve_slot("codex")
        self.assertEqual(codex.model_id, "")
        self.assertEqual(codex.effective_model, "gpt-6.2-sol")
        self.assertEqual(codex.source, "native")

        agy = stack.resolve_slot("agy")
        self.assertEqual(agy.model_id, "")
        self.assertEqual(agy.effective_model, "gemini-4-carbon-high")

        # Audit tier drops cursor slots in unified mode (cursor loses readonly mode)
        audit_legacy = [r.slot for r in stack.resolve_all(tier="audit", unified_cursor=False)]
        audit_unified = [r.slot for r in stack.resolve_all(tier="audit", unified_cursor=True)]
        self.assertEqual(audit_legacy, ["cursor-mid", "codex", "claude", "agy", "cursor-high", "cursor-sonnet"])
        self.assertEqual(audit_unified, ["codex", "claude", "agy"])

    def test_unified_cursor_mid_prioritizes_base_quota_grok(self) -> None:
        for model_id in ("grok-4.7@500k", "gateway/vendor/grok-4.7@500k"):
            with self.subTest(model_id=model_id):
                cursor_text = SYNTHETIC_CURSOR_UNIFIED + f"  - {model_id}\n"
                snap = self._build_full_catalog(cursor_text=cursor_text, unified=True)
                stack = ms.ModelStack(catalog=snap, config={}, env={})

                mid = stack.resolve_all(tier="mid")
                self.assertEqual([r.slot for r in mid], ["cursor-mid", "grok", "agy", "cursor-sonnet"])
                self.assertEqual((mid[0].model_id, mid[0].source), (model_id, "catalog"))
                self.assertNotIn(model_id, mid[0].runners_up)
                self.assertEqual(stack.tiers()["audit"][0], "cursor-mid")
                self.assertEqual([r.slot for r in stack.resolve_all(tier="audit")], ["codex", "claude", "agy"])

    def test_agy_promoted_into_mid_and_high_intent_tiers(self) -> None:
        self.assertEqual(ms.INTENT_TIERS["mid"], ("cursor-mid", "grok", "agy", "cursor-sonnet"))
        self.assertIn("agy", ms.INTENT_TIERS["high"])
        self.assertIn("agy", ms.INTENT_TIERS["mid"])

        snap = self._build_full_catalog()
        stack = ms.ModelStack(catalog=snap, config={}, env={})
        self.assertEqual(stack.tiers()["mid"], ("cursor-mid", "grok", "agy", "cursor-sonnet"))
        mid_resolved = stack.resolve_all(tier="mid")
        self.assertEqual([r.slot for r in mid_resolved], ["cursor-mid", "grok", "agy", "cursor-sonnet"])
        agy_mid = next(r for r in mid_resolved if r.slot == "agy")
        self.assertEqual(agy_mid.cli, "agy")
        self.assertEqual(agy_mid.model_id, "")
        self.assertEqual(agy_mid.effective_model, "gemini-4-carbon-high")

    def test_unified_cursor_mid_keeps_health_and_provider_priority(self) -> None:
        model_id = "grok-4.7@500k"
        snap = self._build_full_catalog(
            cursor_text=SYNTHETIC_CURSOR_UNIFIED + f"  - {model_id}\n",
            unified=True,
        )
        stack = ms.ModelStack(catalog=snap, config={}, env={})
        degraded = ms.RunnerTelemetryStats(key=model_id, degraded=True)
        self.assertNotEqual(stack.resolve_slot("cursor-mid", telemetry={model_id: degraded}).model_id, model_id)

        config = {"model_stack": {"provider_priority": {"cursor-agent": ["gateway/vendor/"]}}}
        stack = ms.ModelStack(catalog=snap, config=config, env={})
        self.assertEqual(stack.resolve_slot("cursor-mid").model_id, "gateway/vendor/grok-4.7-build-fast@500k")

    def test_grok_catalog_filters_disallowed_models_and_defaults(self) -> None:
        allowed = "gateway/vendor/grok-4.7@500k"
        models = [ms.parse_model_attributes("grok", mid) for mid in (*BLOCKED_GROK_MODELS, allowed)]
        for default in (*BLOCKED_GROK_MODELS, allowed):
            with self.subTest(default=default):
                entry = ms.CliCatalogEntry(binary="grok", ok=True, default_model=default, models=models)
                snap = ms.CatalogSnapshot(clis={"grok": entry})
                stack = ms.ModelStack(catalog=snap, config={}, env={})
                filtered = stack.catalog().cli_entry("grok")
                self.assertEqual([model.model_id for model in filtered.models], [allowed])
                self.assertEqual(filtered.default_model, allowed if default == allowed else "")
                self.assertEqual(entry.default_model, default)
                self.assertEqual(len(entry.models), len(BLOCKED_GROK_MODELS) + 1)

    def test_grok_catalog_rejects_disallowed_custom_models(self) -> None:
        config = {"executors": {"grok": {"custom_models": list(BLOCKED_GROK_MODELS)}}}
        stack = ms.ModelStack(config=config, env={})
        entry = stack.catalog().cli_entry("grok")
        self.assertEqual(entry.models, [])
        self.assertFalse(entry.ok)

        config["executors"]["grok"]["custom_models"].append("grok-4.7@500k")
        grok = ms.ModelStack(config=config, env={}).resolve_slot("grok")
        self.assertEqual(grok.model_id, "grok-4.7@500k")
        self.assertEqual(grok.source, "catalog")

    def test_grok_rejects_disallowed_models_and_pins_even_in_strict_mode(self) -> None:
        snap = self._build_full_catalog()
        for model_id in BLOCKED_GROK_MODELS:
            for catalog in (snap, None):
                with self.subTest(model_id=model_id, catalog_available=catalog is not None):
                    cfg = {"model_stack": {"pins": {"grok": model_id}, "strict_pin": True}}
                    stack = ms.ModelStack(catalog=catalog, config=cfg, env={})
                    self.assertEqual(
                        stack.disabled_model_reason("grok-cli", model_id),
                        f"Grok CLI is restricted to grok-4.7@500k (xhigh); model '{model_id}' is not allowed",
                    )
                    self.assertEqual(stack.disabled_model_reason("omp", model_id), "")
                    grok = stack.resolve_slot("grok")
                    if catalog is None:
                        self.assertEqual(grok.model_id, "grok-4.7@500k")
                        self.assertEqual(grok.source, "fallback")
                    else:
                        self.assertEqual(grok.model_id, "gateway/vendor/grok-4.7@500k")
                        self.assertEqual(grok.source, "catalog")
                    self.assertFalse(grok.pinned)
                    self.assertIn("disallowed on Grok CLI", grok.warning)

        allowed = "gateway/vendor/grok-4.7@500k"
        cfg = {"model_stack": {"pins": {"grok": allowed}, "strict_pin": True}}
        stack = ms.ModelStack(catalog=snap, config=cfg, env={})
        self.assertEqual(stack.disabled_model_reason("grok", allowed), "")
        grok = stack.resolve_slot("grok")
        self.assertEqual(grok.model_id, allowed)
        self.assertEqual(grok.source, "pin")
        self.assertTrue(grok.pinned)

    def test_grok_custom_slots_cannot_use_native_default_or_disallowed_fallbacks(self) -> None:
        for fallback in ("", "gateway/vendor/deepseek-v4"):
            with self.subTest(fallback=fallback):
                cfg = {"model_stack": {"slots": {"custom-grok": {
                    "cli": "grok-cli", "family": "deepseek", "prefer_native": True, "fallback_model": fallback,
                }}}}
                grok = ms.ModelStack(config=cfg, env={}).resolve_slot("custom-grok")
                self.assertEqual(grok.model_id, "grok-4.7@500k")
                self.assertEqual(grok.model_family, "grok")
                self.assertEqual(grok.source, "fallback")

    def test_auto_upgrade_when_newer_flagship_arrives(self) -> None:
        before_snap = self._build_full_catalog()
        before_stack = ms.ModelStack(catalog=before_snap, config={}, env={})
        before_all = before_stack.resolve_all()

        upgraded_cursor = SYNTHETIC_CURSOR_LEGACY + "\nclaude-opus-6-thinking-high - Claude Opus 6 1M Thinking\n"
        after_snap = self._build_full_catalog(cursor_text=upgraded_cursor)
        after_stack = ms.ModelStack(catalog=after_snap, config={}, env={})
        after_all = after_stack.resolve_all()

        res = after_stack.resolve_slot("cursor-high")
        self.assertEqual(res.model_id, "claude-opus-6-thinking-high")
        self.assertEqual(res.source, "catalog")
        self.assertIn("claude-opus-5-5-high", res.runners_up)

        diffs = ms.diff_resolutions(before_all, after_all)
        self.assertEqual(len(diffs), 1)
        self.assertEqual(diffs[0]["slot"], "cursor-high")
        self.assertEqual(diffs[0]["old_model"], "claude-opus-5-5-high")
        self.assertEqual(diffs[0]["new_model"], "claude-opus-6-thinking-high")

    def test_auto_fallback_when_old_model_or_pin_retires(self) -> None:
        # Remove all claude-opus-5-5-* lines from catalog
        retired_lines = [
            ln for ln in SYNTHETIC_CURSOR_LEGACY.splitlines() if not ln.startswith("claude-opus-5-5-")
        ]
        snap = self._build_full_catalog(cursor_text="\n".join(retired_lines))

        # Default behavior (strict_pin=False): stale pin warns and falls back to claude-opus-5-thinking-high
        cfg = {"model_stack": {"pins": {"cursor-high": "claude-opus-5-5-high"}, "strict_pin": False}}
        stack = ms.ModelStack(catalog=snap, config=cfg, env={})
        res = stack.resolve_slot("cursor-high")
        self.assertEqual(res.model_id, "claude-opus-5-thinking-high")
        self.assertEqual(res.source, "catalog")
        self.assertFalse(res.pinned)
        self.assertIn("absent", res.warning.lower())

        # strict_pin=True preserves the missing pin and emits a warning
        strict_cfg = {"model_stack": {"pins": {"cursor-high": "claude-opus-5-5-high"}, "strict_pin": True}}
        strict_res = ms.ModelStack(catalog=snap, config=strict_cfg, env={}).resolve_slot("cursor-high")
        self.assertEqual(strict_res.model_id, "claude-opus-5-5-high")
        self.assertEqual(strict_res.source, "pin")
        self.assertTrue(strict_res.pinned)
        self.assertIn("strict_pin", strict_res.warning)

    def test_precedence_chain_explicit_env_pin_legacy_config_catalog(self) -> None:
        snap = self._build_full_catalog()
        cfg = {
            "cursor_models": {"cursor-high": "claude-opus-5-high"},
            "model_stack": {"pins": {"cursor-high": "claude-opus-5-thinking-high"}},
        }
        env = {"HFLOW_CURSOR_MODELS_JSON": json.dumps({"cursor-high": "claude-opus-4-8-thinking-high"})}

        # 1. Explicit cli:model beats everything
        explicit = ms.ModelStack(catalog=snap, config=cfg, env=env).resolve_slot("cursor:claude-sonnet-5-5-high")
        self.assertEqual(explicit.source, "explicit")
        self.assertEqual(explicit.model_id, "claude-sonnet-5-5-high")

        # 2. Legacy env beats model_stack.pins
        from_env = ms.ModelStack(catalog=snap, config=cfg, env=env).resolve_slot("cursor-high")
        self.assertEqual(from_env.source, "env")
        self.assertEqual(from_env.model_id, "claude-opus-4-8-thinking-high")

        # 3. model_stack.pins beats legacy config.json cursor_models
        from_pin = ms.ModelStack(catalog=snap, config=cfg, env={}).resolve_slot("cursor-high")
        self.assertEqual(from_pin.source, "pin")
        self.assertEqual(from_pin.model_id, "claude-opus-5-thinking-high")

        # 4. legacy config.json cursor_models beats live catalog rule engine
        legacy_only = {"cursor_models": {"cursor-high": "claude-opus-5-high"}}
        from_legacy = ms.ModelStack(catalog=snap, config=legacy_only, env={}).resolve_slot("cursor-high")
        self.assertEqual(from_legacy.source, "legacy_config")
        self.assertEqual(from_legacy.model_id, "claude-opus-5-high")

        # HFLOW_AGY_MODEL beats agy prefer_native
        agy_env = ms.ModelStack(catalog=snap, config={}, env={"HFLOW_AGY_MODEL": "gemini-4-neon-xhigh"}).resolve_slot("agy")
        self.assertEqual(agy_env.source, "env")
        self.assertEqual(agy_env.model_id, "gemini-4-neon-xhigh")

    def test_empirical_degradation_demotion_and_provider_priority(self) -> None:
        snap = self._build_full_catalog()
        stack = ms.ModelStack(catalog=snap, config={}, env={})

        degraded_telemetry = {
            "cursor-agent:claude-opus-5-5-high": RunnerTelemetryStats(
                key="cursor-agent:claude-opus-5-5-high",
                cli="cursor-agent",
                model_id="claude-opus-5-5-high",
                model_family="claude",
                total=6,
                ok_count=1,
                recent_failures=4,
                reliability=0.30,
                degraded=True,
                top_failure_domain="rate_limit",
            ),
            "cursor-agent:claude-opus-5-5-xhigh": RunnerTelemetryStats(
                key="cursor-agent:claude-opus-5-5-xhigh",
                cli="cursor-agent",
                model_id="claude-opus-5-5-xhigh",
                model_family="claude",
                total=8,
                ok_count=8,
                recent_failures=0,
                reliability=0.95,
                degraded=False,
            ),
        }
        # Degraded flagship demotes to next healthy model in lexicographic order (`effort_rank` > `fast_rank`)
        demoted = stack.resolve_slot("cursor-high", telemetry=degraded_telemetry)
        self.assertEqual(demoted.model_id, "claude-opus-5-5-high-fast")
        self.assertEqual(demoted.score, ms.DEFAULT_RELIABILITY_PRIOR)

        # When both high variants are degraded, resolution demotes cleanly to healthy `xhigh`
        both_degraded = dict(degraded_telemetry)
        both_degraded["cursor-agent:claude-opus-5-5-high-fast"] = RunnerTelemetryStats(
            key="cursor-agent:claude-opus-5-5-high-fast",
            cli="cursor-agent",
            model_id="claude-opus-5-5-high-fast",
            model_family="claude",
            total=5,
            ok_count=1,
            recent_failures=3,
            reliability=0.35,
            degraded=True,
            top_failure_domain="network",
        )
        demoted_to_xhigh = stack.resolve_slot("cursor-high", telemetry=both_degraded)
        self.assertEqual(demoted_to_xhigh.model_id, "claude-opus-5-5-xhigh")
        self.assertEqual(demoted_to_xhigh.score, 0.95)

        # Recovery restores flagship automatically
        recovered = {
            "cursor-agent:claude-opus-5-5-high": RunnerTelemetryStats(
                key="cursor-agent:claude-opus-5-5-high",
                cli="cursor-agent",
                model_id="claude-opus-5-5-high",
                model_family="claude",
                total=10,
                ok_count=9,
                recent_failures=0,
                reliability=0.91,
                degraded=False,
            ),
        }
        self.assertEqual(stack.resolve_slot("cursor-high", telemetry=recovered).model_id, "claude-opus-5-5-high")

        # Provider priority promotes preferred gateway prefix over bare model
        grok_rule = ms.SlotRule(
            slot="grok-test",
            cli="grok",
            tier="mid",
            family="grok",
            quota_bucket="xai-grok",
            include_patterns=("*grok*",),
            fast_preference="prefer",
            prefer_unprefixed=True,
        )
        grok_models = snap.models_for("grok")
        bare_first = ms.rank_candidates(grok_rule, grok_models)
        self.assertEqual(bare_first[0][1].model_id, "grok-4.7-build-fast")

        gw_first = ms.rank_candidates(grok_rule, grok_models, provider_priority=("gateway/vendor/",))
        self.assertTrue(gw_first[0][1].model_id.startswith("gateway/vendor/"))

    def test_reliability_tie_breaking_and_optimistic_prior(self) -> None:
        rule = ms.SlotRule(
            slot="tie-test",
            cli="omp",
            tier="low",
            family="glm",
            quota_bucket="zai-glm",
            include_patterns=("*glm*",),
            prefer_unprefixed=False,
        )
        models = [
            ms.parse_model_attributes("omp", "provider-a/glm-5.3"),
            ms.parse_model_attributes("omp", "provider-b/glm-5.3"),
        ]
        # Proven high reliability beats untested (0.75 prior)
        tel_proven_good = {
            "omp:provider-a/glm-5.3": RunnerTelemetryStats(
                key="omp:provider-a/glm-5.3", cli="omp", model_id="provider-a/glm-5.3", total=4, ok_count=4, reliability=0.92
            ),
            "omp:provider-b/glm-5.3": RunnerTelemetryStats(
                key="omp:provider-b/glm-5.3", cli="omp", model_id="provider-b/glm-5.3", total=2, ok_count=0, reliability=0.30
            ),
        }
        ranked = ms.rank_candidates(rule, models, telemetry=tel_proven_good)
        self.assertEqual(ranked[0][1].model_id, "provider-a/glm-5.3")

        # Untested / <3 samples uses 0.75 prior and beats proven mediocre (0.60)
        tel_mediocre = {
            "omp:provider-b/glm-5.3": RunnerTelemetryStats(
                key="omp:provider-b/glm-5.3", cli="omp", model_id="provider-b/glm-5.3", total=5, ok_count=3, reliability=0.60
            ),
            "omp:provider-a/glm-5.3": RunnerTelemetryStats(
                key="omp:provider-a/glm-5.3", cli="omp", model_id="provider-a/glm-5.3", total=1, ok_count=0, reliability=0.50
            ),
        }
        ranked2 = ms.rank_candidates(rule, models, telemetry=tel_mediocre)
        self.assertEqual(ranked2[0][1].model_id, "provider-a/glm-5.3")

    def test_custom_slot_and_unified_cursor_end_to_end(self) -> None:
        snap = self._build_full_catalog(cursor_text=SYNTHETIC_CURSOR_UNIFIED, unified=True)
        cfg = {
            "cursor_unified_models": {"cursor-low": "grok-4.7-medium-fast"},
            "model_stack": {
                "slots": {
                    "omp-deepseek": {
                        "cli": "omp",
                        "tier": "low",
                        "family": "deepseek",
                        "quota_bucket": "omp",
                        "include_patterns": ["*deepseek*"],
                        "fallback_model": "deepseek-ai/DeepSeek-V3",
                    }
                },
                "tiers": {"low": ["omp", "omp-glm", "omp-deepseek"]},
            },
        }
        stack = ms.ModelStack(catalog=snap, config=cfg, env={})
        ds = stack.resolve_slot("omp-deepseek")
        self.assertEqual(ds.model_id, "huggingface/deepseek-ai/DeepSeek-V3.2")
        self.assertEqual(ds.model_family, "deepseek")
        self.assertEqual(ds.source, "catalog")

        # Unified cursor inferred from catalog -> reads cursor_unified_models
        clow = stack.resolve_slot("cursor-low")
        self.assertEqual(clow.source, "legacy_config")
        self.assertEqual(clow.model_id, "grok-4.7-medium-fast")

        # Custom tier order respected
        low_slots = [r.slot for r in stack.resolve_all(tier="low")]
        self.assertEqual(low_slots, ["omp", "omp-glm", "omp-deepseek"])

    def test_omp_fallback_to_text_table_when_json_fails(self) -> None:
        calls: list[list[str]] = []

        def fake_run(args, **kwargs):
            calls.append(list(args))
            rest = args[1:]
            if rest == ["--version"]:
                return FakeProc(0, "omp/18.13.2")
            if rest == ["models", "--json"]:
                return FakeProc(1, "", "json unavailable")
            if rest == ["models"]:
                return FakeProc(0, SYNTHETIC_OMP_TEXT)
            return FakeProc(2, "", "unexpected")

        entry = ms.discover_cli("omp", run_cmd=fake_run, which=lambda n: f"/mock/bin/{n}")
        self.assertTrue(entry.ok)
        self.assertTrue(any(m.model_id == "huggingface/zai-org/GLM-5.3" for m in entry.models))
        for args in calls:
            self.assertNotIn("--list-models", args)
            self.assertNotIn("list-models", args)


class TestPinUnpinAndFormatting(ModelStackBaseTestCase):
    def test_pin_and_unpin_atomic_config_updates_and_policy_guards(self) -> None:
        snap = self._build_full_catalog()
        cfg_file = ms.user_config_path()
        cfg_file.parent.mkdir(parents=True, exist_ok=True)
        cfg_file.write_text(json.dumps({"git_hub_host": "example-host", "default_max_concurrent": 8}), encoding="utf-8")

        # Blocked auto / composer rejected without force
        with self.assertRaises(ValueError):
            ms.pin_slot("cursor-mid", "auto", catalog=snap)
        with self.assertRaises(ValueError):
            ms.pin_slot("cursor-mid", "composer-2.5", catalog=snap)

        # Absent model rejected without force, allowed with force + warning
        with self.assertRaises(ValueError):
            ms.pin_slot("cursor-high", "claude-opus-99-high", catalog=snap)
        forced = ms.pin_slot("cursor-high", "claude-opus-99-high", force=True, catalog=snap)
        self.assertIn("not found", forced["warning"].lower())

        # Valid pin preserves unrelated keys in config.json
        res = ms.pin_slot("cursor-high", "claude-opus-5-thinking-high", catalog=snap)
        self.assertEqual(res["slot"], "cursor-high")
        self.assertEqual(res["previous"], "claude-opus-99-high")
        saved_cfg = json.loads(cfg_file.read_text(encoding="utf-8"))
        self.assertEqual(saved_cfg["git_hub_host"], "example-host")
        self.assertEqual(saved_cfg["default_max_concurrent"], 8)
        self.assertEqual(saved_cfg["model_stack"]["pins"]["cursor-high"], "claude-opus-5-thinking-high")

        # Alias `glm-5.3` maps to canonical `omp-glm` and accepts short `zai-org/GLM-5.3` selector
        glm_pin = ms.pin_slot("glm-5.3", "zai-org/GLM-5.3", catalog=snap)
        self.assertEqual(glm_pin["slot"], "omp-glm")
        self.assertEqual(glm_pin["warning"], "")

        # Unpin removes pin cleanly
        unpinned = ms.unpin_slot("cursor-high")
        self.assertTrue(unpinned["was_pinned"])
        self.assertEqual(unpinned["removed"], "claude-opus-5-thinking-high")
        self.assertFalse(ms.unpin_slot("cursor-high")["was_pinned"])

    def test_tables_listing_and_diagnostics(self) -> None:
        snap = self._build_full_catalog()
        stack = ms.ModelStack(catalog=snap, config={}, env={})
        resolved = stack.resolve_all()

        stats = {
            "cursor-agent:claude-opus-5-5-high": RunnerTelemetryStats(
                key="cursor-agent:claude-opus-5-5-high",
                cli="cursor-agent",
                model_id="claude-opus-5-5-high",
                model_family="claude",
                total=10,
                ok_count=9,
                verify_total=10,
                verify_pass_count=9,
                avg_duration_secs=42.5,
                reliability=0.89,
                degraded=False,
            ),
            "cursor-agent:grok-4.7-medium-fast": RunnerTelemetryStats(
                key="cursor-agent:grok-4.7-medium-fast",
                cli="cursor-agent",
                model_id="grok-4.7-medium-fast",
                model_family="grok",
                total=6,
                ok_count=1,
                recent_failures=4,
                avg_duration_secs=15.0,
                reliability=0.31,
                degraded=True,
                top_failure_domain="network",
            ),
        }

        slots_tbl = ms.format_slots_table(resolved, telemetry=stats, verbose=True, catalog=snap)
        self.assertIn("SLOT", slots_tbl)
        self.assertIn("RESOLVED MODEL", slots_tbl)
        self.assertIn("claude-opus-5-5-high", slots_tbl)
        self.assertIn("runners_up=", slots_tbl)
        self.assertIn("[DEGRADED]", slots_tbl)

        stats_tbl = ms.format_stats_table(stats, group_by="model")
        self.assertIn("DEGRADED", stats_tbl)
        self.assertIn("network", stats_tbl)
        self.assertIn("no telemetry", ms.format_stats_table({}))

        filtered = ms.list_catalog_models(snap, cli="omp", family="glm", filter_kw="5.3")
        self.assertEqual({m.model_id for m in filtered}, {"huggingface/zai-org/GLM-5.3", "huggingface/zai-org/GLM-5.3-Flash"})
        self.assertIn("GLM-5.3", ms.format_catalog_table(filtered))

        diag = ms.diagnose_stack(stack, telemetry=stats)
        self.assertTrue(diag["heterogeneous_race_ready"])
        self.assertTrue(diag["heterogeneous_audit_ready"])
        self.assertIn("cursor-agent:grok-4.7-medium-fast", diag["degraded_models"])
        self.assertTrue(
            any(
                a["slot"] == "cursor-low"
                and a["from"] == "grok-4.7-medium-fast"
                and a["to"] == "grok-4.7-medium"
                for a in diag["adapted_slots"]
            )
        )

        # Slot-level degraded telemetry surfaces in degraded_slots as well
        slot_degraded_stats = dict(stats)
        slot_degraded_stats["cursor-low"] = RunnerTelemetryStats(
            key="cursor-low",
            cli="cursor-agent",
            model_id="grok-4.7-medium",
            model_family="grok",
            total=6,
            ok_count=1,
            recent_failures=4,
            reliability=0.30,
            degraded=True,
            top_failure_domain="network",
        )
        diag2 = ms.diagnose_stack(stack, telemetry=slot_degraded_stats)
        self.assertIn("cursor-low", diag2["degraded_slots"])

    def test_global_exclude_patterns_clear_matching_catalog_default_model(self) -> None:
        default_model = "gateway/vendor/grok-4.7@500k"
        snap = ms.CatalogSnapshot(clis={
            "grok": ms.CliCatalogEntry(
                binary="grok",
                ok=True,
                default_model=default_model,
                models=[
                    ms.parse_model_attributes("grok", default_model, is_default=True),
                    ms.parse_model_attributes("grok", "grok-4.7@500k"),
                ],
            )
        })
        stack = ms.ModelStack(
            catalog=snap,
            config={"model_stack": {"global_exclude_patterns": ["gateway/vendor/*"]}},
        )
        cat = stack.catalog()
        self.assertIsNotNone(cat)
        self.assertEqual(cat.cli_entry("grok").default_model, "")
        self.assertEqual(stack.resolve_slot("grok").model_id, "grok-4.7@500k")


if __name__ == "__main__":
    unittest.main()
