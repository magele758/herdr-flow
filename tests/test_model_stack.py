"""Comprehensive unit tests for `hflow.model_stack` (stdlib-only, deterministic, isolated HFLOW_HOME)."""

from __future__ import annotations

import ast
from dataclasses import replace
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from hflow import adapt_hooks, executor_manifest, qa_closeout
from hflow import model_stack as ms
from hflow.contracts import EventEmitter, ExecutionSpec, QaPolicy, RunnerTelemetryStats
from hflow.resources import ResourceManager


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
        allowed_internal = {"adapt_hooks", "contracts", "executor_manifest", "shadow_sandbox"}
        local_modules = {path.stem for path in src_path.parent.glob("*.py")}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.level or node.module == "hflow"):
                modules = [node.module] if node.module and node.module != "hflow" else [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                modules = [module.removeprefix("hflow.")] if module.startswith("hflow.") or module in local_modules else []
            elif isinstance(node, ast.Import):
                modules = [a.name.removeprefix("hflow.") for a in node.names
                           if a.name.startswith("hflow.") or a.name in local_modules]
            else:
                continue
            for module in modules:
                self.assertIn(module, allowed_internal, f"Unexpected internal import: {module}")

                if module in {"adapt_hooks", "shadow_sandbox"}:
                    self.assertNotIn(node, tree.body, f"Import {module} lazily to avoid a cycle")

        manifest_path = Path(executor_manifest.__file__)
        for node in ast.walk(ast.parse(manifest_path.read_text(encoding="utf-8"))):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                modules = [alias.name for alias in node.names]
                if isinstance(node, ast.ImportFrom) and node.module:
                    modules.append(node.module)
                self.assertFalse(any("model_stack" in name.split(".") for name in modules))

    def test_executor_defaults_and_dynamic_supported_clis_use_manifest(self) -> None:
        home = self.tmp_path / "hflow-home"
        executors_dir = home / "executors"
        executors_dir.mkdir(parents=True)
        extra = executors_dir / "fixture.json"
        extra.write_text(json.dumps({
            "cli": "fixture",
            "bin": "fixture-cli",
            "default_family": "openai",
            "quota_bucket": "fixture",
            "argv": {"model_flag": "--fixture-model", "headless": ["--print"]},
        }), encoding="utf-8")
        manifests = executor_manifest.load_executor_manifests(hflow_home=home)
        self.assertEqual(set(ms.SUPPORTED_CLIS), {"cursor-agent", "grok", "omp", "agy", "codex", "claude"})
        self.assertEqual(ms.supported_clis(hflow_home=home), (*ms.SUPPORTED_CLIS, "fixture"))
        for cli in ms.SUPPORTED_CLIS:
            with self.subTest(cli=cli):
                self.assertEqual(ms._EXECUTOR_DEFAULTS[cli], executor_manifest.manifest_to_executor_default(manifests[cli]))
        meta = ms.executor_metadata(hflow_home=home)["fixture"]
        self.assertEqual((meta["bin"], meta["model_flag"], meta["headless_args"]),
                         ("fixture-cli", "--fixture-model", ["--print"]))
        self.assertFalse(meta["builtin"])
        extra.unlink()
        self.assertEqual(ms.supported_clis(hflow_home=home), ms.SUPPORTED_CLIS)

    def test_catalog_loads_v1_and_round_trips_v2_model_metadata(self) -> None:
        path = self.tmp_path / "catalog.json"
        path.write_text(json.dumps({
            "schema_version": 1,
            "clis": {"codex": {"ok": True, "default_model": "gpt-5.2", "models": [{
                "model_id": "gpt-5.2", "family": "openai", "version": [5, 2, 0], "context_tokens": 256_000,
            }]}},
        }), encoding="utf-8")
        v1 = ms.load_catalog(path=path)
        self.assertEqual(v1.schema_version, 1)
        self.assertEqual(v1.default_model_for("codex"), "gpt-5.2")
        model = v1.models_for("codex")[0]
        self.assertEqual(model, ms.DiscoveredModel(
            cli="codex", model_id="gpt-5.2", family="openai", version=(5, 2, 0), context_tokens=256_000,
        ))

        upgraded = ms.parse_model_attributes(
            "codex", "gpt-5.2", context_tokens=256_000, max_context_tokens=512_000,
            supported_efforts=("medium", "max"), default_effort="medium", modalities=("text", "image"),
            visibility="hide", priority=0, upgrade_to="gpt-5.3", retirement_at="2030-01-10T00:00:00Z",
        )
        v2 = ms.CatalogSnapshot(clis={"codex": ms.CliCatalogEntry(binary="codex", ok=True, models=[upgraded])})
        ms.save_catalog(v2, path=path)
        raw = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(raw["schema_version"], 2)
        self.assertEqual(raw["clis"]["codex"]["models"][0]["supported_efforts"], ["medium", "max"])
        self.assertEqual(ms.load_catalog(path=path), v2)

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
            "huggingface/google/gemma-3-27b": "gemma",
            "huggingface/microsoft/Phi-4": "phi",
            "openrouter/nvidia/nemotron-3-super": "nemotron",
            "openrouter/xiaomi/mimo-v2-pro": "mimo",
            "huggingface/tencent/Hunyuan-A13B": "hunyuan",
            "openrouter/stepfun/step-3.5-flash": "step",
            "openrouter/cohere/command-a-plus": "command",
            "huggingface/ibm/granite-4.0": "granite",
            "openrouter/nousresearch/hermes-4": "hermes",
            "openrouter/inclusionai/ling-1t": "ling",
            "huggingface/liquid/LFM2-24B": "lfm",
            "gateway-a/inkling-2": "inkling",
            "gateway-a/stepwise-3": "unknown",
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
        self.assertEqual(ms.extract_version("glm-5p3-max"), (5, 3, 0))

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

    def test_context_markers_and_literal_include_patterns(self) -> None:
        m1 = ms.parse_model_attributes("omp", "gateway-a/glm-5p3-max[1M]")
        m2 = ms.parse_model_attributes("omp", "openrouter/glm-5p3-max[500k]")
        self.assertEqual((m1.context_tokens, m2.context_tokens), (1_000_000, 500_000))
        from_metadata = ms.parse_model_attributes("omp", "glm-5p3-max", context_window="700k")
        self.assertEqual(from_metadata.context_tokens, 700_000)
        for pattern in (m1.model_id, "GLM-5P3-MAX[1M]"):
            with self.subTest(pattern=pattern):
                rule = ms.SlotRule.from_dict({"slot": "fixture", "cli": "omp", "family": "glm", "include_patterns": [pattern]})
                self.assertEqual([model for _, model in ms.rank_candidates(rule, [m1, m2])], [m1])

    def test_effort_leaves_and_default_preference(self) -> None:
        efforts = ("medium", "persistent", "max", "ultra")
        models = [ms.parse_model_attributes("omp", f"glm-5p3-{effort}") for effort in efforts]
        self.assertEqual([model.effort for model in models], list(efforts))
        for rule in (
            ms.SlotRule(slot="fixture", cli="omp", tier="mid", family="glm", quota_bucket="omp"),
            ms.SlotRule.from_dict({"slot": "fixture", "cli": "omp", "family": "glm"}),
        ):
            ranked_efforts = [model.effort for _, model in ms.rank_candidates(rule, models)]
            self.assertEqual(ranked_efforts, ["ultra", "max", "persistent", "medium"])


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

    def test_parse_omp_model_reads_compact_context_window(self) -> None:
        payload = [{"selector": "openrouter/glm-5p3-max", "context_window": "500k"}]
        models, _ = ms.parse_omp_models(json.dumps(payload))
        self.assertEqual([m.context_tokens for m in models], [500_000])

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

    def test_parse_agy_models_accepts_mixed_delimiters_and_bare_ids(self) -> None:
        rows = [
            "Model\tName", "Available models:", "-----",
            "gemini-4-neon-high\tGemini Neon (High)",
            "gemini-4-carbon-high  Gemini Carbon (High)",
            "gemini-4-neon-ultra Gemini Neon  (Ultra)",
            "gemini-4-hydrogen-xhigh",
            "sol",
            "Tip: use --model to switch models",
        ]
        models, default = ms.parse_agy_models("\n".join(rows), default_model="Gemini Neon (Ultra)")
        self.assertEqual([(model.model_id, model.display_name) for model in models], [
            ("gemini-4-neon-high", "Gemini Neon (High)"),
            ("gemini-4-carbon-high", "Gemini Carbon (High)"),
            ("gemini-4-neon-ultra", "Gemini Neon (Ultra)"),
            ("gemini-4-hydrogen-xhigh", ""),
            ("sol", ""),
        ])
        self.assertEqual(default, "gemini-4-neon-ultra")
        self.assertEqual([model.model_id for model in models if model.is_default], [default])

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

    def test_codex_discovery_merges_version_config_and_read_only_cache(self) -> None:
        codex_dir = self.tmp_path / "codex"
        codex_dir.mkdir()
        config_path = codex_dir / "config.toml"
        cache_path = codex_dir / "models_cache.json"
        config_contents = 'model = "gpt-5.3-alt"\nmodel_reasoning_effort = "max"\n'
        cache_contents = json.dumps({"models": [
            {
                "slug": "gpt-5.3-alt", "display_name": "Alternate", "visibility": "list", "priority": 4,
                "context_window": 256_000, "max_context_window": 400_000, "default_reasoning_level": "medium",
                "supported_reasoning_levels": [{"effort": "medium"}, {"effort": "max"}],
                "input_modalities": ["text", "image"], "model_messages": {"template": "fixture prose"},
            },
            {"slug": "gpt-5.3", "priority": 0, "default_reasoning_level": "max", "context_window": 128_000},
            {"slug": "gpt-6.0", "priority": 0, "visibility": "hide",
             "upgrade": {"model": "gpt-6.1", "retirement_at": "2030-01-10T00:00:00Z"}},
        ]})
        config_path.write_text(config_contents, encoding="utf-8")
        cache_path.write_text(cache_contents, encoding="utf-8")
        env = {"CODEX_HOME": str(codex_dir)}
        calls = []

        def version_only(args, **kwargs):
            calls.append((args, kwargs.get("stdin")))
            return FakeProc(stdout="codex 1.0.0\n")

        entry = ms.discover_cli("codex", run_cmd=version_only, which=lambda name: name, env=env)
        self.assertEqual(calls, [(["codex", "--version"], subprocess.DEVNULL)])
        self.assertEqual((entry.ok, entry.version, entry.default_model), (True, "codex 1.0.0", "gpt-5.3-alt"))
        by_id = {model.model_id: model for model in entry.models}
        self.assertEqual(set(by_id), {"gpt-5.3", "gpt-5.3-alt", "gpt-6.0"})
        alt = by_id["gpt-5.3-alt"]
        self.assertTrue(alt.is_default)
        self.assertEqual((alt.effort, alt.default_effort, alt.supported_efforts), ("max", "medium", ("medium", "max")))
        self.assertEqual((alt.context_tokens, alt.max_context_tokens, alt.modalities), (256_000, 400_000, ("text", "image")))
        hidden = by_id["gpt-6.0"]
        self.assertEqual((hidden.visibility, hidden.upgrade_to, hidden.retirement_at),
                         ("hide", "gpt-6.1", "2030-01-10T00:00:00Z"))
        serialized = json.dumps(entry.to_dict())
        self.assertNotIn("model_messages", serialized)
        self.assertNotIn("fixture prose", serialized)
        self.assertEqual(config_path.read_text(encoding="utf-8"), config_contents)
        self.assertEqual(cache_path.read_text(encoding="utf-8"), cache_contents)

        rule = ms.SlotRule.from_dict({"slot": "fixture", "cli": "codex", "family": "openai"})
        self.assertEqual([m.model_id for _, m in ms.rank_candidates(rule, entry.models)], ["gpt-5.3", "gpt-5.3-alt"])
        self.assertEqual(ms.rank_candidates(rule, entry.models, include_hidden=True)[0][1].model_id, hidden.model_id)

        config_path.write_text('model = "gpt-5.4"\n', encoding="utf-8")
        models, default = ms.discover_codex_config(env=env)
        self.assertEqual(default, "gpt-5.4")
        self.assertEqual({m.model_id for m in models}, {*by_id, default})
        self.assertEqual({m.model_id for m in ms.discover_codex_models_cache(env=env)}, set(by_id))
        cache_path.write_text("{malformed cache", encoding="utf-8")
        models, default = ms.discover_codex_config(env=env)
        self.assertEqual((default, [m.model_id for m in models]), ("gpt-5.4", ["gpt-5.4"]))

    def test_discover_claude_config_model_env_and_aliases(self) -> None:
        settings_file = self.tmp_path / "claude-settings.json"
        settings_file.write_text(json.dumps({"env": {"ANTHROPIC_MODEL": "claude-opus-5-5"}}), encoding="utf-8")
        models, default_model = ms.discover_claude_config(settings_path=settings_file, env={})
        self.assertEqual(default_model, "claude-opus-5-5")
        ids = [m.model_id for m in models]
        self.assertIn("claude-opus-5-5", ids)
        for alias in ms.CLAUDE_ROLLING_ALIASES:
            self.assertIn(alias, ids)

        # Missing settings file still returns rolling aliases without default
        missing_models, missing_def = ms.discover_claude_config(settings_path=self.tmp_path / "absent.json", env={})
        self.assertEqual(missing_def, "")
        self.assertEqual([m.model_id for m in missing_models], list(ms.CLAUDE_ROLLING_ALIASES))
        self.assertEqual({m.family for m in missing_models}, {"claude"})

    def test_claude_discovery_merges_config_env_recent_sessions_and_stats_read_only(self) -> None:
        claude_dir = self.tmp_path / "claude"
        projects = claude_dir / "projects" / "project-a"
        projects.mkdir(parents=True)
        fixtures = {
            claude_dir / "settings.json": json.dumps({
                "model": "sonnet",
                "env": {
                    "ANTHROPIC_MODEL": "haiku",
                    "ANTHROPIC_DEFAULT_OPUS_MODEL": "gateway-a/glm-5p3-max[1M]",
                    "ANTHROPIC_DEFAULT_HAIKU_MODEL": "claude-haiku-4-5",
                    "ANTHROPIC_REASONING_MODEL": "gateway-a/grok-5@500k",
                },
            }),
            claude_dir / "settings.local.json": json.dumps({
                "model": "fable",
                "env": {
                    "ANTHROPIC_DEFAULT_SONNET_MODEL": "openrouter/qwen3-max",
                    "ANTHROPIC_DEFAULT_FABLE_MODEL": "openrouter/deepseek-v4",
                    "ANTHROPIC_SMALL_FAST_MODEL": "gateway-a/gemini-4-flash",
                },
            }),
            claude_dir / "stats-cache.json": json.dumps({
                "modelUsage": {"gateway-a/glm-5.2": {"inputTokens": 1}},
                "dailyModelTokens": [{"tokensByModel": {"openrouter/glm-5.1": 1}}],
            }),
            projects / "oldest.jsonl": '{"message":{"model":"claude-opus-4-5"}}\n',
            projects / "recent.jsonl": '{"message":{"model":"claude-opus-5-5"}}\n{malformed line\n',
            projects / "latest.jsonl": '{"message":{"model":"openrouter/glm-5.4"}}\n',
        }
        for index, (path, contents) in enumerate(fixtures.items()):
            path.write_text(contents, encoding="utf-8")
            os.utime(path, ns=(index * 1_000_000_000, index * 1_000_000_000))
        env = {
            "CLAUDE_CONFIG_DIR": str(claude_dir),
            "ANTHROPIC_BASE_URL": "https://anthropic.com.gateway-a.example",
            "ANTHROPIC_MODEL": "opus",
            "CLAUDE_CODE_SUBAGENT_MODEL": "openrouter/gpt-5.3",
        }
        models, default = ms.discover_claude_config(env=env)
        self.assertEqual(default, "opus")
        by_id = {m.model_id: m for m in models}
        self.assertEqual([m.model_id for m in models if m.is_default], ["opus"])
        self.assertEqual({alias: by_id[alias].family for alias in ms.CLAUDE_ROLLING_ALIASES},
                         {"opus": "glm", "sonnet": "qwen", "haiku": "claude", "fable": "deepseek"})
        self.assertEqual((by_id["opus"].version, by_id["opus"].context_tokens), ((5, 3, 0), 1_000_000))
        expected_sources = {
            "gateway-a/glm-5p3-max[1M]": "config",
            "gateway-a/grok-5@500k": "config",
            "gateway-a/gemini-4-flash": "config",
            "openrouter/gpt-5.3": "config",
            "claude-opus-5-5": "session_log",
            "openrouter/glm-5.4": "session_log",
            "gateway-a/glm-5.2": "stats_cache",
            "openrouter/glm-5.1": "stats_cache",
        }
        self.assertEqual({mid: by_id[mid].source for mid in expected_sources}, expected_sources)
        self.assertNotIn("claude-opus-4-5", by_id)
        _, local_default = ms.discover_claude_config(claude_home=claude_dir, env={})
        self.assertEqual(local_default, "fable")
        for file, contents in fixtures.items():
            self.assertEqual(file.read_text(encoding="utf-8"), contents)

    def test_claude_proxy_uses_observed_model_family_for_unmapped_aliases(self) -> None:
        claude_dir = self.tmp_path / "claude"
        claude_dir.mkdir()
        (claude_dir / "stats-cache.json").write_text(
            json.dumps({"modelUsage": {"gateway-a/glm-5.4": {}}}), encoding="utf-8",
        )
        for base_url, expected in (
            ("https://anthropic.com.gateway-a.example", "glm"),
            ("https://api.anthropic.com", "claude"),
        ):
            with self.subTest(base_url=base_url):
                models, default = ms.discover_claude_config(
                    claude_home=claude_dir, env={"ANTHROPIC_BASE_URL": base_url, "ANTHROPIC_MODEL": "sonnet[1m]"},
                )
                self.assertEqual(default, "sonnet[1m]")
                native = next(m for m in models if m.is_default)
                self.assertEqual((native.family, native.context_tokens), (expected, 1_000_000))
                aliases = {m.family for m in models if m.model_id in ms.CLAUDE_ROLLING_ALIASES}
                self.assertEqual(aliases, {expected})

    def test_discover_all_clis_parallel_contracts_and_safety(self) -> None:
        codex_cfg = self.tmp_path / "codex.toml"
        codex_cfg.write_text('model = "gpt-6.2-sol"\nmodel_reasoning_effort = "high"\n', encoding="utf-8")
        claude_cfg = self.tmp_path / "claude.json"
        claude_cfg.write_text(json.dumps({"model": "opus"}), encoding="utf-8")
        agy_cfg = self.tmp_path / "agy.json"
        agy_cfg.write_text(json.dumps({"model": "Gemini 4 Carbon (High)"}), encoding="utf-8")

        invocations: list[tuple[list[str], float]] = []

        def fake_run(args, **kwargs):
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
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
            env={},
            codex_config_path=codex_cfg,
            claude_settings_path=claude_cfg,
            agy_settings_path=agy_cfg,
        )
        for cli in ms.SUPPORTED_CLIS:
            self.assertTrue(snap.clis[cli].ok, f"{cli} failed: {snap.clis[cli].error}")
            self.assertTrue(snap.models_for(cli), f"{cli} did not discover any models")
        for cli in ("codex", "claude"):
            calls = [args[1:] for args, _ in invocations if Path(args[0]).name == cli]
            self.assertEqual(calls, [["--version"]])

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

    def test_discovery_probes_disable_automatic_updates_in_child_env(self) -> None:
        manifest_dir = self.tmp_path / "probe-config" / "executors"
        manifest_dir.mkdir(parents=True)
        manifest_env = {"OMP_FIXTURE_DISABLE_AUTO_UPDATE": "true"}
        (manifest_dir / "omp.json").write_text(json.dumps({
            "isolation": {"disable_autoupdate_env": manifest_env},
        }), encoding="utf-8")
        for cli, expected in (
            ("grok", {"GROK_DISABLE_AUTOUPDATER": "1"}),
            ("agy", {"AGY_CLI_DISABLE_AUTO_UPDATE": "true"}),
            ("claude", {"DISABLE_UPDATES": "1"}),
            ("cursor-agent", {}),
            ("omp", manifest_env),
        ):
            with self.subTest(cli=cli):
                expected = {"NO_UPDATE_NOTIFIER": "1", **expected}
                caller_env = {
                    "HOME": str(self.tmp_path), "HFLOW_HOME": str(manifest_dir.parent),
                    **dict.fromkeys(expected, "0"),
                }
                if cli == "grok":
                    caller_env["GROK_HOME"] = str(self.tmp_path / "host-grok")
                original_env = caller_env.copy()
                run = Mock(return_value=FakeProc(stdout="probe output"))

                ms.discover_cli(
                    cli, run_cmd=run, which=lambda name: name, env=caller_env,
                    claude_settings_path=self.tmp_path / "claude.json", agy_settings_path=self.tmp_path / "agy.json",
                )

                self.assertGreaterEqual(run.call_count, 1)
                for call in run.call_args_list:
                    self.assertEqual(call.kwargs["stdin"], subprocess.DEVNULL)
                    child_env = call.kwargs["env"]
                    self.assertNotEqual(child_env["HOME"], caller_env["HOME"])
                    self.assertEqual({key: child_env[key] for key in expected}, expected)
                    if cli == "grok":
                        self.assertNotEqual(child_env.get("GROK_HOME"), caller_env["GROK_HOME"])
                self.assertEqual(caller_env, original_env)

    def test_discover_cli_handles_timeout_and_missing_binary(self) -> None:
        missing = ms.discover_cli("grok", which=lambda _: None)
        self.assertFalse(missing.ok)
        self.assertIn("not found", missing.error.lower())

        def timeout_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "agy 1.5.23")
            raise subprocess.TimeoutExpired(cmd=args, timeout=kwargs.get("timeout", 12))

        timed_out = ms.discover_cli(
            "agy", run_cmd=timeout_run, which=lambda n: f"/mock/bin/{n}",
            env={"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(self.tmp_path / "hflow-home")},
        )
        self.assertFalse(timed_out.ok)
        self.assertIn("timed out", timed_out.error.lower())

    def test_cursor_discovery_checks_complete_manifest_help_flags(self) -> None:
        for help_text, unified in (
            ("--always-approve-extra --permission-mode-extra", False),
            ("--always-approve --permission-mode", True),
        ):
            with self.subTest(help_text=help_text):
                def fake_run(args, **kwargs):
                    return FakeProc(stdout={
                        "--version": "cursor-agent 1.0.0",
                        "--help": help_text,
                        "--list-models": SYNTHETIC_CURSOR_UNIFIED if unified else SYNTHETIC_CURSOR_LEGACY,
                    }[args[1]])

                entry = ms.discover_cli("cursor", run_cmd=fake_run, which=lambda name: name, env={})
                self.assertTrue(entry.ok)
                self.assertEqual(entry.unified, unified)


class TestCatalogPersistenceAndTTL(ModelStackBaseTestCase):
    def test_omp_partial_provider_refresh_preserves_unconfirmed_domains(self) -> None:
        path = self.tmp_path / "catalog.json"
        hf_ids = [f"huggingface/fixture/glm-5.3-{i}" for i in range(25)]
        router_ids = [f"openrouter/fixture/gpt-{i}" for i in range(6)]
        entry = ms.CliCatalogEntry(binary="omp", ok=True, default_model=hf_ids[0], models=[
            ms.parse_model_attributes("omp", model_id) for model_id in hf_ids
        ])
        ms.save_catalog(ms.CatalogSnapshot(clis={"omp": entry}), path=path)

        def refresh_with(selector_ids):
            def run_models(args, **kwargs):
                self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
                if args[1:] == ["--version"]:
                    return FakeProc(stdout="omp 1.0.0")
                self.assertEqual(args[1:], ["models", "--json"])
                return FakeProc(stdout=json.dumps({"models": [{"selector": mid} for mid in selector_ids]}))

            return ms.refresh_catalog(clis=["omp"], path=path, run_cmd=run_models, which=lambda name: name, env={})

        partial = refresh_with(router_ids)
        protected = partial.cli_entry("omp")
        self.assertTrue(protected.snapshot_unconfirmed)
        self.assertIn("huggingface", protected.warning)
        self.assertEqual(protected.default_model, hf_ids[0])
        self.assertCountEqual([m.model_id for m in protected.models], [*router_ids, *hf_ids])
        self.assertEqual(ms.load_catalog(path=path), partial)
        health = ms.diagnose_stack(ms.ModelStack(config={}, catalog=partial, env={}))["clis"]["omp"]
        self.assertTrue(health["snapshot_unconfirmed"])

        full = refresh_with([*router_ids[1:], *hf_ids[1:]])
        confirmed = full.cli_entry("omp")
        self.assertFalse(confirmed.snapshot_unconfirmed)
        self.assertEqual(confirmed.warning, "")
        self.assertCountEqual([m.model_id for m in confirmed.models], [*router_ids[1:], *hf_ids[1:]])

        partial_again = refresh_with(hf_ids[1:4]).cli_entry("omp")
        self.assertTrue(partial_again.snapshot_unconfirmed)
        self.assertCountEqual([m.model_id for m in partial_again.models], [*router_ids[1:], *hf_ids[1:4]])

    def test_omp_double_probe_failure_keeps_cached_providers_and_marks_unconfirmed(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        cached_ids = ["provider-a/glm-5.3", "provider-b/gpt-5.4"]
        cached_entry = ms.CliCatalogEntry(binary="omp", ok=True, default_model=cached_ids[0], models=[
            ms.parse_model_attributes("omp", model_id, is_default=model_id == cached_ids[0])
            for model_id in cached_ids
        ])
        ms.save_catalog(ms.CatalogSnapshot(clis={"omp": cached_entry}), path=path)

        for clis, json_result, json_error in (
            (["omp"], FakeProc(returncode=1, stderr="fixture JSON timeout"), "fixture JSON timeout"),
            (None, FakeProc(stdout="{malformed JSON}"), "returned no usable models"),
        ):
            with self.subTest(clis=clis):
                run = Mock(side_effect=[
                    FakeProc(stdout="omp 1.0.0"), json_result,
                    FakeProc(returncode=1, stderr="fixture table endpoint unavailable"),
                ])
                refreshed = ms.refresh_catalog(
                    clis=clis, path=path, run_cmd=run, env={},
                    which=lambda name: name if name == "omp" else None,
                )
                self.assertEqual(
                    [call.args[0] for call in run.call_args_list],
                    [["omp", "--version"], ["omp", "models", "--json"], ["omp", "models"]],
                )
                for call in run.call_args_list:
                    self.assertEqual(call.kwargs["stdin"], subprocess.DEVNULL)
                entry = refreshed.cli_entry("omp")
                self.assertFalse(entry.ok)
                self.assertTrue(entry.snapshot_unconfirmed)
                self.assertIn(json_error, entry.error)
                self.assertIn("fixture table endpoint unavailable", entry.error)
                self.assertIn("provider-a", entry.warning)
                self.assertIn("provider-b", entry.warning)
                self.assertEqual(entry.default_model, cached_ids[0])
                self.assertCountEqual([model.model_id for model in entry.models], cached_ids)
                self.assertEqual(ms.load_catalog(path=path).cli_entry("omp"), entry)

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
        with self.assertRaisesRegex(ValueError, "disabled for executor 'sample'"):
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
            env={"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": os.environ["HFLOW_HOME"]},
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

    def test_explicit_tier_membership_overrides_slot_rule(self) -> None:
        config = {
            "model_stack": {
                "slots": {"cursor-mid": {"tier": "mid"}},
                "tiers": {"high": ["cursor-mid"]},
            }
        }
        for catalog in (ms.CatalogSnapshot(), self._build_full_catalog()):
            with self.subTest(has_cursor_catalog=bool(catalog.clis)):
                stack = ms.ModelStack(catalog=catalog, config=config, env={})
                self.assertEqual(stack.rules()["cursor-mid"].tier, "mid")
                self.assertEqual(stack.effective_slot_tier("cursor-mid"), "high")
                self.assertEqual(stack.resolve_slot("cursor-mid").tier, "high")

    def test_high_membership_wins_when_slot_is_in_multiple_tiers(self) -> None:
        config = {"model_stack": {"tiers": {"mid": ["cursor-mid"], " High ": ["", " Cursor-Agent "]}}}
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        self.assertEqual(stack.tiers()["high"], ("cursor-mid",))
        self.assertEqual(stack.effective_slot_tier("cursor-mid"), "high")
        self.assertEqual(stack.resolve_slot("cursor").tier, "high")

    def test_explicit_tier_uses_same_normalized_override_as_tier_pool(self) -> None:
        config = {"model_stack": {"tiers": {"high": ["cursor-mid"], " High ": ["codex"]}}}
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        self.assertEqual(stack.tiers()["high"], ("codex",))
        self.assertEqual(stack.effective_slot_tier("cursor-mid"), "mid")

    def test_slot_tier_override_survives_without_explicit_membership(self) -> None:
        config = {"model_stack": {"slots": {"claude": {"tier": "low"}}}}
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        self.assertEqual(stack.effective_slot_tier("claude"), "low")
        self.assertEqual(stack.resolve_slot("claude").tier, "low")

    def test_audit_membership_preserves_slot_rule_tier(self) -> None:
        config = {
            "model_stack": {
                "slots": {"cursor-mid": {"tier": "low"}},
                "tiers": {"audit": ["cursor-mid"]},
            }
        }
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        self.assertEqual(stack.effective_slot_tier("cursor-mid"), "low")
        self.assertEqual(stack.resolve_slot("cursor-mid").tier, "low")

    def test_partial_mid_tier_save_does_not_demote_builtin_high_slot(self) -> None:
        config = {
            "model_stack": {
                "tiers": {"mid": ["cursor-mid", "grok", "agy"]},
            }
        }
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        self.assertEqual(stack.effective_slot_tier("agy"), "high")
        self.assertEqual(stack.resolve_slot("agy").tier, "high")
        self.assertEqual(stack.effective_slot_tier("cursor-mid"), "mid")

        # Explicitly saving 'high' without agy while keeping agy in 'mid' DOES demote agy.
        explicit_demote = {
            "model_stack": {
                "tiers": {
                    "high": ["cursor-mid", "codex"],
                    "mid": ["agy", "grok"],
                },
            }
        }
        demote_stack = ms.ModelStack(catalog=self._build_full_catalog(), config=explicit_demote, env={})
        self.assertEqual(demote_stack.effective_slot_tier("agy"), "mid")
        self.assertEqual(demote_stack.effective_slot_tier("cursor-mid"), "high")

    def test_explicit_model_spec_strips_suffix_for_effective_tier(self) -> None:
        config = {
            "model_stack": {
                "tiers": {"high": ["custom-slot"]},
            }
        }
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        resolved = stack._resolve_explicit("custom-slot:some-model")
        self.assertEqual(resolved.tier, "high")

    def test_unified_cursor_mid_keeps_health_and_provider_priority(self) -> None:
        model_id = "grok-4.7@500k"
        snap = self._build_full_catalog(
            cursor_text=SYNTHETIC_CURSOR_UNIFIED + f"  - {model_id}\n",
            unified=True,
        )
        stack = ms.ModelStack(catalog=snap, config={}, env={})
        telemetry_key = f"cursor-agent:{model_id}"
        degraded = ms.RunnerTelemetryStats(key=telemetry_key, degraded=True)
        self.assertNotEqual(stack.resolve_slot("cursor-mid", telemetry={telemetry_key: degraded}).model_id, model_id)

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

    def test_grok_policy_admits_future_long_context_models_and_rejects_variants(self) -> None:
        allowed = ("grok-4.8@500k", "grok-5@500k", "gateway-a/grok-5@1m")
        blocked = (
            *BLOCKED_GROK_MODELS,
            "glm-5p3-grok@500k",
            "cursor-grok-5@500k",
            "grok-5:fast@500k",
            "grok-5-composer2@500k",
            "grok-5@500k[fast=true]",
            "grok-5@500k[context_window=128k]",
        )
        for model_id in allowed:
            with self.subTest(model_id=model_id):
                self.assertFalse(ms.is_disallowed_grok_model(model_id))
        for model_id in blocked:
            with self.subTest(model_id=model_id):
                self.assertTrue(ms.is_disallowed_grok_model(model_id))

        models = [ms.parse_model_attributes("grok", mid) for mid in (*allowed[:2], *blocked)]
        entry = ms.CliCatalogEntry(binary="grok", ok=True, models=models)
        stack = ms.ModelStack(config={}, env={}, catalog=ms.CatalogSnapshot(clis={"grok": entry}))
        self.assertEqual([m.model_id for m in stack.catalog().models_for("grok")], list(allowed[:2]))
        winner = stack.resolve_slot("grok")
        self.assertEqual((winner.model_id, winner.source, winner.runners_up), (allowed[1], "catalog", (allowed[0],)))

    def test_grok_long_context_from_catalog_descriptions_is_selectable(self) -> None:
        models, default = ms.parse_grok_models("""\
Default model: grok-5
Available models:
  - grok-4.8 - Grok 4.8 (500K context)
grok-5 - Grok 5 (1M context)
grok-6 - Grok 6 (256K context)
  - grok-8
grok-8 - Grok 8 Fast (1M context)
grok-8-auto - Grok Auto (1M context)
grok-8-composer - Grok Composer (1M context)
cursor/grok-8 - Grok 8 (1M context)
gateway/group/grok-8 - Grok 8 (1M context)
gpt-8 - GPT 8 (1M context)
""")
        entry = ms.CliCatalogEntry(binary="grok", ok=True, default_model=default, models=models)
        catalog = ms.CatalogSnapshot(clis={"grok": entry})
        stack = ms.ModelStack(config={}, env={}, catalog=catalog)
        filtered = stack.catalog().cli_entry("grok")
        self.assertEqual(filtered.default_model, "grok-5")
        self.assertEqual(
            {m.model_id: m.context_tokens for m in filtered.models},
            {"grok-4.8": 500_000, "grok-5": 1_000_000},
        )
        ranked = ms.rank_candidates(ms.DEFAULT_SLOT_RULES["grok"], models)
        self.assertEqual([model.model_id for _, model in ranked], ["grok-5", "grok-4.8"])
        winner = stack.resolve_slot("grok")
        self.assertEqual((winner.model_id, winner.source, winner.runners_up), ("grok-5", "catalog", ("grok-4.8",)))
        self.assertEqual(stack.disabled_model_reason("grok", "grok-5"), "")
        self.assertIn("is not allowed", stack.disabled_model_reason("grok", "grok-8"))
        explicit = stack.resolve_slot("grok:grok-5")
        self.assertEqual((explicit.source, explicit.score, explicit.warning), ("explicit", 1.0, ""))

        pins = {"model_stack": {"pins": {"grok": "grok-4.8"}}}
        pinned = ms.ModelStack(config=pins, env={}, catalog=catalog).resolve_slot("grok")
        self.assertEqual((pinned.model_id, pinned.source, pinned.pinned), ("grok-4.8", "pin", True))

    def test_grok_context_argument_does_not_override_model_policy(self) -> None:
        self.assertTrue(ms.is_disallowed_grok_model("grok-5"))
        self.assertTrue(ms.is_disallowed_grok_model("grok-5", context_tokens=499_999))
        self.assertFalse(ms.is_disallowed_grok_model("grok-5", context_tokens=500_000))
        blocked = (
            "gpt-5", "grok-5-fast", "grok-5-auto", "grok-5-composer", "cursor/grok-5", "gateway/group/grok-5",
        )
        for model_id in blocked:
            with self.subTest(model_id=model_id):
                self.assertTrue(ms.is_disallowed_grok_model(model_id, context_tokens=1_000_000))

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
                        f"Grok CLI requires a non-fast Grok model with at least 500k context; model '{model_id}' is not allowed",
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

    def test_absent_stale_default_and_retired_fallback_do_not_override_active_candidate(self) -> None:
        retired = "glm-5.1"
        active = "glm-5.2"
        blocked = "gateway-a/glm-5.3"
        cfg = {"model_stack": {
            "slots": {"fixture": {
                "cli": "omp", "family": "glm", "include_patterns": [retired],
                "fallback_model": retired, "exclude_patterns": [blocked], "prefer_unprefixed": False,
            }},
            "pins": {"fixture": retired},
        }}
        entry = ms.CliCatalogEntry(binary="omp", ok=True, default_model=retired, models=[
            ms.parse_model_attributes("omp", mid) for mid in (active, blocked)
        ])
        stack = ms.ModelStack(config=cfg, env={}, catalog=ms.CatalogSnapshot(clis={"omp": entry}))
        winner = stack.resolve_slot("fixture")
        self.assertEqual((winner.model_id, winner.source, winner.pinned), (active, "catalog_fallback", False))
        self.assertIn("absent from omp catalog", winner.warning)

        del cfg["model_stack"]["pins"]
        entry.models.append(ms.parse_model_attributes("omp", retired, retirement_at="2000-01-01T00:00:00Z"))
        stack = ms.ModelStack(config=cfg, env={}, catalog=ms.CatalogSnapshot(clis={"omp": entry}))
        winner = stack.resolve_slot("fixture")
        self.assertEqual((winner.model_id, winner.source), (active, "catalog_fallback"))

    def test_explicit_claude_alias_uses_catalog_proxy_family(self) -> None:
        for target, family in (("gateway-a/gpt-5.3", "openai"), ("gateway-a/glm-5.4", "glm")):
            with self.subTest(target=target):
                env = {
                    "ANTHROPIC_BASE_URL": "https://gateway-a.example",
                    "ANTHROPIC_DEFAULT_SONNET_MODEL": target,
                }
                models, default = ms.discover_claude_config(claude_home=self.tmp_path, env=env)
                entry = ms.CliCatalogEntry(binary="claude", ok=True, default_model=default, models=models)
                stack = ms.ModelStack(config={}, env={}, catalog=ms.CatalogSnapshot(clis={"claude": entry}))
                alias = stack.resolve_slot("claude:sonnet")
                self.assertEqual((alias.model_id, alias.model_family, alias.source), ("sonnet", family, "explicit"))

    def test_empty_env_cold_claude_alias_does_not_read_process_home(self) -> None:
        self.assertFalse(ms.catalog_path().exists())
        alias = ms.ModelStack(config={}, env={}).resolve_slot("claude:sonnet")
        self.assertEqual((alias.model_id, alias.model_family, alias.source), ("sonnet", "claude", "explicit"))

    def test_cold_claude_proxy_alias_blocks_same_family_audit(self) -> None:
        home = self.tmp_path / "user-home"
        claude_dir = home / ".claude"
        claude_dir.mkdir(parents=True)
        settings_path = claude_dir / "settings.json"
        settings = json.dumps({"env": {
            "ANTHROPIC_BASE_URL": "https://proxy.example",
            "ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL": "glm-5",
        }})
        settings_path.write_text(settings, encoding="utf-8")
        hflow_home = os.environ["HFLOW_HOME"]
        env = {"HOME": str(self.tmp_path), "HFLOW_HOME": hflow_home, "CLAUDE_CONFIG_DIR": str(claude_dir)}
        runner = "claude:sonnet"
        audit = Mock(available_runners=[runner])
        spec = ExecutionSpec("qa-task", "hflow", ".", "QA", "", formation="solo",
                             verify_command="check", qa_policy=QaPolicy(max_fix_rounds=1))

        with patch.dict(os.environ, env, clear=True), patch.object(subprocess, "run") as run:
            self.assertFalse(ms.catalog_path().exists())
            alias = ms.ModelStack().resolve_slot(runner)
            self.assertEqual((alias.model_id, alias.model_family), ("sonnet", "openai"))
            env_override = {**env, "ANTHROPIC_DEFAULT_SONNET_MODEL": "glm-5"}
            self.assertEqual(ms.ModelStack(env=env_override).resolve_slot(runner).model_family, "glm")
            home_stack = ms.ModelStack(env={"HOME": str(home), "HFLOW_HOME": hflow_home})
            self.assertEqual(home_stack.resolve_slot("claude:haiku[1m]").model_family, "glm")
            profile = ResourceManager(ledger=Mock())._profile(runner)
            self.assertEqual(profile.model_family, "openai")
            self.assertEqual(qa_closeout.runner_family(runner), "openai")

            result = qa_closeout.run_qa_loop(
                spec, work_dir=str(self.tmp_path), primary_runner="codex",
                run_verify_fn=Mock(return_value=True), run_audit_fn=audit, run_fix_fn=Mock(),
                emitter=EventEmitter(json_mode=True, stream=io.StringIO()),
            )
            audit.assert_not_called()
            self.assertFalse(result["passed"])
            self.assertEqual(result["last_verdict"]["decision"], "inconclusive")
            self.assertIn("different model family", result["last_verdict"]["summary"])
            self.assertFalse(ms.catalog_path().exists())
            self.assertEqual(settings_path.read_text(encoding="utf-8"), settings)
            run.assert_not_called()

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
            prefer_unprefixed=True,
        )
        grok_models = [
            ms.parse_model_attributes("grok", model_id)
            for model_id in ("grok-4.7@500k", "gateway/vendor/grok-4.7@500k")
        ]
        bare_first = ms.rank_candidates(grok_rule, grok_models)
        self.assertEqual(bare_first[0][1].model_id, "grok-4.7@500k")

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

        entry = ms.discover_cli(
            "omp", run_cmd=fake_run, which=lambda n: f"/mock/bin/{n}",
            env={"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(self.tmp_path / "hflow-home")},
        )
        self.assertTrue(entry.ok)
        self.assertTrue(any(m.model_id == "huggingface/zai-org/GLM-5.3" for m in entry.models))
        for args in calls:
            self.assertNotIn("--list-models", args)
            self.assertNotIn("list-models", args)


class TestSlotBindingsAndProviderAccounting(ModelStackBaseTestCase):
    def test_binding_fields_round_trip_from_nested_and_flat_config(self) -> None:
        binding = {
            "policy": "canary",
            "lineage": "openai",
            "previous_stable": "gateway-a/gpt-6.1-sol",
            "canary_model": "gateway-a/gpt-6.2-sol",
            "canary_ratio": 0.25,
            "allow_providers": ["gateway-a", "openrouter"],
            "deny_providers": ["huggingface"],
        }
        for payload in (binding, {"binding": binding}):
            with self.subTest(payload=payload):
                rule = ms.SlotRule.from_dict(payload, base=ms.DEFAULT_SLOT_RULES["omp"])
                self.assertEqual(rule.policy, "canary")
                self.assertEqual(rule.lineage, "openai")
                self.assertEqual(rule.previous_stable, "gateway-a/gpt-6.1-sol")
                self.assertEqual(rule.canary_model, "gateway-a/gpt-6.2-sol")
                self.assertEqual(rule.canary_ratio, 0.25)
                self.assertEqual(rule.allow_providers, ("gateway-a", "openrouter"))
                self.assertEqual(rule.deny_providers, ("huggingface",))
                serialized = rule.to_dict()
                self.assertEqual(serialized["binding"], binding)
                self.assertEqual({key: serialized[key] for key in binding}, binding)
                self.assertEqual(ms.SlotRule.from_dict(serialized), rule)

    def test_legacy_policy_inference(self) -> None:
        base = ms.SlotRule(slot="fixture", cli="agy", tier="high", family="gemini", quota_bucket="google-agy")
        for fields, pinned, expected in (
            ({}, False, "track_latest"),
            ({"subfamilies": ["carbon"]}, False, "track_family"),
            ({"lineage": "carbon"}, False, "track_family"),
            ({"include_patterns": ["*gemini*"]}, False, "track_family"),
            ({"prefer_native": True}, False, "native"),
            ({"prefer_native": True}, True, "pin"),
            ({"prefer_native": True, "policy": "track_latest"}, False, "track_latest"),
        ):
            with self.subTest(fields=fields, pinned=pinned):
                rule = ms.SlotRule.from_dict(fields, base=base)
                self.assertEqual(rule.effective_policy(pinned=pinned), expected)

    def test_explicit_pin_native_and_canary_resolve_the_requested_binding(self) -> None:
        stable = "gateway-a/gpt-6.1-sol"
        canary = "gateway-a/gpt-6.2-sol"
        entry = ms.CliCatalogEntry(
            binary="omp", ok=True, default_model=canary,
            models=[ms.parse_model_attributes("omp", mid) for mid in (stable, canary)],
        )
        catalog = ms.CatalogSnapshot(clis={"omp": entry})
        for binding, expected in (
            ({"policy": "pin", "previous_stable": stable}, (stable, stable, True)),
            ({"policy": "native"}, ("", canary, False)),
            ({"policy": "canary", "canary_model": canary, "previous_stable": stable, "canary_ratio": 0.0},
             (stable, stable, False)),
            ({"policy": "canary", "canary_model": canary, "previous_stable": stable, "canary_ratio": 1.0},
             (canary, canary, False)),
        ):
            with self.subTest(binding=binding):
                config = {"model_stack": {"slots": {"fixture": {
                    "cli": "omp", "family": "openai", "binding": binding,
                }}}}
                stack = ms.ModelStack(catalog=catalog, config=config, env={})
                result = stack.resolve_slot("fixture")
                self.assertEqual((result.model_id, result.effective_model, result.pinned), expected)

    def test_agy_version_precedes_subfamily_preference(self) -> None:
        older = "gemini-4-carbon-low"
        newer = "gemini-5-aurora"
        entry = ms.CliCatalogEntry(
            binary="agy", ok=True, default_model=older,
            models=[ms.parse_model_attributes("agy", mid) for mid in (older, newer)],
        )
        catalog = ms.CatalogSnapshot(clis={"agy": entry})
        for override in ({"prefer_native": False}, {"binding": {"policy": "track_latest"}}):
            with self.subTest(override=override):
                config = {"model_stack": {"slots": {"agy": override}}}
                result = ms.ModelStack(catalog=catalog, config=config, env={}).resolve_slot("agy")
                self.assertEqual(result.model_id, newer)
                self.assertIn(older, result.runners_up)

        rule = replace(ms.DEFAULT_SLOT_RULES["agy"], policy="track_latest")
        same_generation = ms.parse_model_attributes("agy", "gemini-5-carbon-low")
        self.assertEqual(ms.rank_candidates(rule, [*entry.models, same_generation])[0][1], same_generation)

    def test_track_family_can_lock_a_lineage(self) -> None:
        opus = "claude-opus-5-5-high"
        sonnet = "claude-sonnet-6-high"
        cursor_text = SYNTHETIC_CURSOR_LEGACY + f"\n{sonnet} - Claude Sonnet 6 High\n"
        snap = self._build_full_catalog(cursor_text=cursor_text)
        config = {"model_stack": {"slots": {"cursor-opus": {
            "cli": "cursor-agent", "family": "claude",
            "binding": {"policy": "track_family", "lineage": "opus"},
        }}}}
        stack = ms.ModelStack(catalog=snap, config=config, env={})
        self.assertEqual(stack.resolve_slot("cursor-opus").model_id, opus)
        self.assertEqual(stack.resolve_slot("cursor-high").model_id, opus)
        self.assertEqual(stack.resolve_slot("cursor-sonnet").model_id, sonnet)

        sonnet_only = ms.CatalogSnapshot(clis={"cursor-agent": ms.CliCatalogEntry(
            binary="cursor-agent", ok=True, models=[ms.parse_model_attributes("cursor-agent", sonnet)],
        )})
        stack = ms.ModelStack(catalog=sonnet_only, config=config, env={})
        self.assertNotEqual(stack.resolve_slot("cursor-high").model_id, sonnet)
        self.assertNotEqual(stack.resolve_slot("cursor-opus").model_id, sonnet)

    def test_grok_binding_cannot_request_cross_family_latest(self) -> None:
        allowed = "grok-5.1@1m"
        disallowed = "gpt-6.2-sol"
        entry = ms.CliCatalogEntry(
            binary="grok", ok=True, default_model=disallowed,
            models=[ms.parse_model_attributes("grok", mid) for mid in (allowed, disallowed)],
        )
        config = {"model_stack": {"slots": {"grok": {
            "family": "openai", "include_patterns": ["gpt-*"],
            "binding": {"policy": "track_latest", "lineage": "openai"},
        }}}}
        stack = ms.ModelStack(catalog=ms.CatalogSnapshot(clis={"grok": entry}), config=config, env={})
        self.assertEqual(stack.rules()["grok"].effective_policy(), "track_family")
        self.assertEqual(stack.resolve_slot("grok").model_id, allowed)

    def test_omp_provider_allow_and_deny_filter_provider_prefixes(self) -> None:
        allowed = "gateway-a/gpt-6.2-sol"
        denied = "huggingface/vendor/gpt-6.4-sol"
        unlisted = "openrouter/vendor/gpt-6.5-sol"
        models = [ms.parse_model_attributes("omp", mid) for mid in (allowed, denied, unlisted)]
        rule = ms.SlotRule.from_dict({
            "slot": "fixture", "cli": "omp", "family": "openai",
            "binding": {"allow_providers": ["gateway-a", "huggingface"], "deny_providers": ["huggingface"]},
        })
        self.assertEqual([model.model_id for _, model in ms.rank_candidates(rule, models)], [allowed])
        deny_only = replace(rule, allow_providers=())
        self.assertEqual([model.model_id for _, model in ms.rank_candidates(deny_only, models)], [unlisted, allowed])

    def test_omp_rejected_candidates_without_valid_fallback_are_unavailable(self) -> None:
        rejected = "provider-b/glm-5"
        catalog = ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(
            binary="omp", ok=True, default_model=rejected,
            models=[ms.parse_model_attributes("omp", rejected, is_default=True)],
        )})
        for slot_policy, fallback, disabled, excluded in (
            ({"allow_providers": ["provider-a"]}, "", [], []),
            ({"deny_providers": ["provider-b"]}, rejected, [], []),
            ({}, rejected, [rejected], []),
            ({"prefer_native": True}, "", [rejected], []),
            ({"prefer_native": True}, "", [], ["provider-b/*"]),
        ):
            with self.subTest(slot_policy=slot_policy, fallback=fallback, disabled=disabled, excluded=excluded):
                config = {
                    "executors": {"omp": {"disabled_models": disabled}},
                    "model_stack": {
                        "global_exclude_patterns": excluded,
                        "slots": {"fixture": {
                            "cli": "omp", "family": "glm", "fallback_model": fallback, **slot_policy,
                        }},
                    },
                }
                resolved = ms.ModelStack(catalog=catalog, config=config, env={}).resolve_slot("fixture")
                self.assertEqual((resolved.source, resolved.model_id, resolved.effective_model),
                                 ("unavailable", "", ""))

    def test_omp_resolutions_share_provider_quota_buckets(self) -> None:
        config = {"model_stack": {"slots": {"fixture": {
            "cli": "omp", "family": "openai", "quota_bucket": "openai",
        }}}}
        for model in (
            ms.parse_model_attributes("omp", "gateway-a/gpt-6.2-sol"),
            ms.parse_model_attributes("omp", "gpt-6.2-sol", provider="gateway-a"),
        ):
            with self.subTest(model_id=model.model_id):
                catalog = ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(binary="omp", ok=True, models=[model])})
                stack = ms.ModelStack(catalog=catalog, config=config, env={})
                self.assertEqual(stack.resolve_slot("fixture").quota_bucket, "omp:gateway-a")
                self.assertEqual(stack.resolve_slot(f"omp:{model.model_id}").quota_bucket, "omp:gateway-a")

        stack = ms.ModelStack(catalog=ms.CatalogSnapshot(), config={}, env={})
        self.assertEqual(stack.resolve_slot("omp:gateway-a/GLM-5.3").quota_bucket, "omp:gateway-a")
        self.assertEqual(stack.resolve_slot("omp:openrouter/vendor/gpt-6.2-sol").quota_bucket, "omp:openrouter")

    def test_telemetry_prefers_exact_slot_and_model_then_qualified_model(self) -> None:
        latest = "gateway-a/gpt-6.2-sol"
        previous = "gateway-a/gpt-6.1-sol"
        rule = {"cli": "omp", "family": "openai"}
        config = {"model_stack": {"slots": {"fixture-a": rule, "fixture-b": rule}}}
        catalog = ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(
            binary="omp", ok=True, models=[ms.parse_model_attributes("omp", mid) for mid in (latest, previous)],
        )})
        stack = ms.ModelStack(catalog=catalog, config=config, env={})
        scoped_key = f"fixture-a|omp:{latest}"
        qualified_key = f"omp:{latest}"
        cross_cli_key = f"agy:{previous}"
        telemetry = {
            scoped_key: RunnerTelemetryStats(key=scoped_key, total=6, reliability=0.15, degraded=True),
            qualified_key: RunnerTelemetryStats(key=qualified_key, total=6, reliability=0.91),
            cross_cli_key: RunnerTelemetryStats(key=cross_cli_key, total=6, reliability=0.11, degraded=True),
            previous: RunnerTelemetryStats(key=previous, total=6, reliability=0.10, degraded=True),
        }
        scoped = stack.resolve_slot("fixture-a", telemetry=telemetry)
        other_slot = stack.resolve_slot("fixture-b", telemetry=telemetry)
        self.assertEqual((scoped.model_id, scoped.score), (previous, ms.DEFAULT_RELIABILITY_PRIOR))
        self.assertEqual((other_slot.model_id, other_slot.score), (latest, 0.91))

    def test_verified_cursor_caps_override_catalog_dialect_and_allow_readonly(self) -> None:
        config = {
            "cursor_models": {"cursor-mid": "grok-4.7-xhigh"},
            "cursor_unified_models": {"cursor-mid": "grok-4.7-medium-fast"},
        }
        stack = ms.ModelStack(catalog=self._build_full_catalog(), config=config, env={})
        caps_path = adapt_hooks.adapt_dir() / "caps.json"
        caps_path.parent.mkdir(parents=True)
        caps_path.write_text(json.dumps({"cursor-agent": {
            "status": "snapshot_unconfirmed", "dialect": "unified", "supports_readonly": False,
        }}), encoding="utf-8")
        self.assertEqual(stack.resolve_slot("cursor-mid").model_id, "grok-4.7-xhigh")
        for readonly in (False, True):
            with self.subTest(readonly=readonly):
                caps_path.write_text(json.dumps({"cursor-agent": {
                    "status": "verified", "dialect": "unified", "supports_readonly": readonly,
                }}), encoding="utf-8")
                self.assertEqual(stack.resolve_slot("cursor-mid").model_id, "grok-4.7-medium-fast")
                audit_cursor_slots = [r.slot for r in stack.resolve_all(tier="audit", cli="cursor-agent")]
                self.assertEqual(audit_cursor_slots, ["cursor-mid", "cursor-high", "cursor-sonnet"] if readonly else [])

    def test_unified_cursor_does_not_invent_missing_base_model_in_catalog(self) -> None:
        snap = self._build_full_catalog(cursor_text="Available models:\n  - claude-opus-5-5-high\n", unified=True)
        stack = ms.ModelStack(catalog=snap, config={}, env={})
        self.assertNotEqual(stack.resolve_slot("cursor-mid").model_id, ms.CURSOR_MID_UNIFIED_MODEL)


class TestPinUnpinAndFormatting(ModelStackBaseTestCase):
    def test_pin_and_unpin_synchronize_flat_and_nested_tracking_policies(self) -> None:
        stable, latest = "gpt-5.3", "gpt-5.4"
        entry = ms.CliCatalogEntry(binary="codex", ok=True, models=[
            ms.parse_model_attributes("codex", model_id) for model_id in (stable, latest)
        ])
        catalog = ms.CatalogSnapshot(clis={"codex": entry})
        cfg_path = ms.user_config_path()
        cfg_path.parent.mkdir(parents=True)
        stack = ms.ModelStack(catalog=catalog, env={})

        binding = {"policy": "track_latest", "previous_stable": stable}
        for slot_config in (binding, {"binding": binding}, {**binding, "binding": binding}):
            with self.subTest(slot_config=slot_config):
                config = {"model_stack": {"slots": {"codex": slot_config}}}
                cfg_path.write_text(json.dumps(config), encoding="utf-8")
                self.assertEqual(stack.resolve_slot("codex").model_id, latest)

                ms.pin_slot("codex", stable, catalog=catalog)
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))["model_stack"]["slots"]["codex"]
                if "policy" in slot_config:
                    self.assertEqual(saved["policy"], "pin")
                if "binding" in slot_config:
                    self.assertEqual(saved["binding"]["policy"], "pin")
                pinned = stack.resolve_slot("codex")
                self.assertEqual((pinned.model_id, pinned.source, pinned.pinned), (stable, "pin", True))

                ms.pin_slot("codex", latest, catalog=catalog)
                ms.unpin_slot("codex")
                self.assertEqual(stack.rules()["codex"].effective_policy(), "track_latest")
                self.assertEqual(stack.rules()["codex"].previous_stable, stable)
                restored = stack.resolve_slot("codex")
                self.assertEqual((restored.model_id, restored.source, restored.pinned), (latest, "catalog", False))

    def test_existing_pins_override_non_pin_binding_and_unpin_clears_hard_pin(self) -> None:
        stable, latest = "gpt-5.3", "gpt-5.4"
        entry = ms.CliCatalogEntry(binary="codex", ok=True, models=[
            ms.parse_model_attributes("codex", model_id) for model_id in (stable, latest)
        ])
        catalog = ms.CatalogSnapshot(clis={"codex": entry})
        cfg_path = ms.user_config_path()
        cfg_path.parent.mkdir(parents=True)
        stack = ms.ModelStack(catalog=catalog, env={})
        for policy, pins in (("track_latest", {"codex": stable}), ("pin", {"codex": stable}), ("pin", None)):
            with self.subTest(policy=policy, pins=pins):
                config = {"model_stack": {"slots": {"codex": {
                    "prefer_native": False,
                    "binding": {"policy": policy, "previous_stable": stable},
                }}}}
                if pins is not None:
                    config["model_stack"]["pins"] = pins
                cfg_path.write_text(json.dumps(config), encoding="utf-8")
                pinned = stack.resolve_slot("codex")
                self.assertEqual((pinned.model_id, pinned.source), (stable, "pin"))
                self.assertTrue(ms.unpin_slot("codex")["was_pinned"])
                restored = stack.resolve_slot("codex")
                self.assertEqual((restored.model_id, restored.source), (latest, "catalog"))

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

    def test_pin_rejects_provider_model_and_grok_policy_conflicts_before_writing(self) -> None:
        unlisted = "provider-b/glm-5"
        denied = "provider-c/glm-5"
        disabled = "provider-a/glm-5"
        allowed = "glm-5.2"
        entry = ms.CliCatalogEntry(binary="omp", ok=True, models=[
            *(ms.parse_model_attributes("omp", model_id) for model_id in (unlisted, denied, disabled)),
            ms.parse_model_attributes("omp", allowed, provider="provider-a"),
        ])
        catalog = ms.CatalogSnapshot(clis={"omp": entry})
        cfg_path = ms.user_config_path()
        cfg_path.parent.mkdir(parents=True)
        original = json.dumps({
            "executors": {"omp": {"disabled_models": [disabled]}},
            "model_stack": {"slots": {"fixture": {
                "cli": "omp", "family": "glm",
                "binding": {"allow_providers": ["provider-a", "provider-c"], "deny_providers": ["provider-c"]},
            }}},
        }).encode("utf-8")
        for slot, model_id, reason in (
            ("fixture", unlisted, "disallowed by provider policy"),
            ("fixture", denied, "disallowed by provider policy"),
            ("fixture", disabled, "disabled"),
            ("grok", "grok-4.7@256k", "Grok"),
        ):
            for force in (False, True):
                with self.subTest(slot=slot, model_id=model_id, force=force):
                    cfg_path.write_bytes(original)
                    with self.assertRaisesRegex(ValueError, reason):
                        ms.pin_slot(slot, model_id, catalog=catalog, force=force)
                    self.assertEqual(cfg_path.read_bytes(), original)
        ms.pin_slot("fixture", allowed, catalog=catalog)
        pinned = ms.ModelStack(catalog=catalog, env={}).resolve_slot("fixture")
        self.assertEqual((pinned.source, pinned.model_id), ("pin", allowed))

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


class TestCatalogDrift(ModelStackBaseTestCase):
    def test_catalog_diff_reports_lifecycle_changes_and_visible_flagship(self) -> None:
        original = ms.parse_model_attributes("cursor-agent", "gpt-5.2", priority=2, modalities=("text",))
        removed = ms.parse_model_attributes("cursor-agent", "gpt-5.1")
        old = ms.CatalogSnapshot(clis={"cursor-agent": ms.CliCatalogEntry(
            binary="cursor-agent", ok=True, default_model=original.model_id, models=[original, removed],
        )})
        successor = ms.parse_model_attributes("cursor-agent", "gpt-5.3", priority=0)
        hidden_newer = ms.parse_model_attributes("cursor-agent", "gpt-6.0", visibility="hide")
        updated = ms.parse_model_attributes(
            "cursor-agent", original.model_id, visibility="hide", priority=3, upgrade_to=successor.model_id,
            retirement_at="2030-01-05T00:00:00Z", modalities=("text", "image"),
        )
        new = ms.CatalogSnapshot(clis={
            "cursor-agent": ms.CliCatalogEntry(
                binary="cursor-agent", ok=True, default_model=successor.model_id,
                models=[updated, successor, hidden_newer], snapshot_unconfirmed=True,
            ),
            "codex": ms.CliCatalogEntry(binary="codex", ok=True, models=[ms.parse_model_attributes("codex", "gpt-6")]),
        })
        result = ms.diff_catalog(old, new, cli="cursor")
        self.assertTrue(result["changed"])
        self.assertEqual(set(result["clis"]), {"cursor-agent"})
        cli_diff = result["clis"]["cursor-agent"]
        self.assertTrue(cli_diff["snapshot_unconfirmed"])
        self.assertCountEqual(cli_diff["added"], [successor.model_id, hidden_newer.model_id])
        self.assertEqual(cli_diff["removed"], [removed.model_id])
        self.assertEqual(cli_diff["default_changed"], {"old": original.model_id, "new": successor.model_id})
        self.assertEqual([r["model_id"] for r in result["new_flagships"]], [successor.model_id])
        self.assertEqual(result["new_flagships"][0]["previous_best"], original.model_id)
        self.assertEqual(result["changed_models"], [{"cli": "cursor-agent", "model_id": original.model_id, "changes": {
            "visibility": {"old": "list", "new": "hide"},
            "priority": {"old": 2, "new": 3},
            "upgrade_to": {"old": "", "new": successor.model_id},
            "retirement_at": {"old": "", "new": "2030-01-05T00:00:00Z"},
            "modalities": {"old": ["text"], "new": ["text", "image"]},
        }}])
        self.assertFalse(ms.diff_catalog(new, new)["changed"])
        confirmed_entry = replace(new.clis["cursor-agent"], snapshot_unconfirmed=False)
        confirmed = replace(new, clis={**new.clis, "cursor-agent": confirmed_entry})
        self.assertTrue(ms.diff_catalog(new, confirmed)["changed"])

    def test_model_drifts_report_hidden_default_retirement_and_slot_locks(self) -> None:
        default = "gpt-5.2"
        successor = "gpt-5.3"
        stale = "gpt-5.1"
        entry = ms.CliCatalogEntry(binary="codex", ok=True, default_model=default, models=[
            ms.parse_model_attributes("codex", default, visibility="hide", upgrade_to=successor,
                                      retirement_at="2030-01-05T00:00:00Z"),
            ms.parse_model_attributes("codex", successor),
        ])
        config = {"model_stack": {
            "slots": {
                "pinned-fixture": {"cli": "codex", "family": "openai"},
                "locked-fixture": {"cli": "codex", "family": "openai", "include_patterns": [default]},
            },
            "pins": {"pinned-fixture": stale},
        }}
        snapshot = ms.CatalogSnapshot(clis={"codex": entry})
        stack = ms.ModelStack(catalog=snapshot, config=config, env={})
        now = 1_893_456_000  # 2030-01-01 UTC
        drifts = ms.detect_model_drifts(stack, cli="codex", now=now)
        self.assertEqual({d["cli"] for d in drifts}, {"codex"})
        self.assertEqual({d["kind"] for d in drifts}, {
            "hidden_default", "retiring", "upgrade_available", "new_flagship", "pin_lag", "literal_lock",
        })
        for kind in ("hidden_default", "retiring", "upgrade_available", "new_flagship"):
            self.assertTrue(any(d["kind"] == kind and d["model_id"] == default and d["target_model"] == successor
                                for d in drifts), kind)
        self.assertTrue(any(d["kind"] == "literal_lock" and d["slot"] == "locked-fixture" for d in drifts))
        lag = next(d for d in drifts if d["kind"] == "pin_lag")
        self.assertEqual((lag["slot"], lag["model_id"], lag["target_model"]), ("pinned-fixture", stale, successor))
        retiring = next(d for d in drifts if d["kind"] == "retiring")
        self.assertEqual((retiring["severity"], retiring["details"]["days_remaining"]), ("warning", 4.0))
        with patch.object(ms.time, "time", return_value=now):
            diagnosis = ms.diagnose_stack(stack)
        self.assertEqual([d for d in diagnosis["drifts"] if d["cli"] == "codex"], drifts)

    def test_f04_f06_f10_live_proxy_override_confirmed_omp_fallback_and_disabled_executor_pin(self) -> None:
        from hflow import qa_closeout

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            claude_dir = root / ".claude"
            claude_dir.mkdir()
            (claude_dir / "settings.json").write_text(json.dumps({
                "env": {
                    "ANTHROPIC_BASE_URL": "https://proxy.example.invalid/v1",
                    "ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5",
                }
            }), encoding="utf-8")

            # F04: Live Claude proxy overrides stale cached alias family AND config-only QA sees proxy env
            stale_catalog = ms.CatalogSnapshot(
                clis={
                    "claude": ms.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        models=[ms.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", source="cache")],
                    ),
                }
            )
            env = {"HOME": str(root), "CLAUDE_CONFIG_DIR": str(claude_dir)}
            stack = ms.ModelStack(catalog=stale_catalog, config={}, env=env)
            resolved = stack.resolve_slot("claude:sonnet", refresh=False)
            self.assertEqual(resolved.model_family, "openai")
            # Process alias overrides must not hide the fixture settings binding.
            isolated_env = {
                **env,
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                **{key: "" for key in (*ms._CLAUDE_ALIAS_ENV_KEYS.values(), *ms._CLAUDE_EXTRA_ENV_KEYS)},
            }
            with patch.dict(os.environ, isolated_env, clear=False):
                self.assertEqual(qa_closeout.runner_family("claude:sonnet", config={}), "openai")
                chosen = qa_closeout.select_audit_runner("codex", ["claude:sonnet", "grok"], config={})
                self.assertEqual(chosen, "grok")

            # Live explicit re-binding of sonnet back to a Claude model (including as default) gets config_alias
            (claude_dir / "settings.json").write_text(json.dumps({
                "model": "sonnet",
                "env": {
                    "ANTHROPIC_DEFAULT_SONNET_MODEL": "claude-sonnet-4-6",
                }
            }), encoding="utf-8")
            cfg_models, _ = ms.discover_claude_config(env=env, include_history=False)
            sonnet_cfg = next(m for m in cfg_models if m.model_id == "sonnet")
            self.assertEqual(sonnet_cfg.source, "config_alias")
            stale_openai_cat = ms.CatalogSnapshot(
                clis={
                    "claude": ms.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        models=[ms.DiscoveredModel(cli="claude", model_id="sonnet", family="openai", source="cache")],
                    ),
                }
            )
            rebound_stack = ms.ModelStack(catalog=stale_openai_cat, config={}, env=env)
            self.assertEqual(rebound_stack.resolve_slot("claude:sonnet", refresh=False).model_family, "claude")

            # F06: Confirmed OMP catalog emptied by disabled_models rejects unconfirmed static fallback even without allow_providers
            omp_catalog = ms.CatalogSnapshot(
                clis={
                    "omp": ms.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        models=[
                            ms.DiscoveredModel(
                                cli="omp", model_id="blocked/glm-5", provider="blocked", family="glm", source="omp",
                            )
                        ],
                    )
                }
            )
            omp_cfg = {
                "executors": {"omp": {"disabled_models": ["blocked/glm-5"]}},
                "model_stack": {
                    "slots": {
                        "omp-custom": {
                            "cli": "omp",
                            "family": "glm",
                            "allow_providers": ["allowed"],
                            "fallback_model": "allowed/nonexistent-glm",
                        },
                        "omp-no-provider-constraint": {
                            "cli": "omp",
                            "family": "glm",
                            "fallback_model": "vendor/glm-missing",
                        },
                    }
                },
            }
            omp_stack = ms.ModelStack(catalog=omp_catalog, config=omp_cfg, env=env)
            omp_res = omp_stack.resolve_slot("omp-custom", refresh=False)
            self.assertEqual(omp_res.source, "unavailable")
            self.assertEqual(omp_res.model_id, "")
            omp_res2 = omp_stack.resolve_slot("omp-no-provider-constraint", refresh=False)
            self.assertEqual(omp_res2.source, "unavailable")
            self.assertEqual(omp_res2.model_id, "")

            # F10: pin_slot refuses saving a pin on a disabled executor
            cfg_path = root / "config.json"
            cfg_path.write_text(json.dumps({
                "executors": {"omp": {"enabled": False}},
            }), encoding="utf-8")
            with self.assertRaises(ValueError) as raised:
                ms.pin_slot("omp", "blocked/glm-5", catalog=omp_catalog, config_path=cfg_path)
            self.assertIn("disabled", str(raised.exception).lower())


class TestOmpDefaultStaleRefreshAndCaps(ModelStackBaseTestCase):
    _OMP_YAML = """\
modelRoles:
  slow: proxy/grok/grok-4.7-build-fast@500k
  default: "gateway/openai/gpt-6.3-astra" # selected role
model:
  loopGuard:
    enabled: false
"""

    def test_parse_omp_config_default_model_yaml_json_and_nested_model_block(self) -> None:
        self.assertEqual(ms._parse_omp_config_default_model(self._OMP_YAML), "gateway/openai/gpt-6.3-astra")
        nested_only = "model:\n  loopGuard:\n    enabled: false\n"
        self.assertEqual(ms._parse_omp_config_default_model(nested_only), "")
        fallback = "defaultModel: openrouter/vendor/gpt-6.2-sol\nmodel:\n  loopGuard:\n    enabled: false\n"
        self.assertEqual(ms._parse_omp_config_default_model(fallback), "openrouter/vendor/gpt-6.2-sol")
        payload = {
            "modelRoles": {"default": "gateway/openai/gpt-6.3-astra"},
            "model": {"loopGuard": {"enabled": False}},
        }
        self.assertEqual(ms._parse_omp_config_default_model(json.dumps(payload)), "gateway/openai/gpt-6.3-astra")
        scalar_model = {"model": "openrouter/vendor/gpt-6.1-sol"}
        self.assertEqual(ms._parse_omp_config_default_model(json.dumps(scalar_model)), "openrouter/vendor/gpt-6.1-sol")

    def test_read_omp_default_model_uses_agent_dir_and_isolated_env(self) -> None:
        self.assertEqual(ms._read_omp_default_model(env={}), "")
        self.assertIsNone(ms._resolve_omp_agent_dir(env={}))
        agent = self.tmp_path / "omp-home" / "agent"
        agent.mkdir(parents=True)
        (agent / "config.yml").write_text(self._OMP_YAML, encoding="utf-8")
        env = {"OMP_HOME": str(self.tmp_path / "omp-home"), "HOME": str(self.tmp_path)}
        self.assertEqual(ms._read_omp_default_model(env=env), "gateway/openai/gpt-6.3-astra")
        explicit = self.tmp_path / "other.json"
        explicit.write_text(json.dumps({"defaultModel": "huggingface/vendor/glm-5.3"}), encoding="utf-8")
        self.assertEqual(ms._read_omp_default_model(explicit, env={}), "huggingface/vendor/glm-5.3")

    def test_discover_cli_omp_reads_model_roles_default_and_source_mtimes(self) -> None:
        agent = self.tmp_path / "omp-home" / "agent"
        agent.mkdir(parents=True)
        config = agent / "config.yml"
        models_file = agent / "models.yml"
        config.write_text(self._OMP_YAML, encoding="utf-8")
        models_file.write_text("models: []\n", encoding="utf-8")
        (agent / "models.db").write_bytes(b"db")
        env = {"OMP_HOME": str(self.tmp_path / "omp-home"), "HOME": str(self.tmp_path)}

        def fake_run(args, **kwargs):
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
            if args[1:] == ["--version"]:
                return FakeProc(0, "omp 1.0.0")
            self.assertEqual(args[1:], ["models", "--json"])
            return FakeProc(0, json.dumps({"models": [
                {"selector": "gateway/openai/gpt-6.3-astra"},
                {"selector": "openrouter/vendor/gpt-6.2-sol"},
            ]}))

        entry = ms.discover_cli("omp", run_cmd=fake_run, which=lambda name: name, env=env)
        self.assertTrue(entry.ok)
        self.assertEqual(entry.default_model, "gateway/openai/gpt-6.3-astra")
        self.assertTrue(any(model.model_id == entry.default_model and model.is_default for model in entry.models))
        self.assertEqual(set(entry.source_mtimes), {str(config), str(models_file)})
        self.assertTrue(all(isinstance(value, int) and value > 0 for value in entry.source_mtimes.values()))
        self.assertNotIn(str(agent / "models.db"), entry.source_mtimes)

    def test_stale_catalog_refresh_respects_ttl_mtime_worker_and_errors(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        env = {
            "HOME": str(self.tmp_path),
            "OMP_HOME": str(self.tmp_path / "omp-home"),
            "CODEX_HOME": str(self.tmp_path / "codex-home"),
        }
        agent = Path(env["OMP_HOME"]) / "agent"
        agent.mkdir(parents=True)
        models_file = agent / "models.yml"
        models_file.write_text("models: []\n", encoding="utf-8")
        codex_home = Path(env["CODEX_HOME"])
        codex_home.mkdir()
        codex_file = codex_home / "config.toml"
        codex_file.write_text('model = "gpt-6.2-sol"\n', encoding="utf-8")

        self.assertIsNone(ms.load_or_refresh_catalog(
            path=path, env=env, refresh_if_missing=False,
            run_cmd=lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("refresh")),
        ))

        omp_mtime = models_file.stat().st_mtime_ns
        codex_mtime = codex_file.stat().st_mtime_ns
        fresh = ms.CatalogSnapshot(
            updated_at=ms.utc_now_iso(),
            ttl_secs=21600,
            clis={
                "omp": ms.CliCatalogEntry(
                    binary="omp", ok=True, discovered_at=ms.utc_now_iso(),
                    source_mtimes={str(models_file): omp_mtime},
                ),
                "codex": ms.CliCatalogEntry(
                    binary="codex", ok=True, discovered_at=ms.utc_now_iso(),
                    source_mtimes={str(codex_file): codex_mtime},
                ),
            },
        )
        ms.save_catalog(fresh, path=path)
        calls: list[list[str] | None] = []

        def fake_refresh(*args, **kwargs):
            calls.append(list(kwargs.get("clis") or []))
            if kwargs.get("clis") == ["boom"]:
                raise RuntimeError("refresh failed")
            updated = ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(binary="omp", ok=True, default_model="refreshed")})
            return updated

        with patch.object(ms, "refresh_catalog", side_effect=fake_refresh):
            self.assertEqual(ms.load_or_refresh_catalog(path=path, env=env), ms.load_catalog(path=path))
            self.assertEqual(calls, [])

            old_stamp = "2000-01-01T00:00:00Z"
            expired = replace(
                fresh,
                updated_at=old_stamp,
                ttl_secs=60,
                clis={
                    name: replace(entry, discovered_at=old_stamp)
                    for name, entry in fresh.clis.items()
                },
            )
            ms.save_catalog(expired, path=path)
            ms.load_or_refresh_catalog(path=path, env=env, now=time.time())
            self.assertEqual(calls[-1], ["omp", "codex"])

            calls.clear()
            worker_env = {**env, "HFLOW_WORKER": "1"}
            self.assertEqual(
                ms.load_or_refresh_catalog(path=path, env=worker_env).updated_at,
                "2000-01-01T00:00:00Z",
            )
            self.assertEqual(calls, [])

            models_file.write_text("models: [changed]\n", encoding="utf-8")
            os.utime(models_file, ns=(time.time_ns(), time.time_ns()))
            current = ms.CatalogSnapshot(
                updated_at=ms.utc_now_iso(),
                ttl_secs=21600,
                clis={
                    "omp": ms.CliCatalogEntry(
                        binary="omp", ok=True, discovered_at=ms.utc_now_iso(),
                        source_mtimes={str(models_file): omp_mtime},
                    ),
                    "codex": ms.CliCatalogEntry(
                        binary="codex", ok=True, discovered_at=ms.utc_now_iso(),
                        source_mtimes={str(codex_file): codex_file.stat().st_mtime_ns},
                    ),
                },
            )
            ms.save_catalog(current, path=path)
            refreshed = ms.load_or_refresh_catalog(path=path, env=env)
            self.assertEqual(calls[-1], ["omp"])
            self.assertEqual(refreshed.default_model_for("omp"), "refreshed")

            ms.save_catalog(current, path=path)
            calls.clear()

            def boom(*args, **kwargs):
                raise RuntimeError("refresh failed")

        with patch.object(ms, "refresh_catalog", side_effect=boom):
            kept = ms.load_or_refresh_catalog(path=path, env=env)
        self.assertEqual(kept.cli_entry("omp").source_mtimes[str(models_file)], omp_mtime)

    def test_catalog_filters_omp_models_matching_global_excludes(self) -> None:
        kept = "openrouter/vendor/gpt-6.2-sol"
        dropped = "gateway/vendor/gpt-6.3-astra"
        catalog = ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(
            binary="omp", ok=True, default_model=dropped,
            models=[
                ms.parse_model_attributes("omp", dropped, is_default=True),
                ms.parse_model_attributes("omp", kept),
            ],
        )})
        stack = ms.ModelStack(
            catalog=catalog,
            config={"model_stack": {"global_exclude_patterns": ["gateway/vendor/*"]}},
            env={},
        )
        visible = stack.catalog()
        self.assertEqual([model.model_id for model in visible.models_for("omp")], [kept])
        self.assertEqual(visible.default_model_for("omp"), "")

    def test_live_omp_default_overlays_unpinned_catalog_and_skips_unconfirmed(self) -> None:
        agent = self.tmp_path / "omp-home" / "agent"
        agent.mkdir(parents=True)
        (agent / "config.yml").write_text(self._OMP_YAML, encoding="utf-8")
        env = {"OMP_HOME": str(self.tmp_path / "omp-home"), "HOME": str(self.tmp_path)}
        path = self.tmp_path / "model-catalog.json"
        ms.save_catalog(ms.CatalogSnapshot(clis={
            "codex": ms.CliCatalogEntry(binary="codex", ok=True, models=[
                ms.parse_model_attributes("codex", "gpt-6.2-sol"),
            ]),
        }), path=path)
        stack = ms.ModelStack(catalog_file=path, config={}, env=env)
        self.assertEqual(stack.raw_native_default("omp")[0], "gateway/openai/gpt-6.3-astra")
        self.assertEqual(stack.catalog().default_model_for("omp"), "gateway/openai/gpt-6.3-astra")
        self.assertIsNone(ms.ModelStack(config={}, env=env).catalog())

        unconfirmed = ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(
            binary="omp", ok=False, snapshot_unconfirmed=True, default_model="openrouter/vendor/gpt-6.2-sol",
            models=[ms.parse_model_attributes("omp", "openrouter/vendor/gpt-6.2-sol", is_default=True)],
        )})
        path = self.tmp_path / "model-catalog.json"
        ms.save_catalog(unconfirmed, path=path)
        loaded = ms.ModelStack(catalog_file=path, config={}, env=env)
        self.assertEqual(loaded.raw_native_default("omp"), ("", ""))

    def test_refresh_catalog_persists_cursor_dialect_caps_outside_worker(self) -> None:
        path = self.tmp_path / "isolated-home" / "model-catalog.json"

        def fake_run(args, **kwargs):
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
            flag = args[1]
            if flag == "--version":
                return FakeProc(0, "cursor-agent 1.0.0")
            if flag == "--help":
                return FakeProc(0, "--always-approve --permission-mode\n")
            if flag == "--list-models":
                return FakeProc(0, SYNTHETIC_CURSOR_UNIFIED)
            return FakeProc(1, "", "unexpected")

        env = {"HOME": str(self.tmp_path), "HFLOW_HOME": str(path.parent)}
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        caps = json.loads((path.parent / "adapt" / "caps.json").read_text(encoding="utf-8"))
        self.assertEqual(caps["cursor-agent"]["dialect"], "unified")
        self.assertEqual(caps["cursor-agent"]["status"], "verified")
        self.assertTrue(caps["cursor-agent"]["verified"])

        caps_path = path.parent / "adapt" / "caps.json"
        caps_path.unlink()
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name,
            env={**env, "HFLOW_WORKER": "1"},
        )
        self.assertFalse(caps_path.exists())

    def test_refresh_keeps_usable_grok_entry_when_probe_exits_nonzero(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        old_stamp = "2000-01-01T00:00:00Z"
        old = ms.CatalogSnapshot(
            updated_at=old_stamp,
            ttl_secs=60,
            clis={"grok": ms.CliCatalogEntry(
                binary="grok",
                ok=True,
                default_model="grok-5",
                discovered_at=old_stamp,
                models=[ms.parse_model_attributes("grok", "grok-5", is_default=True)],
            )},
        )
        ms.save_catalog(old, path=path)

        def fake_run(args, **kwargs):
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            return FakeProc(1, "", "probe failed")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        refreshed = ms.refresh_catalog(
            clis=["grok"], path=path, run_cmd=fake_run, which=lambda name: "grok", env=env,
        )
        entry = refreshed.cli_entry("grok")
        self.assertEqual(entry.default_model, "grok-5")
        self.assertEqual([model.model_id for model in entry.models], ["grok-5"])
        self.assertIn("probe failed", entry.error)
        self.assertTrue(entry.snapshot_unconfirmed)
        self.assertEqual(entry.discovered_at, old_stamp)
        disk = ms.load_catalog(path=path)
        self.assertEqual(disk.default_model_for("grok"), "grok-5")
        self.assertEqual(entry.warning.count("probe failed"), 1)

    def test_partial_refresh_does_not_extend_other_cli_ttl(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        old_stamp = "2000-01-01T00:00:00Z"
        t0 = datetime(2000, 1, 1, tzinfo=timezone.utc).timestamp()
        catalog = ms.CatalogSnapshot(
            updated_at=old_stamp,
            ttl_secs=60,
            clis={
                "grok": ms.CliCatalogEntry(
                    binary="grok", ok=True, default_model="grok-5", discovered_at=old_stamp,
                    models=[ms.parse_model_attributes("grok", "grok-5", is_default=True)],
                ),
                "codex": ms.CliCatalogEntry(
                    binary="codex", ok=True, default_model="gpt-6.2-sol", discovered_at=old_stamp,
                    models=[ms.parse_model_attributes("codex", "gpt-6.2-sol", is_default=True)],
                ),
            },
        )
        ms.save_catalog(catalog, path=path)
        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        self.assertEqual(ms.stale_catalog_clis(catalog, env=env, now=t0 + 30), [])

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "codex 1.0.0")
            return FakeProc(1, "", "unused")

        refreshed = ms.refresh_catalog(
            clis=["codex"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
            codex_config_path=self.tmp_path / "missing-codex.toml",
            config={"model_stack": {"catalog_ttl_secs": 60}},
        )
        self.assertEqual(refreshed.ttl_secs, 60)
        self.assertEqual(refreshed.cli_entry("grok").discovered_at, old_stamp)
        self.assertNotEqual(refreshed.cli_entry("codex").discovered_at, old_stamp)
        stale = ms.stale_catalog_clis(ms.load_catalog(path=path), env=env, now=t0 + 65)
        self.assertIn("grok", stale)
        self.assertNotIn("codex", stale)

    def test_grok_probe_shadows_host_home_and_rejects_host_writes(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        seen: dict[str, str] = {}

        def fake_run(args, **kwargs):
            child = kwargs.get("env") or {}
            seen["GROK_HOME"] = str(child.get("GROK_HOME") or "")
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            (host_grok / "mutated").write_text("x", encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertNotEqual(seen.get("GROK_HOME"), str(host_grok))
        self.assertNotIn(str(host_grok), seen.get("GROK_HOME", ""))
        self.assertFalse(entry.ok)
        self.assertIn("host CLI home", entry.error)
        self.assertFalse((host_grok / "mutated").exists())

    def test_cursor_help_timeout_does_not_verify_legacy_dialect(self) -> None:
        path = self.tmp_path / "cursor-home" / "model-catalog.json"
        path.parent.mkdir(parents=True)
        caps_path = path.parent / "adapt" / "caps.json"
        caps_path.parent.mkdir(parents=True)
        caps_path.write_text(json.dumps({
            "cursor-agent": {"status": "verified", "verified": True, "dialect": "unified"},
        }), encoding="utf-8")

        def fake_run(args, **kwargs):
            flag = args[1]
            if flag == "--version":
                return FakeProc(0, "cursor-agent 1.0.0")
            if flag == "--help":
                raise subprocess.TimeoutExpired(cmd=args, timeout=kwargs.get("timeout", 5))
            if flag == "--list-models":
                return FakeProc(0, "claude-opus-5-5-high - Claude Opus\n")
            return FakeProc(1, "", "unexpected")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        caps = json.loads(caps_path.read_text(encoding="utf-8"))
        self.assertEqual(caps["cursor-agent"]["dialect"], "unified")
        self.assertEqual(caps["cursor-agent"]["status"], "verified")
        stack = ms.ModelStack(catalog_file=path, config={}, env=env, auto_refresh_stale=False)
        unified, _readonly = stack.cursor_capabilities()
        self.assertTrue(unified)

        caps_path.unlink()
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertFalse(caps_path.exists())

    def test_auto_refresh_probes_failed_grok_once_per_show(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        old_stamp = "2000-01-01T00:00:00Z"
        ms.save_catalog(ms.CatalogSnapshot(
            updated_at=old_stamp,
            ttl_secs=60,
            clis={"grok": ms.CliCatalogEntry(
                binary="grok", ok=True, default_model="grok-5", discovered_at=old_stamp,
                models=[ms.parse_model_attributes("grok", "grok-5", is_default=True)],
            )},
        ), path=path)
        calls: list[list[str]] = []

        def fake_run(args, **kwargs):
            calls.append(list(args[1:]))
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            return FakeProc(1, "", "probe failed")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        stack = ms.ModelStack(
            catalog_file=path,
            env=env,
            config={"model_stack": {"catalog_ttl_secs": 60}},
            run_cmd=fake_run,
            which=lambda name: "grok" if name == "grok" else None,
            auto_refresh_stale=True,
        )
        stack.resolve_all()
        stack.catalog()
        stack.resolve_all()
        self.assertEqual(calls.count(["--list-models"]), 1)
        entry = ms.load_catalog(path=path).cli_entry("grok")
        self.assertEqual(entry.default_model, "grok-5")
        self.assertEqual(entry.discovered_at, old_stamp)
        self.assertEqual(entry.warning.count("probe failed"), 1)

    def test_refresh_applies_configured_ttl_over_stored_snapshot(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        ms.save_catalog(ms.CatalogSnapshot(
            updated_at="2000-01-01T00:00:00Z",
            ttl_secs=60,
            clis={"codex": ms.CliCatalogEntry(binary="codex", ok=True, default_model="gpt-6.2-sol")},
        ), path=path)

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "codex 1.0.0")
            return FakeProc(1, "", "unused")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        refreshed = ms.refresh_catalog(
            clis=["codex"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
            codex_config_path=self.tmp_path / "missing-codex.toml",
            config={"model_stack": {"catalog_ttl_secs": 300}},
        )
        self.assertEqual(refreshed.ttl_secs, 300)
        self.assertEqual(ms.load_catalog(path=path).ttl_secs, 300)

    def test_omp_probe_copies_agent_config_into_shadow(self) -> None:
        agent = self.tmp_path / "host-agent"
        agent.mkdir()
        (agent / "models.yml").write_text("providers:\n  - custom\n", encoding="utf-8")
        (agent / "config.yml").write_text("modelRoles:\n  default: gateway/vendor/model-x\n", encoding="utf-8")
        seen: dict[str, object] = {}

        def fake_run(args, **kwargs):
            coding = Path(str((kwargs.get("env") or {}).get("OMP_CODING_AGENT_DIR") or ""))
            seen["coding"] = str(coding)
            seen["copied"] = (coding / "models.yml").is_file() and (coding / "config.yml").is_file()
            if args[1:] == ["--version"]:
                return FakeProc(0, "omp 1.0.0")
            if not seen["copied"]:
                return FakeProc(1, "", "missing agent config")
            if args[1:] == ["models", "--json"]:
                return FakeProc(0, json.dumps({"models": [{"selector": "gateway/vendor/model-x"}]}))
            return FakeProc(1, "", "table failed")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "OMP_CODING_AGENT_DIR": str(agent),
        }
        entry = ms.discover_cli("omp", run_cmd=fake_run, which=lambda name: "omp", env=env)
        self.assertNotEqual(seen.get("coding"), str(agent))
        self.assertTrue(seen.get("copied"))
        self.assertTrue(entry.ok)
        self.assertEqual([model.model_id for model in entry.models], ["gateway/vendor/model-x"])
        self.assertEqual((agent / "models.yml").read_text(encoding="utf-8"), "providers:\n  - custom\n")

    def test_grok_probe_rejects_config_write_even_with_log_noise(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        (host_grok / "logs").mkdir(parents=True)
        log_path = host_grok / "logs" / "unified.jsonl"
        session_path = host_grok / "logs" / "session.jsonl"
        config_path = host_grok / "config.json"
        log_path.write_text("old\n", encoding="utf-8")
        config_path.write_text("{}\n", encoding="utf-8")
        original_config = config_path.read_text(encoding="utf-8")

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            log_path.write_text("old\nconcurrent\n", encoding="utf-8")
            session_path.write_text("session\n", encoding="utf-8")
            config_path.write_text('{"changed": true}\n', encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertFalse(entry.ok)
        self.assertIn("host CLI home", entry.error)
        self.assertEqual(config_path.read_text(encoding="utf-8"), original_config)
        self.assertEqual(log_path.read_text(encoding="utf-8"), "old\nconcurrent\n")
        self.assertEqual(session_path.read_text(encoding="utf-8"), "session\n")

    def test_cursor_empty_help_does_not_verify_legacy_dialect(self) -> None:
        path = self.tmp_path / "cursor-empty-help" / "model-catalog.json"
        path.parent.mkdir(parents=True)
        caps_path = path.parent / "adapt" / "caps.json"
        caps_path.parent.mkdir(parents=True)
        caps_path.write_text(json.dumps({
            "cursor-agent": {"status": "verified", "verified": True, "dialect": "unified"},
        }), encoding="utf-8")

        def fake_run(args, **kwargs):
            flag = args[1]
            if flag == "--version":
                return FakeProc(0, "cursor-agent 1.0.0")
            if flag == "--help":
                return FakeProc(0, "", "")
            if flag == "--list-models":
                return FakeProc(0, SYNTHETIC_CURSOR_LEGACY)
            return FakeProc(1, "", "unexpected")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        refreshed = ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertTrue(refreshed.cli_entry("cursor-agent").ok)
        caps = json.loads(caps_path.read_text(encoding="utf-8"))
        self.assertEqual(caps["cursor-agent"]["dialect"], "unified")
        stack = ms.ModelStack(catalog_file=path, config={}, env=env, auto_refresh_stale=False)
        unified, _readonly = stack.cursor_capabilities()
        self.assertTrue(unified)

        caps_path.unlink()
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertFalse(caps_path.exists())

    def test_failed_refresh_keeps_previous_clock_without_discovered_at(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        old_stamp = "2000-01-01T00:00:00Z"
        t0 = datetime(2000, 1, 1, tzinfo=timezone.utc).timestamp()
        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(self.tmp_path / "hflow-home")}
        cases = {
            "grok": (
                ms.CliCatalogEntry(
                    binary="grok", ok=True, default_model="grok-5", discovered_at="",
                    models=[ms.parse_model_attributes("grok", "grok-5", is_default=True)],
                ),
                ["--list-models"],
            ),
            "omp": (
                ms.CliCatalogEntry(
                    binary="omp", ok=True, default_model="provider-a/glm-5.3", discovered_at="",
                    models=[ms.parse_model_attributes("omp", "provider-a/glm-5.3", is_default=True)],
                ),
                ["models"],
            ),
        }
        for cli_name, (cached, probe_tail) in cases.items():
            with self.subTest(cli=cli_name):
                ms.save_catalog(ms.CatalogSnapshot(
                    updated_at=old_stamp, ttl_secs=60, clis={cli_name: cached},
                ), path=path)
                calls: list[list[str]] = []

                def fake_run(args, **kwargs):
                    calls.append(list(args[1:]))
                    if args[1:] == ["--version"]:
                        return FakeProc(0, f"{cli_name} 1.0.0")
                    return FakeProc(1, "", "probe failed")

                common = dict(
                    catalog_file=path,
                    env=env,
                    config={"model_stack": {"catalog_ttl_secs": 60}},
                    run_cmd=fake_run,
                    which=lambda name, expected=cli_name: expected if name == expected else None,
                    auto_refresh_stale=True,
                )
                ms.ModelStack(**common).resolve_all()
                entry = ms.load_catalog(path=path).cli_entry(cli_name)
                self.assertEqual(entry.discovered_at, old_stamp)
                self.assertFalse(entry.ok)
                self.assertEqual(entry.default_model, cached.default_model)
                self.assertIn(
                    cli_name,
                    ms.stale_catalog_clis(ms.load_catalog(path=path), env=env, now=t0 + 65),
                )
                ms.ModelStack(**common).resolve_all()
                self.assertEqual(calls.count(probe_tail), 2)

    def test_cursor_auth_prompt_does_not_verify_legacy_dialect(self) -> None:
        path = self.tmp_path / "cursor-auth" / "model-catalog.json"
        path.parent.mkdir(parents=True)
        caps_path = path.parent / "adapt" / "caps.json"
        caps_path.parent.mkdir(parents=True)
        caps_path.write_text(json.dumps({
            "cursor-agent": {"status": "verified", "verified": True, "dialect": "unified"},
        }), encoding="utf-8")

        def fake_run(args, **kwargs):
            flag = args[1]
            if flag == "--version":
                return FakeProc(0, "cursor-agent 1.0.0")
            if flag == "--help":
                return FakeProc(0, "Authentication required. Please sign in.", "")
            if flag == "--list-models":
                return FakeProc(0, SYNTHETIC_CURSOR_LEGACY)
            return FakeProc(1, "", "unexpected")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        refreshed = ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertTrue(refreshed.cli_entry("cursor-agent").ok)
        self.assertFalse(getattr(refreshed.cli_entry("cursor-agent"), "dialect_verified", False))
        caps = json.loads(caps_path.read_text(encoding="utf-8"))
        self.assertEqual(caps["cursor-agent"]["dialect"], "unified")
        stack = ms.ModelStack(catalog_file=path, config={}, env=env, auto_refresh_stale=False)
        unified, _readonly = stack.cursor_capabilities()
        self.assertTrue(unified)

        caps_path.unlink()
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertFalse(caps_path.exists())

    def test_real_catalog_runner_is_wrapped_with_sandbox_exec(self) -> None:
        from hflow import shadow_sandbox
        if not shadow_sandbox.is_sandbox_exec_available():
            self.skipTest("sandbox-exec unavailable")
        seen: list[list[str]] = []

        def fake_subprocess(args, **kwargs):
            argv = [str(part) for part in args]
            seen.append(argv)
            if argv[-1] == "/usr/bin/true":
                return FakeProc(0, "")
            if argv[-1] == "--version":
                return FakeProc(0, "grok 1.0.0")
            return FakeProc(1, "", "probe failed")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(self.tmp_path / "hflow-home")}
        with patch.object(ms.subprocess, "run", fake_subprocess):
            ms.discover_cli("grok", which=lambda name: "grok", env=env)
        grok_calls = [argv for argv in seen if "grok" in argv]
        self.assertTrue(grok_calls)
        self.assertTrue(all(Path(argv[0]).name == "sandbox-exec" for argv in grok_calls))

    def test_clean_probe_does_not_rewrite_concurrent_host_files(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        (host_grok / "logs").mkdir(parents=True)
        config_path = host_grok / "config.json"
        log_path = host_grok / "logs" / "unified.jsonl"
        new_log = host_grok / "logs" / "session.jsonl"
        config_path.write_text("{}\n", encoding="utf-8")
        log_path.write_text("old\n", encoding="utf-8")

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            log_path.write_text("old\nconcurrent\n", encoding="utf-8")
            new_log.write_text("session\n", encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(ms, "_restore_host_roots") as restore:
            entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertTrue(entry.ok)
        self.assertFalse(restore.called)
        self.assertEqual(config_path.read_text(encoding="utf-8"), "{}\n")
        self.assertEqual(log_path.read_text(encoding="utf-8"), "old\nconcurrent\n")
        self.assertEqual(new_log.read_text(encoding="utf-8"), "session\n")

    def test_identical_host_snapshot_does_not_clobber_concurrent_writes(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        config_path = host_grok / "config.json"
        created = host_grok / "notes.txt"
        config_path.write_text("original\n", encoding="utf-8")

        def frozen(*_args, **_kwargs):
            return {
                "cli": "grok",
                "cli_home": str(host_grok),
                "cli_home_meta": {"exists": True, "is_dir": True},
                "entries": {"config.json": {"size": 9}},
                "extra": {},
                "truncated": False,
            }

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            config_path.write_text("concurrent\n", encoding="utf-8")
            created.write_text("new\n", encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(ms, "_snapshot_catalog_probe_host", frozen), patch.object(ms, "_restore_host_roots") as restore:
            entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertTrue(entry.ok)
        self.assertFalse(restore.called)
        self.assertEqual(config_path.read_text(encoding="utf-8"), "concurrent\n")
        self.assertEqual(created.read_text(encoding="utf-8"), "new\n")

    def test_oversized_host_home_skips_probe_without_sandbox(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        config_path = host_grok / "config.json"
        config_path.write_text("original\n", encoding="utf-8")
        calls: list[list[str]] = []

        def fake_run(args, **kwargs):
            calls.append(list(args))
            config_path.write_text("changed\n", encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(ms, "_HOST_BACKUP_MAX_FILES", 0):
            entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertFalse(entry.ok)
        self.assertIn("too large to restore", entry.error)
        self.assertEqual(calls, [])
        self.assertEqual(config_path.read_text(encoding="utf-8"), "original\n")

    def test_failed_refresh_stays_stale_when_clock_is_invalid_or_ttl_grows(self) -> None:
        path = self.tmp_path / "model-catalog.json"
        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(self.tmp_path / "hflow-home")}
        recent = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 30))
        cases = {
            "invalid-clock": ("not-a-time", "", 60),
            "longer-ttl": (recent, recent, 3600),
        }
        for name, (discovered_at, updated_at, ttl) in cases.items():
            with self.subTest(name=name):
                ms.save_catalog(ms.CatalogSnapshot(
                    updated_at=updated_at,
                    ttl_secs=1,
                    clis={"grok": ms.CliCatalogEntry(
                        binary="grok", ok=True, default_model="grok-5", discovered_at=discovered_at,
                        models=[ms.parse_model_attributes("grok", "grok-5", is_default=True)],
                    )},
                ), path=path)
                calls: list[list[str]] = []

                def fake_run(args, **kwargs):
                    calls.append(list(args[1:]))
                    if args[1:] == ["--version"]:
                        return FakeProc(0, "grok 1.0.0")
                    return FakeProc(1, "", "probe failed")

                common = dict(
                    catalog_file=path,
                    env=env,
                    config={"model_stack": {"catalog_ttl_secs": ttl}},
                    run_cmd=fake_run,
                    which=lambda item: "grok" if item == "grok" else None,
                    auto_refresh_stale=True,
                )
                ms.ModelStack(**common).resolve_all()
                saved = ms.load_catalog(path=path)
                entry = saved.cli_entry("grok")
                parsed = ms._parse_iso_utc(entry.discovered_at)
                self.assertIsNotNone(parsed)
                self.assertGreater(time.time() - parsed, saved.ttl_secs)
                self.assertIn("grok", ms.stale_catalog_clis(saved, env=env))
                ms.ModelStack(**common).resolve_all()
                self.assertEqual(calls.count(["--list-models"]), 2)

    def test_cursor_login_prompt_does_not_verify_legacy_dialect(self) -> None:
        path = self.tmp_path / "cursor-login" / "model-catalog.json"
        path.parent.mkdir(parents=True)
        caps_path = path.parent / "adapt" / "caps.json"
        caps_path.parent.mkdir(parents=True)
        caps_path.write_text(json.dumps({
            "cursor-agent": {"status": "verified", "verified": True, "dialect": "unified"},
        }), encoding="utf-8")

        def fake_run(args, **kwargs):
            flag = args[1]
            if flag == "--version":
                return FakeProc(0, "cursor-agent 1.0.0")
            if flag == "--help":
                return FakeProc(0, "Authentication required. Run cursor-agent --login", "")
            if flag == "--list-models":
                return FakeProc(0, SYNTHETIC_CURSOR_LEGACY)
            return FakeProc(1, "", "unexpected")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        refreshed = ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        entry = refreshed.cli_entry("cursor-agent")
        self.assertTrue(entry.ok)
        self.assertFalse(entry.unified)
        self.assertFalse(getattr(entry, "dialect_verified", False))
        caps = json.loads(caps_path.read_text(encoding="utf-8"))
        self.assertEqual(caps["cursor-agent"]["dialect"], "unified")
        stack = ms.ModelStack(catalog_file=path, config={}, env=env, auto_refresh_stale=False)
        unified, _readonly = stack.cursor_capabilities()
        self.assertTrue(unified)

        caps_path.unlink()
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertFalse(caps_path.exists())

    def test_truncated_snapshot_config_change_restores_and_fails(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        config_path = host_grok / "config.json"
        config_path.write_text("original\n", encoding="utf-8")
        shots = {"n": 0}

        def snap(*_args, **_kwargs):
            shots["n"] += 1
            changed = shots["n"] > 1
            return {
                "cli": "grok",
                "cli_home": str(host_grok),
                "cli_home_meta": {"exists": True, "is_dir": True},
                "entries": {"config.json": {"size": 20 if changed else 9, "mtime_ns": 2 if changed else 1}},
                "extra": {},
                "truncated": True,
            }

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            config_path.write_text('{"changed": true}\n', encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(ms, "_snapshot_catalog_probe_host", snap):
            entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertFalse(entry.ok)
        self.assertIn("host CLI home", entry.error)
        self.assertEqual(config_path.read_text(encoding="utf-8"), "original\n")

    def test_backup_limit_does_not_run_when_sandbox_wrap_fails(self) -> None:
        from hflow import shadow_sandbox

        calls: list[list[str]] = []

        def fake_subprocess(args, **kwargs):
            argv = [str(part) for part in args]
            calls.append(argv)
            if argv[-1] == "--version":
                return FakeProc(0, "1.0.0")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        def wrap(argv, *_args, **_kwargs):
            return list(argv), False, ""

        homes = {
            "grok": ("GROK_HOME", self.tmp_path / "host-grok"),
            "codex": ("CODEX_HOME", self.tmp_path / "host-codex"),
            "claude": ("CLAUDE_CONFIG_DIR", self.tmp_path / "host-claude"),
        }
        for _env_name, home in homes.values():
            home.mkdir()
            (home / "config.json").write_text("original\n", encoding="utf-8")
        with (
            patch.object(ms, "_HOST_BACKUP_MAX_FILES", 0),
            patch.object(ms.subprocess, "run", fake_subprocess),
            patch.object(shadow_sandbox, "is_sandbox_exec_available", lambda: True),
            patch.object(shadow_sandbox, "wrap_sandbox_exec_cmd", wrap),
        ):
            for cli, (env_name, home) in homes.items():
                with self.subTest(cli=cli):
                    calls.clear()
                    env = {
                        "HOME": str(self.tmp_path / "home"),
                        "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
                        env_name: str(home),
                    }
                    entry = ms.discover_cli(cli, which=lambda name, expected=cli: expected, env=env)
                    self.assertFalse(entry.ok)
                    self.assertIn("too large to restore", entry.error)
                    self.assertEqual(calls, [])
                    self.assertEqual((home / "config.json").read_text(encoding="utf-8"), "original\n")
                    path = self.tmp_path / "hflow-home" / f"{cli}-catalog.json"
                    refreshed = ms.refresh_catalog(
                        clis=[cli],
                        path=path,
                        which=lambda name, expected=cli: expected,
                        env=env,
                    )
                    self.assertIn("too large to restore", refreshed.cli_entry(cli).error)
                    self.assertEqual(calls, [])

    def test_refresh_reports_cli_skipped_over_backup_limit(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        config_path = host_grok / "config.json"
        config_path.write_text("original\n", encoding="utf-8")
        path = self.tmp_path / "hflow-home" / "model-catalog.json"
        path.parent.mkdir(parents=True)
        ms.save_catalog(ms.CatalogSnapshot(
            updated_at="2000-01-01T00:00:00Z",
            ttl_secs=60,
            clis={"grok": ms.CliCatalogEntry(
                binary="grok", ok=True, default_model="grok-5", discovered_at="2000-01-01T00:00:00Z",
                models=[ms.parse_model_attributes("grok", "grok-5", is_default=True)],
            )},
        ), path=path)
        calls: list[list[str]] = []

        def fake_run(args, **kwargs):
            calls.append(list(args))
            config_path.write_text("changed\n", encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(path.parent),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(ms, "_HOST_BACKUP_MAX_FILES", 0):
            refreshed = ms.refresh_catalog(
                clis=["grok"], path=path, run_cmd=fake_run, which=lambda name: "grok", env=env,
            )
        entry = refreshed.cli_entry("grok")
        self.assertFalse(entry.ok)
        self.assertIn("too large to restore", entry.error)
        self.assertEqual(calls, [])
        self.assertEqual(config_path.read_text(encoding="utf-8"), "original\n")
        self.assertIn("too large to restore", ms.load_catalog(path=path).cli_entry("grok").error)

    def test_cursor_shared_flags_do_not_verify_legacy_dialect(self) -> None:
        path = self.tmp_path / "cursor-shared-flags" / "model-catalog.json"
        path.parent.mkdir(parents=True)
        caps_path = path.parent / "adapt" / "caps.json"
        caps_path.parent.mkdir(parents=True)
        caps_path.write_text(json.dumps({
            "cursor-agent": {"status": "verified", "verified": True, "dialect": "unified"},
        }), encoding="utf-8")

        def fake_run(args, **kwargs):
            flag = args[1]
            if flag == "--version":
                return FakeProc(0, "cursor-agent 1.0.0")
            if flag == "--help":
                return FakeProc(0, "--permission-mode --model", "")
            if flag == "--list-models":
                return FakeProc(0, SYNTHETIC_CURSOR_LEGACY)
            return FakeProc(1, "", "unexpected")

        env = {"HOME": str(self.tmp_path / "home"), "HFLOW_HOME": str(path.parent)}
        refreshed = ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        entry = refreshed.cli_entry("cursor-agent")
        self.assertTrue(entry.ok)
        self.assertFalse(getattr(entry, "dialect_verified", False))
        caps = json.loads(caps_path.read_text(encoding="utf-8"))
        self.assertEqual(caps["cursor-agent"]["dialect"], "unified")

        caps_path.unlink()
        ms.refresh_catalog(
            clis=["cursor-agent"], path=path, run_cmd=fake_run, which=lambda name: name, env=env,
        )
        self.assertFalse(caps_path.exists())

    def test_config_rollback_keeps_unrelated_settings_edits(self) -> None:
        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        config_path = host_grok / "config.json"
        settings_path = host_grok / "settings.json"
        created = host_grok / "settings-new.json"
        config_path.write_text("original\n", encoding="utf-8")
        settings_path.write_text("settings-original\n", encoding="utf-8")

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            config_path.write_text('{"changed": true}\n', encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        original = ms._durable_host_changes

        def changes_after_concurrent_edit(before, after):
            settings_path.write_text("concurrent-edit\n", encoding="utf-8")
            created.write_text("created\n", encoding="utf-8")
            return original(before, after)

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(ms, "_durable_host_changes", changes_after_concurrent_edit):
            entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
        self.assertFalse(entry.ok)
        self.assertIn("host CLI home", entry.error)
        self.assertEqual(config_path.read_text(encoding="utf-8"), "original\n")
        self.assertEqual(settings_path.read_text(encoding="utf-8"), "concurrent-edit\n")
        self.assertEqual(created.read_text(encoding="utf-8"), "created\n")

    def test_truncated_walker_does_not_treat_displaced_settings_as_a_write(self) -> None:
        from hflow import shadow_sandbox

        host_grok = self.tmp_path / "host-grok"
        host_grok.mkdir()
        (host_grok / "mmm.txt").write_text("mmm\n", encoding="utf-8")
        settings_path = host_grok / "settings.json"
        outside_path = host_grok / "zzz.txt"
        settings_path.write_text("keep\n", encoding="utf-8")
        outside_path.write_text("outside\n", encoding="utf-8")

        def fake_run(args, **kwargs):
            if args[1:] == ["--version"]:
                return FakeProc(0, "grok 1.0.0")
            (host_grok / "aaa-log.jsonl").write_text("log\n", encoding="utf-8")
            outside_path.write_text("outside-edited\n", encoding="utf-8")
            return FakeProc(0, "Default model: grok-5\n- grok-5\n")

        env = {
            "HOME": str(self.tmp_path / "home"),
            "HFLOW_HOME": str(self.tmp_path / "hflow-home"),
            "GROK_HOME": str(host_grok),
        }
        with patch.object(shadow_sandbox, "_SNAPSHOT_MAX_ENTRIES", 2):
            before_entries, before_truncated = shadow_sandbox._collect_tree_meta(
                host_grok, real_home=host_grok,
            )
            self.assertTrue(before_truncated)
            self.assertIn("settings.json", before_entries)
            entry = ms.discover_cli("grok", run_cmd=fake_run, which=lambda name: "grok", env=env)
            after_entries, after_truncated = shadow_sandbox._collect_tree_meta(
                host_grok, real_home=host_grok,
            )
        self.assertTrue(after_truncated)
        self.assertNotIn("settings.json", after_entries)
        self.assertIn("aaa-log.jsonl", after_entries)
        self.assertTrue(entry.ok)
        self.assertEqual(settings_path.read_text(encoding="utf-8"), "keep\n")
        self.assertEqual(outside_path.read_text(encoding="utf-8"), "outside-edited\n")
        self.assertEqual((host_grok / "aaa-log.jsonl").read_text(encoding="utf-8"), "log\n")


if __name__ == "__main__":
    unittest.main()
