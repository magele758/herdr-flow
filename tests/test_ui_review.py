"""Offline unit tests for multimodal UI visual review and anti-flake gate policy."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import struct
import subprocess
import tempfile
import unittest
from unittest import mock
import zlib

from hflow import model_stack, selftest, ui_review
from hflow.contracts import (
    ENV_HFLOW_ACTOR,
    ENV_HFLOW_ATTEMPT_ID,
    ENV_HFLOW_ROLE,
    ENV_HFLOW_RUN_ID,
    ENV_HFLOW_TASK_ID,
    ENV_HFLOW_UI_VERIFY_EFFORT,
    ENV_HFLOW_UI_VERIFY_MODEL,
    ENV_HFLOW_UI_VERIFY_REVIEWER,
    ENV_HFLOW_WORKER,
    RunnerHealth,
    UiVerifyPolicy,
)


# ---------------------------------------------------------------------------
# Pure-stdlib synthetic PNG & fake runner helpers
# ---------------------------------------------------------------------------


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def _paeth_predictor(a: int, b: int, c: int) -> int:
    p = a + b - c
    pa = abs(p - a)
    pb = abs(p - b)
    pc = abs(p - c)
    if pa <= pb and pa <= pc:
        return a
    if pb <= pc:
        return b
    return c


def _apply_png_filter(row: bytes, prev: bytes, filter_type: int, bpp: int) -> bytes:
    n = len(row)
    if filter_type == 0:
        return bytes([0]) + row
    out = bytearray(n + 1)
    out[0] = filter_type
    if filter_type == 1:
        for i in range(n):
            a = row[i - bpp] if i >= bpp else 0
            out[i + 1] = (row[i] - a) & 0xFF
    elif filter_type == 2:
        for i in range(n):
            out[i + 1] = (row[i] - prev[i]) & 0xFF
    elif filter_type == 3:
        for i in range(n):
            a = row[i - bpp] if i >= bpp else 0
            b = prev[i]
            out[i + 1] = (row[i] - ((a + b) >> 1)) & 0xFF
    elif filter_type == 4:
        for i in range(n):
            a = row[i - bpp] if i >= bpp else 0
            b = prev[i]
            c = prev[i - bpp] if i >= bpp else 0
            out[i + 1] = (row[i] - _paeth_predictor(a, b, c)) & 0xFF
    else:
        raise ValueError(f"Unsupported filter_type {filter_type}")
    return bytes(out)


def _make_png_bytes(
    width: int,
    height: int,
    *,
    color_type: int = 2,
    filter_type: int = 0,
    solid_rgb: tuple[int, int, int] | None = (255, 255, 255),
    alpha: int = 255,
) -> bytes:
    """Synthesize a valid PNG across color types 0/2/3/4/6 and filter types 0..4."""
    channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}[color_type]
    bpp = channels
    palette_chunk = b""
    if color_type == 3:
        # 4-entry palette: white, red, blue, green
        palette = bytes([255, 255, 255, 220, 20, 20, 20, 80, 220, 20, 180, 60])
        palette_chunk = _png_chunk(b"PLTE", palette)

    raw_rows: list[bytes] = []
    prev = bytes(width * bpp)
    for y in range(height):
        row = bytearray(width * bpp)
        for x in range(width):
            if solid_rgb is not None:
                r, g, b = solid_rgb
                idx = 0
            else:
                # 4-quadrant UI-like diverse blocks
                if y < height // 2 and x < width // 2:
                    r, g, b, idx = 245, 245, 245, 0
                elif y < height // 2:
                    r, g, b, idx = 220, 20, 20, 1
                elif x < width // 2:
                    r, g, b, idx = 20, 80, 220, 2
                else:
                    r, g, b, idx = 140, 180, 60, 3
            if color_type == 0:
                row[x] = (r + g + b) // 3
            elif color_type == 2:
                o = x * 3
                row[o : o + 3] = bytes((r, g, b))
            elif color_type == 3:
                row[x] = idx
            elif color_type == 4:
                o = x * 2
                row[o] = (r + g + b) // 3
                row[o + 1] = alpha
            elif color_type == 6:
                o = x * 4
                row[o : o + 4] = bytes((r, g, b, alpha))
        row_bytes = bytes(row)
        raw_rows.append(_apply_png_filter(row_bytes, prev, filter_type, bpp))
        prev = row_bytes

    ihdr = struct.pack(">IIBBBBB", width, height, 8, color_type, 0, 0, 0)
    idat = zlib.compress(b"".join(raw_rows))
    return (
        ui_review.PNG_SIGNATURE
        + _png_chunk(b"IHDR", ihdr)
        + palette_chunk
        + _png_chunk(b"IDAT", idat)
        + _png_chunk(b"IEND", b"")
    )


def _write_dummy_video(path: Path, size_bytes: int = 4096) -> Path:
    path.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"\x11" * max(0, size_bytes - 12))
    return path


class _FakeResources:
    def __init__(self, healthy_set: set[str], *, stack: model_stack.ModelStack | None = None):
        self.healthy_set = set(healthy_set)
        self._model_stack = stack or model_stack.ModelStack(config={})
        self.recorded_failures: list[tuple[str, str]] = []

    def _stack(self) -> model_stack.ModelStack:
        return self._model_stack

    def probe_runner_health(self, runner_id: str, *, force: bool = False) -> RunnerHealth:
        base = runner_id.split(":", 1)[0]
        if runner_id in self.healthy_set or base in self.healthy_set:
            return RunnerHealth(runner_id=runner_id, status="healthy")
        return RunnerHealth(runner_id=runner_id, status="blocked", failure_domain="auth", reason="unhealthy")

    def record_runtime_failure(self, runner_id: str, error_text: str, *, host_id: str = "local") -> RunnerHealth:
        self.recorded_failures.append((runner_id, error_text))
        self.healthy_set.discard(runner_id)
        self.healthy_set.discard(runner_id.split(":", 1)[0])
        return RunnerHealth(runner_id=runner_id, status="degraded", failure_domain="rate_limit", reason=error_text)


class _FakePopen:
    """Minimal Popen double supporting communicate, poll, wait, terminate, kill."""

    def __init__(
        self,
        *,
        stdout: str = "",
        stderr: str = "",
        returncode: int = 0,
        raise_timeout: bool = False,
        on_start=None,
    ):
        self._stdout = stdout
        self._stderr = stderr
        self.returncode = returncode
        self._raise_timeout = raise_timeout
        self.pid = 999999
        self._done = False
        self.killed = False
        self.terminated = False
        if callable(on_start):
            on_start()

    def communicate(self, timeout=None):
        if self._raise_timeout and not self._done:
            self._raise_timeout = False
            raise subprocess.TimeoutExpired(cmd=["fake"], timeout=timeout or 1)
        self._done = True
        return self._stdout, self._stderr

    def poll(self):
        return self.returncode if self._done else None

    def wait(self, timeout=None):
        self._done = True
        return self.returncode

    def terminate(self):
        self.terminated = True

    def kill(self):
        self.killed = True
        self._done = True


def _sample_agy_catalog() -> model_stack.CatalogSnapshot:
    models = [
        model_stack.parse_model_attributes("agy", "gemini-4-carbon-low"),
        model_stack.parse_model_attributes("agy", "gemini-4-carbon-medium"),
        model_stack.parse_model_attributes("agy", "gemini-4-neon-low"),
        model_stack.parse_model_attributes("agy", "gemini-4-neon-medium"),
        model_stack.parse_model_attributes("agy", "gemini-4-neon-xhigh"),
        model_stack.parse_model_attributes("agy", "gemini-4-orchestrator-medium"),
        model_stack.parse_model_attributes("agy", "claude-sonnet-5-5-medium"),
    ]
    return model_stack.CatalogSnapshot(
        clis={
            "agy": model_stack.CliCatalogEntry(
                binary="agy",
                ok=True,
                default_model="gemini-4-carbon-medium",
                models=models,
            )
        }
    )


# ---------------------------------------------------------------------------
# 1. Stage 0 Deterministic Pre-Check & Zero-Token Short-Circuit
# ---------------------------------------------------------------------------


class Stage0PrecheckTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-s0-")
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_pageerror_short_circuits_with_zero_tokens_and_no_subprocess(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        with mock.patch("hflow.ui_review.subprocess.Popen") as popen_mock:
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                telemetry={"pageerrors": [{"message": "TypeError: Cannot read properties of undefined", "t_ms": 1400}]},
                policy=UiVerifyPolicy(fail_fast_on_telemetry=True),
            )
        popen_mock.assert_not_called()
        self.assertEqual(result.decision, "fail")
        self.assertFalse(result.passed)
        self.assertTrue(result.gate_policy["stage0_short_circuited"])
        self.assertEqual(result.review_meta["tokens"]["source"], "zero_short_circuit")
        self.assertEqual(result.review_meta["tokens"]["total_tokens"], 0)
        self.assertEqual(result.review_meta["cost_usd"]["source"], "zero_short_circuit")
        self.assertEqual(result.review_meta["cost_usd"]["actual_usd"], 0.0)
        self.assertEqual(result.blocking_p0[0]["category"], "telemetry_pageerror")
        self.assertEqual(result.blocking_p0[0]["confidence"], 1.0)
        self.assertTrue(result.error_fingerprint)

    def test_http_5xx_short_circuits_zero_tokens(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        with mock.patch("hflow.ui_review.subprocess.Popen") as popen_mock:
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                telemetry={
                    "http_errors": [
                        {"status": 503, "method": "POST", "url": "http://127.0.0.1:8080/api/save", "timestamp_sec": 2.3}
                    ]
                },
            )
        popen_mock.assert_not_called()
        self.assertEqual(result.decision, "fail")
        self.assertTrue(result.gate_policy["stage0_short_circuited"])
        self.assertEqual(result.review_meta["tokens"]["total_tokens"], 0)
        self.assertEqual(result.blocking_p0[0]["category"], "telemetry_http_5xx")
        self.assertEqual(result.blocking_p0[0]["confidence"], 1.0)

    def test_console_error_respects_ignore_patterns(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(24, 24, solid_rgb=None))
        policy = UiVerifyPolicy(ignore_console_patterns=[r"favicon\.ico", r"ResizeObserver loop"])

        clean = ui_review.run_stage0_precheck(
            keyframe_paths=[kf],
            telemetry={
                "console_errors": [
                    "Failed to load resource: /favicon.ico 404",
                    {"text": "ResizeObserver loop completed with undelivered notifications"},
                ]
            },
            policy=policy,
        )
        self.assertTrue(clean.ok)
        self.assertFalse(clean.short_circuit)
        self.assertEqual(clean.blocking_p0, [])

        dirty = ui_review.run_stage0_precheck(
            keyframe_paths=[kf],
            telemetry={
                "console_errors": [
                    "Failed to load resource: /favicon.ico 404",
                    "Uncaught ReferenceError: chartData is not defined",
                ]
            },
            policy=policy,
        )
        self.assertFalse(dirty.ok)
        self.assertTrue(dirty.short_circuit)
        self.assertEqual(dirty.decision, "fail")
        self.assertEqual(len(dirty.blocking_p0), 1)
        self.assertEqual(dirty.blocking_p0[0]["category"], "telemetry_console_error")
        self.assertEqual(dirty.blocking_p0[0]["confidence"], 0.95)

    def test_solid_white_png_triggers_blank_screen_zero_tokens(self) -> None:
        blank_kf = self.tmp / "blank.png"
        blank_kf.write_bytes(_make_png_bytes(40, 40, color_type=2, filter_type=0, solid_rgb=(255, 255, 255)))
        with mock.patch("hflow.ui_review.subprocess.Popen") as popen_mock:
            result = ui_review.run_vlm_review(keyframe_paths=[blank_kf])
        popen_mock.assert_not_called()
        self.assertEqual(result.decision, "fail")
        self.assertTrue(result.gate_policy["stage0_short_circuited"])
        self.assertEqual(result.review_meta["tokens"]["total_tokens"], 0)
        self.assertEqual(result.blocking_p0[0]["category"], "blank_screen")
        self.assertEqual(result.blocking_p0[0]["confidence"], 0.98)

    def test_png_decoder_supports_all_color_types_and_filter_types(self) -> None:
        for color_type in (0, 2, 3, 4, 6):
            for filter_type in (0, 1, 2, 3, 4):
                with self.subTest(color_type=color_type, filter_type=filter_type):
                    solid = self.tmp / f"solid_c{color_type}_f{filter_type}.png"
                    solid.write_bytes(
                        _make_png_bytes(20, 20, color_type=color_type, filter_type=filter_type, solid_rgb=(240, 240, 240))
                    )
                    res_solid = ui_review._decode_png_uniformity(solid)
                    self.assertIsNotNone(res_solid)
                    assert res_solid is not None
                    self.assertTrue(res_solid[0], f"Expected blank for c={color_type}, f={filter_type}")
                    self.assertGreaterEqual(res_solid[1], 0.995)

                    diverse = self.tmp / f"diverse_c{color_type}_f{filter_type}.png"
                    diverse.write_bytes(
                        _make_png_bytes(20, 20, color_type=color_type, filter_type=filter_type, solid_rgb=None)
                    )
                    res_div = ui_review._decode_png_uniformity(diverse)
                    self.assertIsNotNone(res_div)
                    assert res_div is not None
                    self.assertFalse(res_div[0], f"Expected non-blank for c={color_type}, f={filter_type}")
                    self.assertLess(res_div[1], 0.5)

    def test_mixed_blank_and_nonblank_keyframes_do_not_false_positive_blank_screen(self) -> None:
        kf1 = self.tmp / "kf_01.png"
        kf2 = self.tmp / "kf_02.png"
        kf1.write_bytes(_make_png_bytes(24, 24, solid_rgb=(255, 255, 255)))
        kf2.write_bytes(_make_png_bytes(24, 24, solid_rgb=None))
        s0 = ui_review.run_stage0_precheck(keyframe_paths=[kf1, kf2])
        self.assertTrue(s0.ok)
        self.assertFalse(s0.short_circuit)
        self.assertEqual(s0.blocking_p0, [])
        self.assertEqual(len(s0.valid_keyframes), 2)

    def test_symlinks_and_tiny_or_corrupt_media_are_rejected(self) -> None:
        real_png = self.tmp / "real.png"
        real_png.write_bytes(_make_png_bytes(24, 24, solid_rgb=None))
        link_png = self.tmp / "link.png"
        os.symlink(real_png, link_png)

        real_vid = _write_dummy_video(self.tmp / "real.mp4", 4096)
        link_vid = self.tmp / "link.mp4"
        os.symlink(real_vid, link_vid)

        # Both symlinked -> rejected as media_missing_or_empty
        s0_sym = ui_review.run_stage0_precheck(video_path=link_vid, keyframe_paths=[link_png])
        self.assertFalse(s0_sym.ok)
        self.assertTrue(s0_sym.short_circuit)
        self.assertEqual(s0_sym.decision, "inconclusive")
        self.assertEqual(s0_sym.reason, "media_missing_or_empty")
        self.assertFalse(s0_sym.video_valid)
        self.assertEqual(s0_sym.valid_keyframes, [])

        # Tiny video (< 2048 bytes) rejected
        tiny_vid = _write_dummy_video(self.tmp / "tiny.mp4", 512)
        s0_tiny = ui_review.run_stage0_precheck(video_path=tiny_vid)
        self.assertEqual(s0_tiny.decision, "inconclusive")
        self.assertFalse(s0_tiny.video_valid)

        # Corrupt video via ffprobe -> inconclusive when no keyframes, else downgrades cleanly
        fake_ffprobe_bad = subprocess.CompletedProcess(args=["ffprobe"], returncode=1, stdout="", stderr="Invalid data")
        with mock.patch("hflow.ui_review.shutil.which", return_value="/usr/bin/ffprobe"), \
             mock.patch("hflow.ui_review.subprocess.run", return_value=fake_ffprobe_bad):
            s0_corrupt = ui_review.run_stage0_precheck(video_path=real_vid)
            self.assertEqual(s0_corrupt.decision, "inconclusive")
            self.assertEqual(s0_corrupt.reason, "corrupt_video")

            s0_with_kf = ui_review.run_stage0_precheck(video_path=real_vid, keyframe_paths=[real_png])
            self.assertTrue(s0_with_kf.ok)
            self.assertFalse(s0_with_kf.short_circuit)
            self.assertFalse(s0_with_kf.video_valid)
            self.assertEqual(len(s0_with_kf.valid_keyframes), 1)

    def test_soft_signals_collected_without_short_circuit(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(24, 24, solid_rgb=None))
        s0 = ui_review.run_stage0_precheck(
            keyframe_paths=[kf],
            telemetry={
                "http_errors": [
                    {"status": 404, "method": "GET", "url": "http://127.0.0.1:8080/api/avatar.png"},
                    {"status": 404, "method": "GET", "url": "http://127.0.0.1:8080/favicon.ico"},
                ],
                "cls": 0.34,
                "overflow_elements": 2,
                "broken_images": ["hero-banner.png"],
            },
        )
        self.assertTrue(s0.ok)
        self.assertFalse(s0.short_circuit)
        self.assertEqual(s0.decision, "pass")
        joined = "\n".join(s0.soft_signals)
        self.assertIn("HTTP 404", joined)
        self.assertNotIn("favicon.ico", joined)
        self.assertIn("CLS=0.340", joined)
        self.assertIn("overflow", joined.lower())
        self.assertIn("Broken images=1", joined)

    def test_fail_fast_disabled_runs_vlm_and_preserves_stage0_p0(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        stack = model_stack.ModelStack(catalog=_sample_agy_catalog(), config={}, env={})
        resources = _FakeResources({"agy"}, stack=stack)
        vlm_pass = json.dumps({
            "status": "SUCCESS",
            "structured_output": {
                "decision": "pass",
                "summary": "Visually clean.",
                "inspected_artifacts": ["kf_01.png"],
                "blocking_p0": [],
                "advisory_p1": [],
            },
            "usage": {"input_tokens": 31000, "output_tokens": 120, "total_tokens": 31120},
        })
        with mock.patch("hflow.ui_review.subprocess.Popen", return_value=_FakePopen(stdout=vlm_pass)) as popen_mock:
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                telemetry={"pageerrors": ["TypeError: exploded"]},
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-medium", review_mode="keyframes", fail_fast_on_telemetry=False),
                resources=resources,
                model_stack_obj=stack,
            )
        popen_mock.assert_called_once()
        self.assertEqual(result.decision, "fail")
        self.assertFalse(result.gate_policy["stage0_short_circuited"])
        self.assertEqual(result.blocking_p0[0]["category"], "telemetry_pageerror")
        self.assertEqual(result.review_meta["tokens"]["source"], "cli_reported")


# ---------------------------------------------------------------------------
# 2. Capability Matrix, Precedence, Command Construction & Failover
# ---------------------------------------------------------------------------


class ReviewerSelectionAndCommandTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-sel-")
        self.tmp = Path(self._tmp.name)
        env = mock.patch.dict(os.environ, {
            "HFLOW_HOME": str(self.tmp),
            ENV_HFLOW_UI_VERIFY_REVIEWER: "",
            ENV_HFLOW_UI_VERIFY_MODEL: "",
            ENV_HFLOW_UI_VERIFY_EFFORT: "",
        })
        env.start()
        self.addCleanup(env.stop)
        self.stack = model_stack.ModelStack(catalog=_sample_agy_catalog(), config={}, env={})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_agy_gemini_native_video_and_flag_contract(self) -> None:
        resources = _FakeResources({"agy", "claude", "codex"}, stack=self.stack)
        policy = UiVerifyPolicy(reviewer="agy:gemini-4-carbon-medium", review_mode="video")
        sel = ui_review.resolve_vlm_reviewer(
            policy, risk_tier="medium", has_video=True, video_duration_secs=10.0,
            resources=resources, model_stack_obj=self.stack,
        )
        self.assertEqual(sel.cli, "agy")
        self.assertEqual(sel.model_family, "gemini")
        self.assertEqual(sel.capability, "video_native")
        self.assertEqual(sel.effective_tier, "video")
        self.assertEqual(sel.downgrade_reason, "")

        cmd = ui_review.build_vlm_review_cmd(
            sel,
            staged_media_dir=self.tmp / "media",
            schema_file=self.tmp / "schema.json",
            prompt="Inspect recording.mp4",
            timeout_secs=90,
        )
        self.assertEqual(cmd[0], "agy")
        self.assertIn("--sandbox", cmd)
        self.assertIn("--disable-slash-commands", cmd)
        self.assertIn("--add-dir", cmd)
        self.assertIn("--output-format", cmd)
        self.assertIn("--json-schema", cmd)
        self.assertIn("--print-timeout", cmd)
        self.assertIn("90s", cmd)
        self.assertIn("--model", cmd)
        self.assertIn("gemini-4-carbon-medium", cmd)
        self.assertIn("--print=Inspect recording.mp4", cmd)
        # Effort is already encoded in the model id; a second --effort flag crashes agy.
        self.assertNotIn("--effort", cmd)
        # Critical security/latency assertions: NEVER pass --mode plan or --dangerously-skip-permissions
        self.assertNotIn("--mode", cmd)
        self.assertNotIn("plan", cmd)
        self.assertNotIn("--dangerously-skip-permissions", cmd)

    def test_agy_high_effort_default_vlm_timeout_lifted_and_explicit_preserved(self) -> None:
        xhigh_sel = ui_review.ReviewerSelection(
            cli="agy", binary="agy", model_id="gemini-4-neon-xhigh", effort="xhigh", capability="video_native",
        )
        high_suffix_sel = ui_review.ReviewerSelection(
            cli="agy", binary="agy", model_id="claude-opus-5-5-high", effort="", capability="image_only",
        )
        med_sel = ui_review.ReviewerSelection(
            cli="agy", binary="agy", model_id="gemini-4-carbon-medium", effort="medium", capability="video_native",
        )
        default_policy = UiVerifyPolicy()
        self.assertEqual(
            ui_review._effective_vlm_timeout_secs(xhigh_sel, default_policy),
            ui_review.AGY_HIGH_EFFORT_VLM_TIMEOUT_SECS,
        )
        self.assertEqual(
            ui_review._effective_vlm_timeout_secs(high_suffix_sel, default_policy),
            ui_review.AGY_HIGH_EFFORT_VLM_TIMEOUT_SECS,
        )
        self.assertEqual(
            ui_review._effective_vlm_timeout_secs(med_sel, default_policy),
            ui_review.DEFAULT_VLM_TIMEOUT_SECS,
        )
        explicit_policy = UiVerifyPolicy(vlm_timeout_secs=90)
        self.assertEqual(ui_review._effective_vlm_timeout_secs(xhigh_sel, explicit_policy), 90)
        explicit_default = UiVerifyPolicy.from_dict({"vlm_timeout_secs": 120})
        self.assertEqual(ui_review._effective_vlm_timeout_secs(xhigh_sel, explicit_default), 120)

    def test_agy_claude_model_auto_downgrades_to_keyframes(self) -> None:
        resources = _FakeResources({"agy", "claude"}, stack=self.stack)
        policy = UiVerifyPolicy(reviewer="agy:claude-sonnet-5-5-medium", review_mode="video")
        sel = ui_review.resolve_vlm_reviewer(
            policy, risk_tier="medium", has_video=True, video_duration_secs=8.0,
            resources=resources, model_stack_obj=self.stack,
        )
        self.assertEqual(sel.cli, "agy")
        self.assertEqual(sel.model_family, "claude")
        self.assertEqual(sel.capability, "image_only")
        self.assertEqual(sel.effective_tier, "keyframes")
        self.assertEqual(sel.downgrade_reason, "runner_no_native_video")

    def test_auto_tier_resolution_and_risk_subfamily_preference(self) -> None:
        resources = _FakeResources({"agy", "claude", "codex"}, stack=self.stack)
        env_clear = {
            ENV_HFLOW_UI_VERIFY_REVIEWER: "",
            ENV_HFLOW_UI_VERIFY_MODEL: "",
            ENV_HFLOW_UI_VERIFY_EFFORT: "",
        }
        with mock.patch.dict(os.environ, env_clear, clear=False):
            # Medium risk -> carbon + video
            sel_med = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(review_mode="auto"),
                risk_tier="medium", has_video=True, video_duration_secs=8.0,
                resources=resources, model_stack_obj=self.stack,
            )
            self.assertEqual(sel_med.model_id, "gemini-4-carbon-low")
            self.assertEqual(sel_med.effective_tier, "video")

            # High risk -> neon + hybrid
            sel_high = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(review_mode="auto"),
                risk_tier="high", has_video=True, video_duration_secs=8.0,
                resources=resources, model_stack_obj=self.stack,
            )
            self.assertEqual(sel_high.model_id, "gemini-4-neon-low")
            self.assertEqual(sel_high.effective_tier, "hybrid")

            # Low risk -> keyframes
            sel_low = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(review_mode="auto"),
                risk_tier="low", has_video=True, video_duration_secs=8.0,
                resources=resources, model_stack_obj=self.stack,
            )
            self.assertEqual(sel_low.effective_tier, "keyframes")

            # Short video (< 1.5s) -> keyframes
            sel_short = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(review_mode="auto"),
                risk_tier="medium", has_video=True, video_duration_secs=1.0,
                resources=resources, model_stack_obj=self.stack,
            )
            self.assertEqual(sel_short.effective_tier, "keyframes")

            # No video -> keyframes
            sel_no_vid = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(review_mode="auto"),
                risk_tier="high", has_video=False,
                resources=resources, model_stack_obj=self.stack,
            )
            self.assertEqual(sel_no_vid.effective_tier, "keyframes")

    def test_agy_pin_requires_catalog_membership(self) -> None:
        present = "gemini-4-neon-medium"
        missing = "gemini-4-hydrogen-high"
        empty_agy_catalog = model_stack.CatalogSnapshot(clis={
            "agy": model_stack.CliCatalogEntry(binary="agy", ok=True),
        })
        for catalog, pin, expected_model, expected_effort in (
            (_sample_agy_catalog(), present, present, "medium"),
            (_sample_agy_catalog(), missing, "gemini-4-carbon-low", "low"),
            (empty_agy_catalog, missing, "", ""),
        ):
            with self.subTest(pin=pin, expected=expected_model):
                stack = model_stack.ModelStack(
                    catalog=catalog,
                    config={"model_stack": {"pins": {"agy": pin}}},
                    env={},
                )
                selection = ui_review.resolve_vlm_reviewer(
                    resources=_FakeResources({"agy"}, stack=stack), model_stack_obj=stack,
                )
                self.assertEqual(selection.cli, "agy")
                self.assertEqual(selection.model_id, expected_model)
                self.assertEqual(selection.effort, expected_effort)

    def test_agy_prefers_newer_version_over_preferred_subfamily(self) -> None:
        older = "gemini-4-carbon-low"
        for newer in ("gemini-5-ultra-max", "gemini-5-krypton-high"):
            with self.subTest(newer=newer):
                catalog = model_stack.CatalogSnapshot(clis={
                    "agy": model_stack.CliCatalogEntry(
                        binary="agy",
                        ok=True,
                        default_model=older,
                        models=[model_stack.parse_model_attributes("agy", m) for m in (older, newer)],
                    ),
                })
                stack = model_stack.ModelStack(catalog=catalog, config={}, env={})
                selection = ui_review.resolve_vlm_reviewer(
                    risk_tier="medium", resources=_FakeResources({"agy"}, stack=stack), model_stack_obj=stack,
                )
                self.assertEqual(selection.model_id, newer)

    def test_agy_command_uses_manifest_and_catalog_effort_suffixes(self) -> None:
        manifest_dir = self.tmp / "executors"
        manifest_dir.mkdir()
        (manifest_dir / "agy.json").write_text(
            json.dumps({"effort_map": {"supported_order": ["very-deep", "low"]}}), encoding="utf-8",
        )
        bare_id = "gemini-5-krypton"
        catalog_effort_id = "gemini-5-krypton-adaptive"
        catalog = model_stack.CatalogSnapshot(clis={
            "agy": model_stack.CliCatalogEntry(
                binary="agy",
                ok=True,
                models=[
                    model_stack.parse_model_attributes("agy", bare_id),
                    model_stack.parse_model_attributes("agy", catalog_effort_id, effort="adaptive"),
                ],
            ),
        })
        stack = model_stack.ModelStack(catalog=catalog, config={}, env={})

        for model_id, expect_flag in (
            (bare_id, True),
            ("gemini-5-ultra-max", False),
            ("gemini-5-krypton-ULTRA", False),
            ("openrouter/gemini-5-krypton-very-deep@200k", False),
            (catalog_effort_id, False),
        ):
            with self.subTest(model_id=model_id):
                cmd = ui_review.build_vlm_review_cmd(
                    ui_review.ReviewerSelection(cli="agy", model_id=model_id, effort="low"),
                    staged_media_dir=self.tmp, schema_file=self.tmp / "schema.json", prompt="Inspect", stack=stack,
                )
                self.assertEqual(cmd[cmd.index("--model") + 1], model_id)
                if expect_flag:
                    self.assertIn("--effort", cmd)
                    self.assertEqual(cmd[cmd.index("--effort") + 1], "low")
                else:
                    self.assertNotIn("--effort", cmd)

    def test_reviewer_resolves_configured_slot_to_cli(self) -> None:
        stack = model_stack.ModelStack(
            catalog=_sample_agy_catalog(),
            config={
                "model_stack": {"slots": {
                    "codex-vision": {"cli": "codex", "family": "openai"},
                    "codex": {"cli": "claude", "family": "claude"},
                }},
                "executors": {"codex": {"bin": "test-codex"}},
            },
            env={},
        )
        selection = ui_review.resolve_vlm_reviewer(
            UiVerifyPolicy(reviewer="codex-vision:gpt-5.4", review_mode="video"),
            has_video=True, video_duration_secs=8,
            resources=_FakeResources({"codex"}, stack=stack), model_stack_obj=stack,
        )
        self.assertEqual(selection.cli, "codex")
        self.assertEqual(selection.binary, "test-codex")
        self.assertEqual(selection.runner_id, "codex:gpt-5.4")
        self.assertEqual(selection.capability, "image_only")
        self.assertEqual(selection.effective_tier, "keyframes")

        direct_slot = ui_review.ReviewerSelection(
            cli="codex-vision", binary=selection.binary, model_id=selection.model_id,
        )
        for reviewer in (selection, direct_slot):
            with self.subTest(cli=reviewer.cli):
                cmd = ui_review.build_vlm_review_cmd(
                    reviewer, staged_media_dir=self.tmp, schema_file=self.tmp / "schema.json", prompt="Inspect", stack=stack,
                )
                self.assertEqual(cmd[:4], ["test-codex", "--ask-for-approval", "never", "exec"])

    def test_reviewer_resolves_executor_manifest_alias_to_cli(self) -> None:
        selection = ui_review.resolve_vlm_reviewer(
            UiVerifyPolicy(reviewer="claude-code:sonnet"),
            resources=_FakeResources({"claude"}, stack=self.stack), model_stack_obj=self.stack,
        )
        self.assertEqual(selection.runner_id, "claude:sonnet")
        self.assertEqual(selection.cli, "claude")
        self.assertEqual(selection.binary, "claude")
        self.assertEqual(selection.capability, "image_only")

    def test_reviewer_precedence_policy_over_env_over_config_over_auto(self) -> None:
        cfg_stack = model_stack.ModelStack(
            catalog=_sample_agy_catalog(),
            config={"ui_verify": {"reviewer": "omp"}},
            env={},
        )
        resources = _FakeResources({"agy", "claude", "codex", "omp"}, stack=cfg_stack)

        # 1. policy.reviewer wins over env and config
        with mock.patch.dict(os.environ, {ENV_HFLOW_UI_VERIFY_REVIEWER: "codex"}, clear=False):
            sel1 = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(reviewer="claude:sonnet"),
                resources=resources, model_stack_obj=cfg_stack,
            )
            self.assertEqual(sel1.cli, "claude")
            self.assertEqual(sel1.model_id, "sonnet")

            # 2. ENV wins over config when policy.reviewer is empty
            sel2 = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(reviewer=""),
                resources=resources, model_stack_obj=cfg_stack,
            )
            self.assertEqual(sel2.cli, "codex")

        # 3. Config wins over auto when policy and env are empty
        with mock.patch.dict(os.environ, {ENV_HFLOW_UI_VERIFY_REVIEWER: ""}, clear=False):
            sel3 = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(reviewer=""),
                resources=resources, model_stack_obj=cfg_stack,
            )
            self.assertEqual(sel3.cli, "omp")

    def test_fallback_command_builders_codex_claude_omp(self) -> None:
        kf1 = self.tmp / "kf_01.png"
        kf2 = self.tmp / "kf_02.png"
        schema = self.tmp / "schema.json"
        media_dir = self.tmp / "media"

        # Codex MUST place `--` after `-i <kf1> <kf2>` and before `<prompt>`
        codex_sel = ui_review.ReviewerSelection(
            runner_id="codex", cli="codex", binary="codex",
            model_family="openai", capability="image_only", effective_tier="keyframes",
        )
        codex_cmd = ui_review.build_vlm_review_cmd(
            codex_sel, staged_media_dir=media_dir, schema_file=schema,
            prompt="Inspect keyframes", keyframe_paths=[kf1, kf2],
        )
        self.assertEqual(codex_cmd[:5], ["codex", "--ask-for-approval", "never", "exec", "--sandbox"])
        self.assertIn("--ephemeral", codex_cmd)
        self.assertIn("--skip-git-repo-check", codex_cmd)
        self.assertIn("--output-schema", codex_cmd)
        idx_i = codex_cmd.index("-i")
        self.assertEqual(codex_cmd[idx_i:], ["-i", str(kf1), str(kf2), "--", "Inspect keyframes"])

        # Claude
        claude_sel = ui_review.ReviewerSelection(
            runner_id="claude:sonnet", cli="claude", binary="claude",
            model_id="sonnet", model_family="claude", capability="image_only", effective_tier="keyframes",
        )
        claude_cmd = ui_review.build_vlm_review_cmd(
            claude_sel, staged_media_dir=media_dir, schema_file=schema, prompt="Inspect keyframes",
        )
        for token in (
            "--permission-mode", "plan", "--tools", "Read", "--strict-mcp-config",
            "--no-session-persistence", "--disable-slash-commands", "--add-dir",
            "--output-format", "json", "--json-schema", str(schema),
        ):
            self.assertIn(token, claude_cmd)
        self.assertEqual(claude_cmd[-2:], ["--", "Inspect keyframes"])

        # OMP
        omp_sel = ui_review.ReviewerSelection(
            runner_id="omp", cli="omp", binary="omp",
            model_family="grok", capability="image_only", effective_tier="keyframes",
        )
        omp_cmd = ui_review.build_vlm_review_cmd(
            omp_sel, staged_media_dir=media_dir, schema_file=schema,
            prompt="Inspect keyframes", keyframe_paths=[kf1, kf2],
        )
        for token in ("--print", "--mode=json", "--no-session", "--no-tools", "--no-skills", "--no-rules", "--no-context-files"):
            self.assertIn(token, omp_cmd)
        self.assertEqual(omp_cmd[-3:], [f"@{kf1}", f"@{kf2}", "Inspect keyframes"])

    def test_primary_rate_limit_records_failure_and_fails_over_once_to_keyframes(self) -> None:
        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"agy", "claude", "codex"}, stack=self.stack)

        calls: list[list[str]] = []

        def fake_popen(cmd, **kwargs):
            calls.append(list(cmd))
            if cmd[0] == "agy":
                # Primary agy hits 429 rate limit
                return _FakePopen(
                    stdout=json.dumps({"status": "ERROR", "error": "429 rate_limit exceeded"}),
                    stderr="rate limit exceeded",
                    returncode=1,
                )
            verdict_json = json.dumps({
                "decision": "pass",
                "summary": "Keyframes verified cleanly on fallback.",
                "inspected_artifacts": ["kf_01.png", "telemetry.json"],
                "blocking_p0": [],
                "advisory_p1": [],
            })
            jsonl = "\n".join([
                json.dumps({"type": "thread.started", "thread_id": "thr-fallback"}),
                json.dumps({
                    "type": "item.completed",
                    "item": {"id": "msg-1", "type": "agent_message", "text": verdict_json},
                }),
                json.dumps({
                    "type": "turn.completed",
                    "usage": {"input_tokens": 26000, "output_tokens": 200},
                }),
            ])
            return _FakePopen(stdout=jsonl, returncode=0)

        with mock.patch.dict(os.environ, {ENV_HFLOW_UI_VERIFY_REVIEWER: ""}, clear=False), \
             mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(review_mode="video"),
                resources=resources,
                model_stack_obj=self.stack,
            )

        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][0], "agy")
        self.assertEqual(calls[1][0], "codex")
        self.assertEqual(result.decision, "pass")
        self.assertEqual(result.review_meta["cli"], "codex")
        self.assertEqual(result.review_meta["effective_tier"], "keyframes")
        self.assertEqual(len(result.review_meta["fallback_attempts"]), 1)
        self.assertEqual(result.review_meta["fallback_attempts"][0]["error_kind"], "rate_limit")
        self.assertEqual(result.review_meta["tokens"]["source"], "cli_reported")
        self.assertEqual(result.review_meta["tokens"]["input_tokens"], 26000)
        self.assertEqual(len(resources.recorded_failures), 1)
        self.assertTrue(resources.recorded_failures[0][0].startswith("agy"))

    def test_failover_capped_at_once_when_both_primary_and_fallback_fail(self) -> None:
        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"agy", "claude", "codex", "omp"}, stack=self.stack)

        calls: list[str] = []

        def fake_popen(cmd, **kwargs):
            calls.append(cmd[0])
            return _FakePopen(stdout="", stderr="401 authentication failed", returncode=1)

        with mock.patch.dict(os.environ, {ENV_HFLOW_UI_VERIFY_REVIEWER: ""}, clear=False), \
             mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(review_mode="video"),
                resources=resources,
                model_stack_obj=self.stack,
            )

        # Must attempt primary (agy) plus one failover (codex), and stop before later reviewers.
        self.assertEqual(calls, ["agy", "codex"])
        self.assertEqual(result.decision, "inconclusive")
        self.assertEqual(len(result.review_meta["fallback_attempts"]), 2)
        self.assertEqual(len(resources.recorded_failures), 2)

    def test_cursor_legacy_vs_unified_and_grok_capabilities(self) -> None:
        with mock.patch("hflow.ui_review.v1_driver.cursor_agent_is_unified", return_value=False):
            sel_legacy = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(reviewer="cursor-agent", review_mode="video"),
                model_stack_obj=self.stack,
            )
            self.assertEqual(sel_legacy.capability, "image_only")
            self.assertEqual(sel_legacy.effective_tier, "keyframes")
            self.assertEqual(sel_legacy.downgrade_reason, "runner_no_native_video")

        with mock.patch("hflow.ui_review.v1_driver.cursor_agent_is_unified", return_value=True):
            sel_unified = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(reviewer="cursor-agent", review_mode="video"),
                model_stack_obj=self.stack,
            )
            self.assertEqual(sel_unified.capability, "unsupported_visual")

        sel_grok = ui_review.resolve_vlm_reviewer(
            UiVerifyPolicy(reviewer="grok", review_mode="video"),
            model_stack_obj=self.stack,
        )
        self.assertEqual(sel_grok.capability, "image_only")
        self.assertEqual(sel_grok.effective_tier, "keyframes")
        self.assertEqual(sel_grok.downgrade_reason, "runner_no_native_video")


# ---------------------------------------------------------------------------
# 3. Envelope & Schema Extraction
# ---------------------------------------------------------------------------


class EnvelopeParsingTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-env-")
        self.tmp = Path(self._tmp.name)
        self.stack = model_stack.ModelStack(catalog=_sample_agy_catalog(), config={}, env={})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_agy_prefers_structured_output_over_narrative_prose_response(self) -> None:
        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        resources = _FakeResources({"agy"}, stack=self.stack)
        envelope = {
            "status": "SUCCESS",
            "conversation_id": "conv-abc123",
            "num_turns": 2,
            "duration_seconds": 13.8,
            "response": "I have inspected the video carefully.\nEverything looks solid! {not valid json}",
            "structured_output": {
                "decision": "pass",
                "summary": "Dashboard rendered smoothly with no defects.",
                "inspected_artifacts": ["recording.mp4", "telemetry.json"],
                "blocking_p0": [],
                "advisory_p1": [],
            },
            "usage": {
                "input_tokens": 33657,
                "cache_read_tokens": 26350,
                "cache_write_tokens": 0,
                "output_tokens": 338,
                "thinking_tokens": 0,
                "total_tokens": 33995,
            },
        }
        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", return_value=_FakePopen(stdout=json.dumps(envelope))):
            result = ui_review.run_vlm_review(
                video_path=vid,
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-medium", review_mode="video"),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(result.decision, "pass")
        self.assertEqual(result.review_meta["conversation_id"], "conv-abc123")
        self.assertEqual(result.review_meta["tokens"]["source"], "cli_reported")
        self.assertEqual(result.review_meta["tokens"]["total_tokens"], 33995)
        self.assertEqual(result.review_meta["timing"]["num_turns"], 2)
        self.assertEqual(result.review_meta["timing"]["vlm_duration_ms"], 13800)

    def test_agy_print_timeout_exit3_returns_inconclusive_never_fail(self) -> None:
        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        resources = _FakeResources({"agy"}, stack=self.stack)
        timeout_stdout = json.dumps({
            "status": "ERROR",
            "finished_reason": "print_timeout",
            "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
        })
        timeout_stderr = 'AGY_ERROR: {"status":"DEADLINE_EXCEEDED","retryable":false,"reason":"print_timeout"}'

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch(
                 "hflow.ui_review.subprocess.Popen",
                 return_value=_FakePopen(stdout=timeout_stdout, stderr=timeout_stderr, returncode=3),
             ):
            result = ui_review.run_vlm_review(
                video_path=vid,
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-medium", review_mode="video"),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(result.decision, "inconclusive")
        self.assertNotEqual(result.decision, "fail")
        self.assertEqual(len(resources.recorded_failures), 1)
        self.assertEqual(result.review_meta["fallback_attempts"][0]["error_kind"], "print_timeout")

    def test_codex_jsonl_parses_agent_message_and_usage(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        verdict_json = json.dumps({
            "decision": "pass",
            "summary": "Codex verified keyframe cleanly.",
            "inspected_artifacts": ["kf_01.png"],
            "blocking_p0": [],
            "advisory_p1": [],
        })
        jsonl = "\n".join([
            json.dumps({"type": "thread.started", "thread_id": "thr-001"}),
            json.dumps({
                "type": "item.completed",
                "item": {"id": "msg-1", "type": "agent_message", "text": verdict_json},
            }),
            json.dumps({
                "type": "turn.completed",
                "usage": {
                    "input_tokens": 34413,
                    "cached_input_tokens": 1000,
                    "output_tokens": 73,
                    "reasoning_output_tokens": 12,
                },
            }),
        ])
        with mock.patch("hflow.ui_review.subprocess.Popen", return_value=_FakePopen(stdout=jsonl)):
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="codex", review_mode="keyframes"),
                model_stack_obj=self.stack,
            )
        self.assertEqual(result.decision, "pass")
        self.assertEqual(result.review_meta["cli"], "codex")
        self.assertEqual(result.review_meta["conversation_id"], "thr-001")
        self.assertEqual(result.review_meta["tokens"]["source"], "cli_reported")
        self.assertEqual(result.review_meta["tokens"]["input_tokens"], 34413)
        self.assertEqual(result.review_meta["tokens"]["cache_read_tokens"], 1000)
        self.assertEqual(result.review_meta["tokens"]["thinking_tokens"], 12)

    def test_strict_json_extractor_handles_single_fence_and_rejects_ambiguous_or_dup_keys(self) -> None:
        fenced = 'Preamble\n```json\n{"decision":"pass","summary":"ok","inspected_artifacts":["a.png"],"blocking_p0":[],"advisory_p1":[]}\n```'
        parsed = ui_review._extract_strict_json_object(fenced)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["decision"], "pass")

        dup_keys = '{"decision":"pass","decision":"fail","summary":"x","inspected_artifacts":[],"blocking_p0":[],"advisory_p1":[]}'
        self.assertIsNone(ui_review._extract_strict_json_object(dup_keys))

        nan_val = '{"decision":"pass","score":NaN}'
        self.assertIsNone(ui_review._extract_strict_json_object(nan_val))

        two_fences = '```json\n{"a":1}\n```\n```json\n{"b":2}\n```'
        self.assertIsNone(ui_review._extract_strict_json_object(two_fences))

    def test_omp_jsonl_without_usage_uses_estimated_tokens(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        verdict_json = json.dumps({
            "decision": "pass",
            "summary": "OMP verified keyframe.",
            "inspected_artifacts": ["kf_01.png"],
            "blocking_p0": [],
            "advisory_p1": [],
        })
        omp_jsonl = json.dumps({"type": "message", "message": {"role": "assistant", "content": verdict_json}})
        with mock.patch("hflow.ui_review.subprocess.Popen", return_value=_FakePopen(stdout=omp_jsonl)):
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="omp", review_mode="keyframes"),
                model_stack_obj=self.stack,
            )
        self.assertEqual(result.decision, "pass")
        self.assertEqual(result.review_meta["cli"], "omp")
        self.assertEqual(result.review_meta["tokens"]["source"], "estimated")
        self.assertGreater(result.review_meta["tokens"]["total_tokens"], 12_000)
        as_dict = result.to_dict()
        self.assertEqual(as_dict["schema_version"], 1)
        self.assertEqual(as_dict["verdict"]["decision"], "pass")


# ---------------------------------------------------------------------------
# 4. Anti-Flake Gate Policy, Fingerprinting & Token Estimation
# ---------------------------------------------------------------------------


class GatePolicyTests(unittest.TestCase):
    def test_low_confidence_p0_is_demoted_and_effective_decision_flips_to_pass(self) -> None:
        raw = {
            "decision": "fail",
            "summary": "Possible slight overlap on hover.",
            "inspected_artifacts": ["recording.mp4"],
            "blocking_p0": [
                {
                    "timestamp_sec": 3.2,
                    "category": "broken_layout_overlap",
                    "summary": "Tooltip may slightly touch header border",
                    "evidence": "At 00:03, tooltip edge appears close to top bar.",
                    "suggested_fix": "Adjust tooltip offset.",
                    "confidence": 0.65,
                }
            ],
            "advisory_p1": [],
        }
        evaluated = ui_review.evaluate_gate_policy(
            raw, policy=UiVerifyPolicy(min_p0_confidence=0.80), expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(evaluated["decision"], "pass")
        self.assertEqual(evaluated["blocking_p0"], [])
        self.assertEqual(evaluated["defects"], [])
        self.assertEqual(len(evaluated["advisory_p1"]), 1)
        self.assertEqual(evaluated["advisory_p1"][0]["demoted_from"], "p0")
        self.assertEqual(evaluated["advisory_p1"][0]["demote_reason"], "low_confidence")
        self.assertTrue(evaluated["gate_policy"]["policy_adjusted"])
        self.assertEqual(evaluated["gate_policy"]["demoted_p0_count"], 1)
        self.assertEqual(evaluated["error_fingerprint"], "")

    def test_polish_category_in_blocking_p0_is_demoted_even_at_high_confidence(self) -> None:
        raw = {
            "decision": "fail",
            "summary": "Spacing looks slightly uneven.",
            "inspected_artifacts": ["recording.mp4"],
            "blocking_p0": [
                {
                    "timestamp_sec": 1.0,
                    "category": "alignment_or_spacing_polish",
                    "summary": "Badge 2px off baseline",
                    "evidence": "Top-right badge misaligned by 2px.",
                    "suggested_fix": "Add items-center.",
                    "confidence": 0.95,
                }
            ],
            "advisory_p1": [],
        }
        evaluated = ui_review.evaluate_gate_policy(raw, expected_artifacts=["recording.mp4"])
        self.assertEqual(evaluated["decision"], "pass")
        self.assertEqual(evaluated["blocking_p0"], [])
        self.assertEqual(evaluated["advisory_p1"][0]["demoted_from"], "p0")
        self.assertEqual(evaluated["advisory_p1"][0]["demote_reason"], "non_blocking_category")
        self.assertTrue(evaluated["gate_policy"]["policy_adjusted"])

    def test_high_confidence_eligible_p0_blocks_with_stable_fingerprint(self) -> None:
        raw_a = {
            "decision": "fail",
            "summary": "Submit button is clipped off-screen.",
            "inspected_artifacts": ["recording.mp4"],
            "blocking_p0": [
                {
                    "timestamp_sec": 4.2,
                    "category": "clipped_or_unusable_control",
                    "summary": "Submit CTA cut off at right edge",
                    "evidence": "At 00:04, primary button is clipped by container overflow.",
                    "suggested_fix": "Remove overflow-hidden on modal footer.",
                    "confidence": 0.88,
                }
            ],
            "advisory_p1": [],
        }
        raw_b = {
            "decision": "fail",
            "summary": "Different wording describing the same clipped button.",
            "inspected_artifacts": ["recording.mp4"],
            "blocking_p0": [
                {
                    "timestamp_sec": 5.7,  # same 2s bucket? 4.2//2=2 (4s), 5.7//2=2 (4s) -> SAME 4s bucket!
                    "category": "clipped_or_unusable_control",
                    "summary": "Completely rephrased summary of button clipping",
                    "evidence": "Different sentence describing modal footer clipping.",
                    "suggested_fix": "Fix CSS width.",
                    "confidence": 0.91,
                }
            ],
            "advisory_p1": [],
        }
        ev_a = ui_review.evaluate_gate_policy(raw_a, expected_artifacts=["recording.mp4"])
        ev_b = ui_review.evaluate_gate_policy(raw_b, expected_artifacts=["recording.mp4"])
        self.assertEqual(ev_a["decision"], "fail")
        self.assertEqual(len(ev_a["blocking_p0"]), 1)
        self.assertEqual(len(ev_a["defects"]), 1)
        self.assertFalse(ev_a["gate_policy"]["policy_adjusted"])
        self.assertEqual(len(ev_a["error_fingerprint"]), 16)
        self.assertEqual(ev_a["error_fingerprint"], ev_b["error_fingerprint"])

    def test_empty_or_unmatched_inspected_artifacts_rejected_as_inconclusive(self) -> None:
        raw_empty = {
            "decision": "pass",
            "summary": "Looks great!",
            "inspected_artifacts": [],
            "blocking_p0": [],
            "advisory_p1": [],
        }
        ev1 = ui_review.evaluate_gate_policy(raw_empty, expected_artifacts=["recording.mp4"])
        self.assertEqual(ev1["decision"], "inconclusive")
        self.assertTrue(ev1["gate_policy"]["policy_adjusted"])
        self.assertEqual(ev1["gate_policy"]["inconclusive_reason"], "no_expected_artifacts_inspected")

        # Listing only telemetry.json when recording.mp4 was expected also rejected as inconclusive
        raw_only_tel = dict(raw_empty, inspected_artifacts=["telemetry.json"])
        ev2 = ui_review.evaluate_gate_policy(raw_only_tel, expected_artifacts=["recording.mp4"])
        self.assertEqual(ev2["decision"], "inconclusive")

    def test_token_estimation_reflects_tier_and_resolution(self) -> None:
        vid_est = ui_review.estimate_vlm_tokens(cli="agy", effective_tier="video", video_secs=12.0)
        kf_hi = ui_review.estimate_vlm_tokens(cli="agy", effective_tier="keyframes", keyframe_count=6, keyframe_max_dim=1280)
        kf_lo = ui_review.estimate_vlm_tokens(cli="agy", effective_tier="keyframes", keyframe_count=6, keyframe_max_dim=800)
        hyb = ui_review.estimate_vlm_tokens(cli="agy", effective_tier="hybrid", video_secs=10.0, keyframe_count=3)

        self.assertEqual(vid_est["harness_overhead_tokens"], 30_500)
        self.assertLess(vid_est["estimated_media_tokens"], kf_hi["estimated_media_tokens"])
        self.assertLess(kf_lo["estimated_media_tokens"], kf_hi["estimated_media_tokens"])
        self.assertGreater(hyb["estimated_media_tokens"], vid_est["estimated_media_tokens"])

    def test_missing_evidence_p0_demoted_and_telemetry_fingerprint_is_stable(self) -> None:
        raw = {
            "decision": "fail",
            "summary": "Broken icon without evidence.",
            "inspected_artifacts": ["kf_01.png"],
            "blocking_p0": [
                {
                    "timestamp_sec": 0.0,
                    "category": "broken_media_or_icon",
                    "summary": "Missing icon",
                    "evidence": "   ",
                    "suggested_fix": "Fix asset path.",
                    "confidence": 0.96,
                }
            ],
            "advisory_p1": [],
        }
        ev = ui_review.evaluate_gate_policy(raw, expected_artifacts=["kf_01.png"])
        self.assertEqual(ev["decision"], "pass")
        self.assertEqual(ev["advisory_p1"][0]["demoted_from"], "p0")
        self.assertEqual(ev["advisory_p1"][0]["demote_reason"], "missing_evidence")

        fp1 = ui_review.compute_ui_error_fingerprint([{
            "category": "telemetry_pageerror",
            "timestamp_sec": 1.1,
            "evidence": "TypeError: boom at app/src/Main.tsx:42:10 in 2026-12-08T10:00:01Z",
        }])
        fp2 = ui_review.compute_ui_error_fingerprint([{
            "category": "telemetry_pageerror",
            "timestamp_sec": 3.9,
            "evidence": "TypeError: boom at build/dist/Main.tsx:99:2 in 2026-12-08T11:22:33Z",
        }])
        self.assertEqual(len(fp1), 16)
        self.assertEqual(fp1, fp2)
        self.assertEqual(ui_review.compute_ui_error_fingerprint([]), "")


# ---------------------------------------------------------------------------
# 5. OS Isolation, Permissions Cleanup & Privacy
# ---------------------------------------------------------------------------


class OsIsolationAndPrivacyTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-iso-")
        self.tmp = Path(self._tmp.name)
        self.stack = model_stack.ModelStack(catalog=_sample_agy_catalog(), config={}, env={})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_os_isolation_cwd_readonly_staging_clean_env_and_cleanup(self) -> None:
        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"agy"}, stack=self.stack)

        observed: dict[str, object] = {}

        def fake_popen(cmd, **kwargs):
            cwd_path = Path(kwargs["cwd"])
            add_dir_idx = cmd.index("--add-dir")
            staged_dir = Path(cmd[add_dir_idx + 1])
            schema_idx = cmd.index("--json-schema")
            schema_path = Path(cmd[schema_idx + 1])

            observed["cwd"] = cwd_path
            observed["cwd_exists"] = cwd_path.is_dir()
            observed["cwd_entries"] = list(cwd_path.iterdir())
            observed["staged_dir"] = staged_dir
            observed["staged_mode"] = stat.S_IMODE(os.stat(staged_dir).st_mode)
            observed["file_modes"] = {
                p.name: stat.S_IMODE(os.stat(p).st_mode) for p in staged_dir.iterdir()
            }
            observed["telemetry_staged"] = (staged_dir / "telemetry.json").read_text(encoding="utf-8")
            observed["schema_dir"] = schema_path.parent
            observed["env"] = dict(kwargs["env"])
            observed["start_new_session"] = kwargs.get("start_new_session")
            observed["stdin"] = kwargs.get("stdin")

            return _FakePopen(
                stdout=json.dumps({
                    "status": "SUCCESS",
                    "structured_output": {
                        "decision": "pass",
                        "summary": "Clean pass.",
                        "inspected_artifacts": ["recording.mp4", "kf_01.png"],
                        "blocking_p0": [],
                        "advisory_p1": [],
                    },
                    "usage": {"input_tokens": 34000, "output_tokens": 200, "total_tokens": 34200},
                })
            )

        dirty_env = {
            ENV_HFLOW_WORKER: "1",
            ENV_HFLOW_RUN_ID: "run-secret",
            ENV_HFLOW_TASK_ID: "task-secret",
            ENV_HFLOW_ATTEMPT_ID: "att-secret",
            ENV_HFLOW_ACTOR: "worker-1",
            ENV_HFLOW_ROLE: "shard",
        }
        with mock.patch.dict(os.environ, dirty_env, clear=False), \
             mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-medium", review_mode="hybrid"),
                resources=resources,
                model_stack_obj=self.stack,
            )

        self.assertEqual(result.decision, "pass")
        # Isolated disposable empty cwd (never target repo or source media dir)
        self.assertTrue(observed["cwd_exists"])
        self.assertEqual(observed["cwd_entries"], [])
        self.assertNotEqual(observed["cwd"], Path.cwd())
        self.assertNotEqual(observed["cwd"], self.tmp)
        # Staged dir locked 0555 and files locked 0444 during execution
        self.assertEqual(observed["staged_mode"], 0o555)
        file_modes = observed["file_modes"]
        assert isinstance(file_modes, dict)
        self.assertIn("recording.mp4", file_modes)
        self.assertIn("kf_01.png", file_modes)
        self.assertIn("telemetry.json", file_modes)
        for fname, mode in file_modes.items():
            self.assertEqual(mode, 0o444, f"Expected 0444 on staged file {fname}")
        # Clean subprocess env & session isolation
        sub_env = observed["env"]
        assert isinstance(sub_env, dict)
        self.assertEqual(sub_env.get(ENV_HFLOW_WORKER), "0")
        for stripped_key in (
            ENV_HFLOW_RUN_ID, ENV_HFLOW_TASK_ID, ENV_HFLOW_ATTEMPT_ID, ENV_HFLOW_ACTOR, ENV_HFLOW_ROLE
        ):
            self.assertNotIn(stripped_key, sub_env)
        self.assertIs(observed["start_new_session"], True)
        self.assertEqual(observed["stdin"], subprocess.DEVNULL)
        # All temp dirs cleaned up after exit
        self.assertFalse(Path(observed["staged_dir"]).exists())
        self.assertFalse(Path(observed["cwd"]).exists())
        self.assertFalse(Path(observed["schema_dir"]).exists())

    def test_cleanup_runs_even_on_subprocess_exception_or_timeout(self) -> None:
        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        resources = _FakeResources({"agy"}, stack=self.stack)
        tracked_dirs: list[Path] = []

        def fake_popen(cmd, **kwargs):
            tracked_dirs.append(Path(kwargs["cwd"]))
            tracked_dirs.append(Path(cmd[cmd.index("--add-dir") + 1]))
            tracked_dirs.append(Path(cmd[cmd.index("--json-schema") + 1]).parent)
            return _FakePopen(raise_timeout=True)

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.os.killpg") as killpg_mock, \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-medium", review_mode="video", vlm_timeout_secs=10),
                resources=resources,
                model_stack_obj=self.stack,
            )

        self.assertEqual(result.decision, "inconclusive")
        killpg_mock.assert_called()
        self.assertEqual(len(tracked_dirs), 3)
        for d in tracked_dirs:
            self.assertFalse(d.exists(), f"Temp dir was not cleaned up: {d}")

    def test_redaction_and_strict_privacy_cleanliness(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))

        # Assemble synthetic sensitive strings dynamically so this test file stays privacy-clean
        dirty_home = "/Users/" + "jdoe/work/app/src/App.tsx"
        dirty_token = "sk" + "-1234567890abcdefghijklmn"
        dirty_ip = "192.168." + "10.42"
        dirty_email = "jdoe@" + "acme-corp" + ".io"
        dirty_gw = "myprivgw" + "/anthropic/claude-opus-5"
        dirty_cookie = "Cookie: session_id=supersecretcookie1234567890"

        staged_tel_captured: list[str] = []

        def fake_popen(cmd, **kwargs):
            staged_dir = Path(cmd[cmd.index("--add-dir") + 1])
            staged_tel_captured.append((staged_dir / "telemetry.json").read_text(encoding="utf-8"))
            return _FakePopen(
                stdout=json.dumps({
                    "status": "SUCCESS",
                    "structured_output": {
                        "decision": "fail",
                        "summary": f"Error overlay showed {dirty_home} and {dirty_token}",
                        "inspected_artifacts": [f"{dirty_home}/kf_01.png"],
                        "blocking_p0": [
                            {
                                "timestamp_sec": 1.0,
                                "category": "crash_or_error_overlay",
                                "summary": f"Crash talking to {dirty_ip} as {dirty_email}",
                                "evidence": f"Overlay printed {dirty_cookie} model={dirty_gw}",
                                "suggested_fix": f"Check config at {dirty_home}",
                                "confidence": 0.92,
                            }
                        ],
                        "advisory_p1": [],
                    },
                    "usage": {"input_tokens": 31000, "output_tokens": 180, "total_tokens": 31180},
                }),
                stderr=f"debug host={dirty_ip} token={dirty_token}",
            )

        with mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                telemetry={
                    "http_errors": [
                        {
                            "status": 404,
                            "url": f"http://{dirty_ip}:8080/api?token={dirty_token}",
                            "headers": {"Authorization": f"Bearer {dirty_token}", "Cookie": "sid=abc"},
                        }
                    ],
                    "cookies": ["sid=secret"],
                },
                task_context=f"Verify page built from {dirty_home} for {dirty_email}",
                policy=UiVerifyPolicy(reviewer=f"agy:{dirty_gw}", review_mode="keyframes"),
                model_stack_obj=self.stack,
            )

        self.assertEqual(result.decision, "fail")
        self.assertEqual(len(staged_tel_captured), 1)
        # Sensitive header/cookie keys must be stripped from staged telemetry.json
        self.assertNotIn("Authorization", staged_tel_captured[0])
        self.assertNotIn("cookies", staged_tel_captured[0])

        for label, payload in (
            ("staged_telemetry", staged_tel_captured[0]),
            ("result_dict", json.dumps(result.to_dict(), ensure_ascii=False)),
            ("raw_output_tail", result.raw_output_tail),
        ):
            violations = selftest.assert_privacy_clean(payload, strict=True, allow_test_placeholders=False)
            self.assertEqual(violations, [], f"Privacy violation in {label}: {violations}")


def _pass_verdict(artifact: str, summary: str = "Clean pass.") -> dict:
    return {
        "decision": "pass",
        "summary": summary,
        "inspected_artifacts": [artifact],
        "blocking_p0": [],
        "advisory_p1": [],
    }


class FunctionalCriteriaAndRoutingTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-criteria-")
        self.tmp = Path(self._tmp.name)
        self.stack = model_stack.ModelStack(catalog=_sample_agy_catalog(), config={}, env={})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_categories_and_optional_schema_stay_backward_compatible(self) -> None:
        for category in ("requirement_not_met", "state_mismatch"):
            self.assertIn(category, ui_review.P0_ELIGIBLE_CATEGORIES)
            self.assertIn(category, ui_review.ALL_FINDING_CATEGORIES)
        schema = ui_review.VLM_VERDICT_JSON_SCHEMA
        self.assertNotIn("criteria_results", schema["required"])
        self.assertNotIn("visual_evidence", schema["required"])
        criterion = schema["$defs"]["criterion_result"]
        self.assertEqual(criterion["properties"]["status"]["enum"], ["pass", "fail", "unverified"])
        self.assertEqual(schema["properties"]["criteria_results"]["items"], {"$ref": "#/$defs/criterion_result"})
        self.assertEqual(schema["properties"]["visual_evidence"]["items"]["type"], "string")
        self.assertEqual(criterion["required"], ["criterion", "status", "evidence", "timestamp_sec"])

        legacy = _pass_verdict("recording.mp4")
        evaluated = ui_review.evaluate_gate_policy(legacy, expected_artifacts=["recording.mp4"])
        self.assertEqual(evaluated["decision"], "pass")
        self.assertEqual(evaluated["criteria_results"], [])
        self.assertEqual(evaluated["visual_evidence"], [])

    def test_failed_criterion_becomes_blocking_p0_without_duplicating_existing(self) -> None:
        raw = _pass_verdict("recording.mp4", "Model called this a pass.")
        raw["criteria_results"] = [
            {
                "criterion": "Export button is visible",
                "status": "fail",
                "evidence": "Visible header shows Dashboard but no Export button.",
                "timestamp_sec": 3.5,
            },
            {
                "criterion": "Empty evidence is ignored",
                "status": "fail",
                "evidence": "   ",
                "timestamp_sec": 1,
            },
            {
                "criterion": "Settings panel opens",
                "status": "pass",
                "evidence": "Settings label is on screen.",
                "timestamp_sec": 2,
            },
        ]
        raw["visual_evidence"] = ["Dashboard", "Settings", "Ready"]
        evaluated = ui_review.evaluate_gate_policy(raw, expected_artifacts=["recording.mp4"])
        self.assertEqual(evaluated["decision"], "fail")
        self.assertTrue(evaluated["gate_policy"]["policy_adjusted"])
        categories = [item["category"] for item in evaluated["blocking_p0"]]
        self.assertEqual(categories, ["requirement_not_met"])
        self.assertIn("Export button is visible", evaluated["blocking_p0"][0]["summary"])
        self.assertEqual(evaluated["blocking_p0"][0]["timestamp_sec"], 3.5)
        self.assertEqual(evaluated["visual_evidence"], ["Dashboard", "Settings", "Ready"])

        already = _pass_verdict("recording.mp4")
        already["decision"] = "fail"
        already["summary"] = "Export is missing."
        already["blocking_p0"] = [{
            "timestamp_sec": 3.0,
            "category": "state_mismatch",
            "summary": "Export button is visible is not shown",
            "evidence": "Header has Dashboard only.",
            "suggested_fix": "Render the export control.",
            "confidence": 0.91,
        }]
        already["criteria_results"] = [{
            "criterion": "Export button is visible",
            "status": "fail",
            "evidence": "Header has Dashboard only.",
            "timestamp_sec": 3.0,
        }]
        second = ui_review.evaluate_gate_policy(already, expected_artifacts=["recording.mp4"])
        self.assertEqual(len(second["blocking_p0"]), 1)
        self.assertEqual(second["blocking_p0"][0]["category"], "state_mismatch")

    def test_configured_criteria_reject_omitted_or_unverified_and_ignore_extras(self) -> None:
        policy = UiVerifyPolicy(acceptance_criteria=["Save button is visible", "URL shows /dashboard"])
        raw = _pass_verdict("recording.mp4", "Model called this a pass.")
        raw["criteria_results"] = [
            {
                "criterion": "URL shows /dashboard",
                "status": "unverified",
                "evidence": "",
                "timestamp_sec": 1.5,
            },
            {
                "criterion": "Invented extra",
                "status": "fail",
                "evidence": "A control the user did not request is missing.",
                "timestamp_sec": 4,
            },
        ]
        evaluated = ui_review.evaluate_gate_policy(
            raw, policy=policy, expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(evaluated["decision"], "fail")
        summaries = [item["summary"] for item in evaluated["blocking_p0"]]
        self.assertEqual(len(summaries), 2)
        self.assertTrue(any("Save button is visible" in item for item in summaries))
        self.assertTrue(any("URL shows /dashboard" in item for item in summaries))
        self.assertFalse(any("Invented extra" in item for item in summaries))
        self.assertTrue(all(item["category"] == "requirement_not_met" for item in evaluated["blocking_p0"]))

        satisfied = _pass_verdict("recording.mp4")
        satisfied["criteria_results"] = [
            {
                "criterion": "Save button is visible",
                "status": "pass",
                "evidence": "Save is on screen.",
                "timestamp_sec": 1,
            },
            {
                "criterion": "Not requested",
                "status": "fail",
                "evidence": "Mystery control is absent.",
                "timestamp_sec": 2,
            },
        ]
        passed = ui_review.evaluate_gate_policy(
            satisfied,
            policy=UiVerifyPolicy(acceptance_criteria=["Save button is visible"]),
            expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(passed["decision"], "pass")
        self.assertEqual(passed["blocking_p0"], [])

    def test_criterion_match_uses_prompted_label_and_requires_evidence(self) -> None:
        raw_label = "Save   button\nis visible " + ("x" * 420)
        prompted = ui_review._criterion_prompt_label(raw_label)
        self.assertNotEqual(prompted, raw_label.strip())
        self.assertLessEqual(len(prompted), 400)
        echoed = _pass_verdict("recording.mp4", "Reviewer echoed the prompted label.")
        echoed["criteria_results"] = [{
            "criterion": prompted,
            "status": "pass",
            "evidence": "Save is on screen.",
            "timestamp_sec": 1,
        }]
        matched = ui_review.evaluate_gate_policy(
            echoed,
            policy=UiVerifyPolicy(acceptance_criteria=[raw_label]),
            expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(matched["decision"], "pass", matched["blocking_p0"])
        self.assertEqual(matched["blocking_p0"], [])

        empty = _pass_verdict("recording.mp4")
        empty["criteria_results"] = [{
            "criterion": "Save button is visible",
            "status": "pass",
            "evidence": "   ",
            "timestamp_sec": 1,
        }]
        rejected = ui_review.evaluate_gate_policy(
            empty,
            policy=UiVerifyPolicy(acceptance_criteria=["Save button is visible"]),
            expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(rejected["decision"], "fail")
        self.assertTrue(any("Save button is visible" in item["summary"] for item in rejected["blocking_p0"]))

    def test_shared_prompt_prefix_and_whitespace_do_not_pass(self) -> None:
        stem = "S" * 400
        first = stem + " alpha criterion"
        second = stem + " beta criterion"
        self.assertEqual(ui_review._criterion_key(first), ui_review._criterion_key(second))
        self.assertNotEqual(ui_review._criterion_identity(first), ui_review._criterion_identity(second))
        echoed = _pass_verdict("recording.mp4", "One truncated label was echoed.")
        echoed["criteria_results"] = [{
            "criterion": ui_review._criterion_prompt_label(first),
            "status": "pass",
            "evidence": "The shared prefix is on screen.",
            "timestamp_sec": 1,
        }]
        collided = ui_review.evaluate_gate_policy(
            echoed,
            policy=UiVerifyPolicy(acceptance_criteria=[first, second]),
            expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(collided["decision"], "fail")
        self.assertEqual(len(collided["blocking_p0"]), 2)
        self.assertFalse(ui_review.configured_criteria_satisfied(echoed["criteria_results"], [first, second]))
        covered = _pass_verdict("recording.mp4")
        covered["criteria_results"] = [
            {"criterion": first, "status": "pass", "evidence": "Alpha is shown.", "timestamp_sec": 1},
            {"criterion": second, "status": "pass", "evidence": "Beta is shown.", "timestamp_sec": 2},
        ]
        self.assertTrue(ui_review.configured_criteria_satisfied(covered["criteria_results"], [first, second]))
        one = _pass_verdict("recording.mp4")
        one["criteria_results"] = [
            {"criterion": first, "status": "pass", "evidence": "Alpha is shown.", "timestamp_sec": 1},
        ]
        partial = ui_review.evaluate_gate_policy(
            one,
            policy=UiVerifyPolicy(acceptance_criteria=[first, second]),
            expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(partial["decision"], "fail")
        self.assertEqual(len(partial["blocking_p0"]), 1)

        merged = ui_review._merge_criteria_results(
            [{
                "criterion": "Save button",
                "status": "pass",
                "evidence": "Save is shown.",
                "timestamp_sec": 1,
            }],
            [{
                "criterion": "Save  button",
                "status": "fail",
                "evidence": "Save is missing.",
                "timestamp_sec": 2,
            }],
        )
        self.assertEqual(len(merged), 1)
        self.assertEqual(merged[0]["status"], "fail")
        whitespace = _pass_verdict("recording.mp4")
        whitespace["criteria_results"] = merged
        gated = ui_review.evaluate_gate_policy(
            whitespace,
            policy=UiVerifyPolicy(acceptance_criteria=["Save button"]),
            expected_artifacts=["recording.mp4"],
        )
        self.assertEqual(gated["decision"], "fail")
        self.assertTrue(any("Save button" in item["summary"] for item in gated["blocking_p0"]))

    def test_to_dict_includes_new_fields_only_when_present(self) -> None:
        empty = ui_review.VlmReviewResult(decision="pass", summary="ok")
        payload = empty.to_dict()
        self.assertNotIn("criteria_results", payload["verdict"])
        self.assertNotIn("visual_evidence", payload["verdict"])
        self.assertNotIn("review", payload)

        filled = ui_review.VlmReviewResult(
            decision="fail",
            summary="criteria failed",
            criteria_results=[{"criterion": "Save", "status": "fail", "evidence": "no Save", "timestamp_sec": 1}],
            visual_evidence=["Save", "Cancel", "Title"],
            secondary_review={"cli": "codex", "effective_tier": "keyframes"},
        )
        dumped = filled.to_dict()
        self.assertEqual(dumped["verdict"]["criteria_results"][0]["status"], "fail")
        self.assertEqual(dumped["verdict"]["visual_evidence"][0], "Save")
        self.assertEqual(dumped["review"]["secondary_review"]["cli"], "codex")

    def test_prompt_lists_criteria_visible_evidence_and_grok_paths(self) -> None:
        selection = ui_review.ReviewerSelection(cli="grok", model_family="grok", capability="image_only")
        context = "C" * 1500
        prompt = ui_review._build_vlm_prompt(
            selection=selection,
            staged_media_dir=self.tmp / "media",
            video_name="",
            keyframe_names=["kf_01.png", "kf_02.png"],
            telemetry_obj={},
            soft_signals=[],
            task_context=context,
            acceptance_criteria=["Save button is visible", "URL shows /dashboard"],
        )
        self.assertIn(context, prompt)
        self.assertIn("Functional & Feature Acceptance Criteria:", prompt)
        self.assertIn("1. Save button is visible", prompt)
        self.assertIn("2. URL shows /dashboard", prompt)
        self.assertIn("ONLY cite what is directly visible on screen", prompt)
        self.assertIn("at least 3 concrete text pieces", prompt)
        self.assertIn("requirement_not_met", prompt)
        self.assertIn("state_mismatch", prompt)
        self.assertIn(str(self.tmp / "media" / "kf_01.png"), prompt)
        self.assertIn(str(self.tmp / "media" / "kf_02.png"), prompt)
        self.assertIn("read tool", prompt)

        long_prompt = ui_review._build_vlm_prompt(
            selection=ui_review.ReviewerSelection(cli="agy", model_family="gemini"),
            staged_media_dir=self.tmp / "media",
            video_name="recording.mp4",
            keyframe_names=[],
            telemetry_obj={},
            soft_signals=[],
            task_context="T" * 2500,
            acceptance_criteria=[],
        )
        self.assertNotIn("Functional & Feature Acceptance Criteria:", long_prompt)
        self.assertIn("T" * 2000, long_prompt)
        self.assertNotIn("T" * 2001, long_prompt)

    def test_preferred_effort_overrides_low_default_and_suffix_skips_effort_flag(self) -> None:
        resources = _FakeResources({"agy"}, stack=self.stack)
        env_clear = {
            ENV_HFLOW_UI_VERIFY_REVIEWER: "",
            ENV_HFLOW_UI_VERIFY_MODEL: "",
            ENV_HFLOW_UI_VERIFY_EFFORT: "medium",
        }
        with mock.patch.dict(os.environ, env_clear, clear=False):
            selected = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(review_mode="auto"),
                risk_tier="medium",
                has_video=True,
                video_duration_secs=8.0,
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(selected.model_id, "gemini-4-carbon-medium")

        bare = ui_review.ReviewerSelection(
            cli="agy", binary="agy", model_id="gemini-4-carbon", effort="low", capability="video_native",
        )
        bare_cmd = ui_review.build_vlm_review_cmd(
            bare, staged_media_dir=self.tmp, schema_file=self.tmp / "schema.json", prompt="look",
        )
        self.assertEqual(bare_cmd[bare_cmd.index("--effort") + 1], "low")

        encoded = ui_review.ReviewerSelection(
            cli="agy", binary="agy", model_id="gemini-4-carbon-XHIGH", effort="xhigh", capability="video_native",
        )
        encoded_cmd = ui_review.build_vlm_review_cmd(
            encoded, staged_media_dir=self.tmp, schema_file=self.tmp / "schema.json", prompt="look",
        )
        self.assertNotIn("--effort", encoded_cmd)

    def test_agy_webm_downgrades_to_keyframes_and_is_not_staged(self) -> None:
        resources = _FakeResources({"agy"}, stack=self.stack)
        selected = ui_review.resolve_vlm_reviewer(
            UiVerifyPolicy(reviewer="agy:gemini-4-carbon-low", review_mode="video"),
            risk_tier="medium",
            has_video=True,
            video_duration_secs=8.0,
            resources=resources,
            model_stack_obj=self.stack,
            video_path="clip.webm",
        )
        self.assertEqual(selected.effective_tier, "keyframes")
        self.assertEqual(selected.downgrade_reason, "webm_requires_mp4_transcode")

        mp4_sel = ui_review.resolve_vlm_reviewer(
            UiVerifyPolicy(reviewer="agy:gemini-4-carbon-low", review_mode="video"),
            has_video=True,
            video_duration_secs=8.0,
            resources=resources,
            model_stack_obj=self.stack,
            video_path="clip.mp4",
        )
        self.assertEqual(mp4_sel.effective_tier, "video")
        self.assertEqual(mp4_sel.downgrade_reason, "")

        vid = _write_dummy_video(self.tmp / "recording.webm", 4096)
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        staged_names: list[str] = []

        def fake_popen(cmd, **kwargs):
            staged = Path(cmd[cmd.index("--add-dir") + 1])
            staged_names.extend(path.name for path in staged.iterdir())
            return _FakePopen(stdout=json.dumps({
                "status": "SUCCESS",
                "structured_output": _pass_verdict("kf_01.png"),
                "usage": {"input_tokens": 100, "output_tokens": 20, "total_tokens": 120},
            }))

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-low", review_mode="hybrid"),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(result.decision, "pass")
        self.assertEqual(result.review_meta["effective_tier"], "keyframes")
        self.assertEqual(result.review_meta["downgrade_reason"], "webm_requires_mp4_transcode")
        self.assertIn("kf_01.png", staged_names)
        self.assertNotIn("recording.webm", staged_names)

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen") as popen_mock:
            bare = ui_review.run_vlm_review(
                video_path=vid,
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-low", review_mode="video"),
                resources=resources,
                model_stack_obj=self.stack,
            )
        popen_mock.assert_not_called()
        self.assertEqual(bare.decision, "inconclusive")
        self.assertEqual(bare.review_meta["downgrade_reason"], "webm_requires_mp4_transcode")
        self.assertEqual(bare.review_meta["effective_tier"], "keyframes")

    def test_keyframe_caps_and_grok_command_model_lock(self) -> None:
        self.assertEqual(ui_review.MAX_KEYFRAMES, 12)
        self.assertEqual(ui_review.MAX_HYBRID_KEYFRAMES, 6)
        self.assertEqual(ui_review._AUTO_REVIEWER_CHAIN, ("agy", "codex", "grok", "claude", "omp"))
        self.assertIn("grok", ui_review._IMAGE_ONLY_CLIS)
        names = [f"kf_{index:02d}.png" for index in range(20)]
        self.assertEqual(len(ui_review._select_keyframes_for_tier(names, "keyframes")), 12)
        self.assertEqual(len(ui_review._select_keyframes_for_tier(names, "hybrid")), 6)
        self.assertEqual(ui_review._classify_capability("grok", "grok"), "image_only")
        self.assertEqual(ui_review._classify_capability("grok", "claude"), "unsupported_visual")

        schema = self.tmp / "schema.json"
        allowed = ui_review.ReviewerSelection(
            cli="grok", binary="grok", model_id="grok-4.7@500k", model_family="grok", capability="image_only",
        )
        allowed_cmd = ui_review.build_vlm_review_cmd(
            allowed, staged_media_dir=self.tmp / "media", schema_file=schema, prompt="inspect frames",
        )
        self.assertEqual(allowed_cmd[0], "grok")
        self.assertEqual(allowed_cmd[1:3], ["--model", "grok-4.7@500k"])
        self.assertIn("--cwd", allowed_cmd)
        self.assertEqual(allowed_cmd[allowed_cmd.index("--cwd") + 1], str(self.tmp / "media"))
        for token in (
            "--permission-mode", "plan", "--no-memory", "--no-plan", "--no-subagents",
            "--disable-web-search", "--disallowed-tools", "Bash,Write,Edit,MultiEdit",
            "--output-format", "json", "--json-schema", str(schema), "-p", "inspect frames",
        ):
            self.assertIn(token, allowed_cmd)
        self.assertNotIn("--add-dir", allowed_cmd)

        blocked = ui_review.ReviewerSelection(
            cli="grok", binary="grok", model_id="claude-sonnet-5", model_family="grok", capability="image_only",
        )
        blocked_cmd = ui_review.build_vlm_review_cmd(
            blocked, staged_media_dir=self.tmp / "media", schema_file=schema, prompt="inspect frames",
        )
        self.assertNotIn("--model", blocked_cmd)
        self.assertNotIn("--add-dir", blocked_cmd)
        self.assertNotIn("claude-sonnet-5", blocked_cmd)

    def test_grok_envelope_parses_direct_wrapped_and_usage(self) -> None:
        verdict = _pass_verdict("kf_01.png", "Grok saw the dashboard.")
        direct, usage, err_kind, _err = ui_review._parse_runner_output(
            cli="grok",
            stdout_text=json.dumps(verdict),
            stderr_text="",
            returncode=0,
            timed_out=False,
        )
        self.assertEqual(err_kind, "")
        self.assertEqual(direct["decision"], "pass")
        self.assertFalse(usage["has_usage"])

        wrapped_stdout = json.dumps({
            "result": json.dumps(verdict),
            "usage": {"input_tokens": 1200, "output_tokens": 80, "total_tokens": 1280},
        })
        parsed, usage, err_kind, _err = ui_review._parse_runner_output(
            cli="grok",
            stdout_text=wrapped_stdout,
            stderr_text="",
            returncode=0,
            timed_out=False,
        )
        self.assertEqual(err_kind, "")
        self.assertEqual(parsed["summary"], "Grok saw the dashboard.")
        self.assertTrue(usage["has_usage"])
        self.assertEqual(usage["total_tokens"], 1280)

        text_wrapped, usage, err_kind, _err = ui_review._parse_runner_output(
            cli="grok",
            stdout_text=json.dumps({"text": json.dumps(verdict), "response": "ignored prose"}),
            stderr_text="",
            returncode=0,
            timed_out=False,
        )
        self.assertEqual(err_kind, "")
        self.assertEqual(text_wrapped["decision"], "pass")

        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        with mock.patch("hflow.ui_review.subprocess.Popen", return_value=_FakePopen(stdout=wrapped_stdout)):
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="grok:grok-4.7@500k", review_mode="keyframes"),
                model_stack_obj=self.stack,
            )
        self.assertEqual(result.decision, "pass")
        self.assertEqual(result.review_meta["cli"], "grok")
        self.assertEqual(result.review_meta["model_id"], "grok-4.7@500k")
        self.assertEqual(result.review_meta["tokens"]["source"], "cli_reported")
        self.assertEqual(result.review_meta["tokens"]["total_tokens"], 1280)

    def test_claude_envelope_still_reports_cost(self) -> None:
        _parsed, usage, err_kind, _err = ui_review._parse_runner_output(
            cli="claude",
            stdout_text=json.dumps({
                "structured_output": _pass_verdict("kf_01.png"),
                "total_cost_usd": 0.042,
                "usage": {"input_tokens": 10, "output_tokens": 2, "total_tokens": 12},
            }),
            stderr_text="",
            returncode=0,
            timed_out=False,
        )
        self.assertEqual(err_kind, "")
        self.assertAlmostEqual(usage["actual_cost_usd"], 0.042)

    def test_dual_review_merges_fail_over_pass_and_dedupes_findings(self) -> None:
        primary = _pass_verdict("recording.mp4", "Video looks complete.")
        primary["criteria_results"] = [{
            "criterion": "Save button is visible",
            "status": "pass",
            "evidence": "Save is shown in the video.",
            "timestamp_sec": 1.0,
        }]
        primary["visual_evidence"] = ["Save", "Dashboard", "Ready"]
        primary["advisory_p1"] = [{
            "timestamp_sec": 1.2,
            "category": "alignment_or_spacing_polish",
            "summary": "Badge sits slightly high",
            "evidence": "Badge is 2px above the title.",
            "suggested_fix": "Align the badge.",
            "confidence": 0.4,
        }]
        secondary = {
            "decision": "fail",
            "summary": "Keyframe misses the save control.",
            "inspected_artifacts": ["kf_01.png"],
            "blocking_p0": [{
                "timestamp_sec": 2.0,
                "category": "interaction_no_response",
                "summary": "Save click does nothing",
                "evidence": "Button labeled Save stays idle.",
                "suggested_fix": "Wire the click handler.",
                "confidence": 0.93,
            }],
            "advisory_p1": [{
                "timestamp_sec": 1.4,
                "category": "alignment_or_spacing_polish",
                "summary": "Badge sits slightly high",
                "evidence": "Same badge offset.",
                "suggested_fix": "Align the badge.",
                "confidence": 0.7,
            }],
            "criteria_results": [{
                "criterion": "Save button is visible",
                "status": "fail",
                "evidence": "Keyframe shows no Save label.",
                "timestamp_sec": 2.0,
            }],
            "visual_evidence": ["Dashboard", "Export", "Settings"],
        }
        merged = ui_review._merge_dual_verdicts(primary, secondary)
        self.assertEqual(merged["decision"], "fail")
        self.assertEqual(merged["criteria_results"][0]["status"], "fail")
        self.assertEqual(len(merged["advisory_p1"]), 1)
        self.assertEqual(merged["advisory_p1"][0]["confidence"], 0.7)
        self.assertEqual(
            merged["visual_evidence"],
            ["Save", "Dashboard", "Ready", "Export", "Settings"],
        )

        vid = _write_dummy_video(self.tmp / "recording.mp4", 4096)
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"agy", "codex"}, stack=self.stack)
        calls: list[str] = []

        def fake_popen(cmd, **kwargs):
            calls.append(cmd[0])
            if cmd[0] == "agy":
                return _FakePopen(stdout=json.dumps({
                    "status": "SUCCESS",
                    "structured_output": primary,
                    "usage": {"input_tokens": 30000, "output_tokens": 100, "total_tokens": 30100},
                }))
            verdict_json = json.dumps(secondary)
            jsonl = "\n".join([
                json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": verdict_json}}),
                json.dumps({"type": "turn.completed", "usage": {"input_tokens": 4000, "output_tokens": 50}}),
            ])
            return _FakePopen(stdout=jsonl)

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(
                    reviewer="agy:gemini-4-carbon-low",
                    review_mode="video",
                    dual_review=True,
                    acceptance_criteria=["Save button is visible"],
                ),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(calls, ["agy", "codex"])
        self.assertEqual(result.decision, "fail")
        self.assertEqual(result.review_meta["cli"], "agy")
        self.assertEqual(result.review_meta["effective_tier"], "video")
        self.assertEqual(result.review_meta["fallback_attempts"], [])
        categories = [item["category"] for item in result.blocking_p0]
        self.assertIn("interaction_no_response", categories)
        self.assertIn("requirement_not_met", categories)
        self.assertEqual(result.criteria_results[0]["status"], "fail")
        self.assertEqual(result.secondary_review["cli"], "codex")
        self.assertEqual(result.secondary_review["effective_tier"], "keyframes")
        self.assertEqual(result.secondary_review["criteria_fail_count"], 1)
        dumped = result.to_dict()
        self.assertEqual(dumped["review"]["secondary_review"]["cli"], "codex")
        self.assertEqual(dumped["verdict"]["criteria_results"][0]["status"], "fail")

        calls.clear()
        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            single = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-low", review_mode="video", dual_review=False),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(calls, ["agy"])
        self.assertEqual(single.secondary_review, {})
        self.assertEqual(single.decision, "pass")

    def test_grok_keyframes_dual_review_invokes_second_reviewer(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"grok", "codex"}, stack=self.stack)
        calls: list[str] = []
        primary = _pass_verdict("kf_01.png", "Grok saw the dashboard.")

        def fake_popen(cmd, **kwargs):
            del kwargs
            calls.append(cmd[0])
            if cmd[0] == "grok":
                return _FakePopen(stdout=json.dumps(primary))
            verdict_json = json.dumps(_pass_verdict("kf_01.png", "Codex agrees."))
            jsonl = "\n".join([
                json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": verdict_json}}),
                json.dumps({"type": "turn.completed", "usage": {"input_tokens": 10, "output_tokens": 2}}),
            ])
            return _FakePopen(stdout=jsonl)

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="grok", review_mode="keyframes", dual_review=True),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(calls, ["grok", "codex"])
        self.assertEqual(result.review_meta["cli"], "grok")
        self.assertEqual(result.review_meta["effective_tier"], "keyframes")
        self.assertEqual(result.secondary_review["cli"], "codex")
        self.assertEqual(result.secondary_review["effective_tier"], "keyframes")
        self.assertEqual(result.decision, "pass")

    def test_dual_review_after_failover_does_not_repeat_the_winner(self) -> None:
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"grok", "codex", "claude"}, stack=self.stack)
        calls: list[str] = []
        agreed = _pass_verdict("kf_01.png", "Second reviewer agrees.")

        def fake_popen(cmd, **kwargs):
            del kwargs
            calls.append(cmd[0])
            if cmd[0] == "grok":
                return _FakePopen(stdout="", stderr="429 rate limit", returncode=1)
            if cmd[0] == "codex":
                verdict_json = json.dumps(_pass_verdict("kf_01.png", "Codex recovered the review."))
                jsonl = "\n".join([
                    json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": verdict_json}}),
                    json.dumps({"type": "turn.completed", "usage": {"input_tokens": 10, "output_tokens": 2}}),
                ])
                return _FakePopen(stdout=jsonl)
            return _FakePopen(stdout=json.dumps(agreed))

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="grok", review_mode="keyframes", dual_review=True),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(calls, ["grok", "codex", "claude"])
        self.assertEqual(result.review_meta["cli"], "codex")
        self.assertEqual(result.review_meta["fallback_attempts"][0]["cli"], "grok")
        self.assertEqual(result.secondary_review["cli"], "claude")
        self.assertEqual(result.decision, "pass")

    def test_criterion_matching_rejects_prefix_collision_and_contradicting_fails(self) -> None:
        prefix = "A" * 410
        configured = [f"{prefix} expected-alpha"]
        short_echo = ui_review._criterion_prompt_label(configured[0])

        # 1) Different full criterion sharing the same 400-char prefix must NOT satisfy
        wrong_long = [{"criterion": f"{prefix} different-beta", "status": "pass", "evidence": "seen", "timestamp_sec": 1.0}]
        self.assertFalse(ui_review.configured_criteria_satisfied(wrong_long, configured))

        # 2) Pass followed by fail under the same shortened prompt echo must FAIL
        pass_then_fail = [
            {"criterion": short_echo, "status": "pass", "evidence": "seen", "timestamp_sec": 1.0},
            {"criterion": short_echo, "status": "fail", "evidence": "broken", "timestamp_sec": 2.0},
        ]
        self.assertFalse(ui_review.configured_criteria_satisfied(pass_then_fail, configured))

        # 3) Full-label pass contradicted by shortened-label fail must FAIL
        full_pass_short_fail = [
            {"criterion": configured[0], "status": "pass", "evidence": "seen", "timestamp_sec": 1.0},
            {"criterion": short_echo, "status": "fail", "evidence": "contradicted", "timestamp_sec": 2.0},
        ]
        self.assertFalse(ui_review.configured_criteria_satisfied(full_pass_short_fail, configured))

        # 4) Exact unambiguous shortened echo with pass+evidence satisfies
        short_pass = [{"criterion": short_echo, "status": "pass", "evidence": "verified", "timestamp_sec": 1.0}]
        self.assertTrue(ui_review.configured_criteria_satisfied(short_pass, configured))

        # 5) One pass row cannot satisfy two distinct configured criteria even when
        #    one criterion's shortened prompt alias equals another criterion's full id.
        c_short = short_echo
        c_long = configured[0]
        single_row = [{"criterion": c_short, "status": "pass", "evidence": "seen once", "timestamp_sec": 1.0}]
        self.assertFalse(ui_review.configured_criteria_satisfied(single_row, [c_short, c_long]))

    def test_dual_review_runs_second_pass_after_native_video_failover(self) -> None:
        vid = self.tmp / "recording.mp4"
        vid.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"\x00" * 4096)
        kf = self.tmp / "kf_01.png"
        kf.write_bytes(_make_png_bytes(32, 32, solid_rgb=None))
        resources = _FakeResources({"agy", "codex", "grok"}, stack=self.stack)
        calls: list[str] = []

        def fake_popen(cmd, **kwargs):
            del kwargs
            calls.append(cmd[0])
            if cmd[0] == "agy":
                return _FakePopen(stdout="", stderr="print_timeout", returncode=3)
            if cmd[0] == "codex":
                verdict_json = json.dumps(_pass_verdict("kf_01.png", "Codex saw frames."))
                jsonl = "\n".join([
                    json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": verdict_json}}),
                    json.dumps({"type": "turn.completed", "usage": {"input_tokens": 10, "output_tokens": 2}}),
                ])
                return _FakePopen(stdout=jsonl)
            return _FakePopen(stdout=json.dumps(_pass_verdict("kf_01.png", "Grok second pass agrees.")))

        with mock.patch("hflow.ui_review.shutil.which", return_value=None), \
             mock.patch("hflow.ui_review.subprocess.Popen", side_effect=fake_popen):
            result = ui_review.run_vlm_review(
                video_path=vid,
                keyframe_paths=[kf],
                policy=UiVerifyPolicy(reviewer="agy:gemini-4-carbon-low", review_mode="video", dual_review=True),
                resources=resources,
                model_stack_obj=self.stack,
            )
        self.assertEqual(calls, ["agy", "codex", "grok"])
        self.assertEqual(result.review_meta["cli"], "codex")
        self.assertEqual(result.secondary_review["cli"], "grok")
        self.assertEqual(result.decision, "pass")

    def test_heavy_agy_coding_pin_steps_down_to_lighter_same_family_for_auto_vlm(self) -> None:
        stack = model_stack.ModelStack(
            catalog=_sample_agy_catalog(),
            config={"model_stack": {"pins": {"agy": "gemini-4-neon-xhigh"}}},
            env={},
        )
        resources = _FakeResources({"agy"}, stack=stack)
        env_clear = {
            "HFLOW_UI_VERIFY_REVIEWER": "",
            "HFLOW_UI_VERIFY_MODEL": "",
            "HFLOW_UI_VERIFY_EFFORT": "",
            "HFLOW_AGY_MODEL": "",
        }
        with mock.patch.dict(os.environ, env_clear, clear=False):
            # Default medium risk steps down xhigh coding pin to same-family low
            sel_med = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(), risk_tier="medium", resources=resources, model_stack_obj=stack,
            )
            self.assertEqual(sel_med.model_id, "gemini-4-neon-low")
            self.assertEqual(sel_med.effort, "low")

            # High risk steps down xhigh coding pin to same-family medium
            sel_high = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(), risk_tier="high", resources=resources, model_stack_obj=stack,
            )
            self.assertEqual(sel_high.model_id, "gemini-4-neon-medium")
            self.assertEqual(sel_high.effort, "medium")

            # Explicit reviewer pin still honors xhigh
            sel_explicit = ui_review.resolve_vlm_reviewer(
                UiVerifyPolicy(reviewer="agy:gemini-4-neon-xhigh"),
                risk_tier="medium", resources=resources, model_stack_obj=stack,
            )
            self.assertEqual(sel_explicit.model_id, "gemini-4-neon-xhigh")
            self.assertEqual(sel_explicit.effort, "xhigh")

    def test_keyframe_dedupe_downscale_and_stage_media_timing_separation(self) -> None:
        kf_a1 = self.tmp / "kf_01.png"
        kf_a2 = self.tmp / "kf_02.png"
        kf_b1 = self.tmp / "kf_03.png"
        bytes_a = _make_png_bytes(32, 32, solid_rgb=None)
        bytes_b = _make_png_bytes(40, 32, solid_rgb=None)
        kf_a1.write_bytes(bytes_a)
        kf_a2.write_bytes(bytes_a)
        kf_b1.write_bytes(bytes_b)

        selected = ui_review._select_keyframes_for_tier(
            [str(kf_a1), str(kf_a2), str(kf_b1)], "keyframes",
        )
        self.assertEqual(selected, [str(kf_a1), str(kf_b1)])

        # _downscale_staged_png invokes sips -Z only when oversized
        big = self.tmp / "big.png"
        big.write_bytes(bytes_a)
        sips_calls: list[list[str]] = []

        def fake_run(cmd, **_kwargs):
            sips_calls.append(list(cmd))
            big.write_bytes(_make_png_bytes(16, 10, solid_rgb=None))
            return type("Proc", (), {"returncode": 0})()

        with mock.patch("hflow.ui_review.shutil.which", return_value="/usr/bin/sips"), \
             mock.patch("hflow.ui_review.subprocess.run", side_effect=fake_run):
            size_after, w_after, h_after = ui_review._downscale_staged_png(
                big, width=3456, height=2234, size_bytes=1200000, max_dim=1600,
            )
            self.assertEqual(sips_calls, [["/usr/bin/sips", "-Z", "1600", str(big)]])
            self.assertEqual((w_after, h_after), (16, 10))
            self.assertGreater(size_after, 0)

            # Small image skips sips completely
            sips_calls.clear()
            size_small, w_s, h_s = ui_review._downscale_staged_png(
                big, width=800, height=600, size_bytes=50000, max_dim=1600,
            )
            self.assertEqual(sips_calls, [])
            self.assertEqual((size_small, w_s, h_s), (50000, 800, 600))


if __name__ == "__main__":
    unittest.main()
