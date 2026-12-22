"""Offline tests for Skydive report + correlated server-log VLM debugging."""

from __future__ import annotations

import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
import zlib

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from hflow import ui_review
from hflow.contracts import UiVerifyPolicy


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def _make_diverse_png_bytes(width: int = 24, height: int = 24) -> bytes:
    raw_rows: list[bytes] = []
    for y in range(height):
        row = bytearray(width * 3)
        for x in range(width):
            if y < height // 2 and x < width // 2:
                rgb = (245, 245, 245)
            elif y < height // 2:
                rgb = (220, 20, 20)
            elif x < width // 2:
                rgb = (20, 80, 220)
            else:
                rgb = (140, 180, 60)
            offset = x * 3
            row[offset : offset + 3] = bytes(rgb)
        raw_rows.append(bytes([0]) + bytes(row))
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        ui_review.PNG_SIGNATURE
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(b"".join(raw_rows)))
        + _png_chunk(b"IEND", b"")
    )


def _sample_report() -> dict:
    return {
        "status": "FAIL",
        "notes": "Save flow blocked after submit",
        "cases": [
            {"name": "Open editor", "status": "PASS", "evidence": "Editor canvas visible"},
            {"name": "Save document", "status": "FAIL", "evidence": "Save button stayed disabled"},
            {"name": "Export PDF", "status": "BLOCKED", "evidence": "Depends on save"},
        ],
    }


def _sample_logs(*, dirty_home: str, dirty_token: str, dirty_bearer: str, dirty_password: str) -> list[dict]:
    tail_prefix = "INFO boot ok\n"
    tail_suffix = "MARKER_TAIL_END_UNIQUE"
    tail = tail_prefix + ("x" * 520) + f"\nERROR persist failed token={dirty_token} {tail_suffix}"
    return [
        {
            "source": dirty_home + "/logs/app.log",
            "kind": "file_delta",
            "bytes_delta": 2048,
            "error_count": 2,
            "error_lines": [
                f"ERROR persist failed Authorization: Bearer {dirty_bearer}",
                f"Traceback (most recent call last): password={dirty_password}",
            ],
            "tail": tail,
        }
    ]


class UiReviewSkydiveTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-skydive-")
        self.tmp = Path(self._tmp.name)
        self.keyframe = self.tmp / "kf_01.png"
        self.keyframe.write_bytes(_make_diverse_png_bytes())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_redact_telemetry_preserves_skydive_structures_and_redacts_secrets(self) -> None:
        dirty_home = "/Users/" + "jdoe/work/app"
        dirty_token = "sk" + "-1234567890abcdefghijklmn"
        dirty_bearer = "abcdEFGHijklMNOP1234"
        dirty_password = "supersecretpw"
        dirty_xsec = "xsec_token=" + "live-secret-value-999"
        report = _sample_report()
        report["notes"] = f"Failed near {dirty_home}/src/App.tsx {dirty_xsec}"
        logs = _sample_logs(
            dirty_home=dirty_home,
            dirty_token=dirty_token,
            dirty_bearer=dirty_bearer,
            dirty_password=dirty_password,
        )
        telemetry = {
            "driver": "skydive",
            "skydive_report": report,
            "server_logs": logs,
            "authorization": "Bearer " + "should-be-dropped",
        }

        clean = ui_review._redact_telemetry(telemetry)

        self.assertEqual(clean.get("driver"), "skydive")
        self.assertNotIn("authorization", clean)
        self.assertIsInstance(clean.get("skydive_report"), dict)
        self.assertIsInstance(clean.get("server_logs"), list)
        self.assertEqual(clean["skydive_report"]["status"], "FAIL")
        self.assertEqual(len(clean["skydive_report"]["cases"]), 3)
        self.assertEqual(clean["skydive_report"]["cases"][1]["status"], "FAIL")
        self.assertEqual(clean["skydive_report"]["cases"][2]["status"], "BLOCKED")
        self.assertIsInstance(clean["server_logs"][0]["error_lines"], list)
        self.assertEqual(clean["server_logs"][0]["error_count"], 2)

        dumped = json.dumps(clean, ensure_ascii=False)
        self.assertNotIn(dirty_token, dumped)
        self.assertNotIn(dirty_bearer, dumped)
        self.assertNotIn(dirty_password, dumped)
        self.assertNotIn("live-secret-value-999", dumped)
        self.assertNotIn("/Users/" + "jdoe", dumped)
        self.assertIn("MARKER_TAIL_END_UNIQUE", dumped)
        self.assertIn("<REDACTED_SECRET>", dumped)

    def test_redact_telemetry_accepts_camel_case_and_json_string_payloads(self) -> None:
        report = json.dumps(_sample_report(), ensure_ascii=False)
        logs = json.dumps(
            [{"source": "app.log", "error_count": 1, "error_lines": ["ERROR boom"], "tail": "ERROR boom"}]
        )
        clean = ui_review._redact_telemetry(
            {"driver": "skydive", "skydiveReport": report, "serverLogs": logs}
        )
        self.assertIsInstance(clean["skydive_report"], dict)
        self.assertEqual(clean["skydive_report"]["cases"][0]["status"], "PASS")
        self.assertIsInstance(clean["server_logs"], list)
        self.assertEqual(clean["server_logs"][0]["error_lines"][0], "ERROR boom")
        self.assertNotIn("skydiveReport", clean)
        self.assertNotIn("serverLogs", clean)

    def test_stage0_accepts_keyframe_only_skydive_capture(self) -> None:
        telemetry = {
            "driver": "skydive",
            "skydive_report": _sample_report(),
            "server_logs": [
                {
                    "source": "app.log",
                    "kind": "file_delta",
                    "bytes_delta": 128,
                    "error_count": 1,
                    "error_lines": ["ERROR save handler crashed"],
                    "tail": "ERROR save handler crashed",
                }
            ],
        }
        stage0 = ui_review.run_stage0_precheck(
            video_path=None,
            keyframe_paths=[self.keyframe],
            telemetry=telemetry,
            policy=UiVerifyPolicy(),
        )
        self.assertTrue(stage0.ok)
        self.assertFalse(stage0.short_circuit)
        self.assertEqual(stage0.decision, "pass")
        self.assertFalse(stage0.video_valid)
        self.assertEqual(len(stage0.valid_keyframes), 1)
        self.assertNotEqual(stage0.reason, "media_missing_or_empty")
        self.assertTrue(any("Skydive" in item for item in stage0.soft_signals))
        self.assertTrue(any("Server log errors" in item for item in stage0.soft_signals))

    def test_stage0_skydive_without_video_or_keyframes_is_missing_media(self) -> None:
        stage0 = ui_review.run_stage0_precheck(
            video_path=None,
            keyframe_paths=[],
            telemetry={"driver": "skydive", "skydive_report": _sample_report()},
        )
        self.assertFalse(stage0.ok)
        self.assertTrue(stage0.short_circuit)
        self.assertEqual(stage0.decision, "inconclusive")
        self.assertEqual(stage0.reason, "media_missing_or_empty")

    def test_stage0_does_not_short_circuit_on_skydive_fail_when_keyframes_exist(self) -> None:
        stage0 = ui_review.run_stage0_precheck(
            keyframe_paths=[self.keyframe],
            telemetry={"driver": "skydive", "skydive_report": {"status": "FAIL", "cases": []}},
        )
        self.assertTrue(stage0.ok)
        self.assertFalse(stage0.short_circuit)
        self.assertEqual(stage0.blocking_p0, [])

    def test_vlm_prompt_includes_skydive_report_and_server_log_correlation(self) -> None:
        telemetry = ui_review._redact_telemetry(
            {
                "driver": "skydive",
                "skydive_report": _sample_report(),
                "server_logs": [
                    {
                        "source": "app.log",
                        "kind": "file_delta",
                        "bytes_delta": 64,
                        "error_count": 1,
                        "error_lines": ["ERROR NullPointerException: save failed"],
                        "tail": "Traceback (most recent call last):\nERROR NullPointerException: save failed",
                    }
                ],
            }
        )
        prompt = ui_review._build_vlm_prompt(
            selection=ui_review.ReviewerSelection(cli="agy", model_family="gemini"),
            staged_media_dir=self.tmp / "media",
            video_name="",
            keyframe_names=["kf_01.png"],
            telemetry_obj=telemetry,
            soft_signals=["Skydive report status=FAIL"],
            task_context="Verify desktop save flow",
            acceptance_criteria=["Save document succeeds"],
        )
        self.assertIn("Skydive structured report and correlated server logs:", prompt)
        self.assertIn("PASS/FAIL/BLOCKED", prompt)
        self.assertIn("Cross-check Skydive case statuses", prompt)
        self.assertIn("server_logs error lines and stack traces", prompt)
        self.assertIn("blocking_p0 defects", prompt)
        self.assertIn("[FAIL] Save document", prompt)
        self.assertIn("[BLOCKED] Export PDF", prompt)
        self.assertIn("ERROR NullPointerException: save failed", prompt)
        self.assertIn("You MAY also use the provided Skydive structured report", prompt)
        self.assertNotIn("ONLY cite what is directly visible on screen", prompt)

    def test_vlm_prompt_without_skydive_payload_keeps_visual_only_rule(self) -> None:
        prompt = ui_review._build_vlm_prompt(
            selection=ui_review.ReviewerSelection(cli="agy", model_family="gemini"),
            staged_media_dir=self.tmp / "media",
            video_name="",
            keyframe_names=["kf_01.png"],
            telemetry_obj={},
            soft_signals=[],
            task_context="",
            acceptance_criteria=[],
        )
        self.assertIn("ONLY cite what is directly visible on screen", prompt)
        self.assertNotIn("Skydive structured report and correlated server logs:", prompt)


if __name__ == "__main__":
    unittest.main()
