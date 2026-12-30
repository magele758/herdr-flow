"""Offline tests for Koto/generic desktop agent_report VLM debugging (ui_review)."""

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


def _encode_png(width: int, height: int, pixel_for) -> bytes:
    raw_rows: list[bytes] = []
    for y in range(height):
        row = bytearray(width * 3)
        for x in range(width):
            offset = x * 3
            row[offset : offset + 3] = bytes(pixel_for(x, y))
        raw_rows.append(bytes([0]) + bytes(row))
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        ui_review.PNG_SIGNATURE
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", zlib.compress(b"".join(raw_rows)))
        + _png_chunk(b"IEND", b"")
    )


def _make_diverse_png_bytes(width: int = 24, height: int = 24) -> bytes:
    def pixel(x: int, y: int) -> tuple[int, int, int]:
        if y < height // 2 and x < width // 2:
            return (245, 245, 245)
        if y < height // 2:
            return (220, 20, 20)
        if x < width // 2:
            return (20, 80, 220)
        return (140, 180, 60)

    return _encode_png(width, height, pixel)


def _make_blank_png_bytes(width: int = 24, height: int = 24) -> bytes:
    return _encode_png(width, height, lambda _x, _y: (250, 250, 250))


def _sample_agent_report() -> dict:
    return {
        "status": "FAIL",
        "overall": "FAIL",
        "summary": "Save flow blocked after submit",
        "notes": "Save flow blocked after submit",
        "observations": [
            "Toast visible: Save failed, retry later",
            "Save button stayed disabled after click",
        ],
        "cases": [
            {"name": "Open editor", "status": "PASS", "evidence": "Editor canvas visible"},
            {"name": "Save document", "status": "FAIL", "evidence": "Save button stayed disabled"},
            {"name": "Export PDF", "status": "BLOCKED", "evidence": "Depends on save"},
        ],
    }


class UiReviewKotoTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-ui-review-koto-")
        self.tmp = Path(self._tmp.name)
        self.keyframe = self.tmp / "kf_01.png"
        self.keyframe.write_bytes(_make_diverse_png_bytes())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    # -- telemetry redaction -------------------------------------------------

    def test_redact_telemetry_preserves_agent_report_koto_debug_and_redacts_secrets(self) -> None:
        dirty_home = "/Users/" + "jdoe/work/app"
        dirty_token = "sk" + "-1234567890abcdefghijklmn"
        dirty_bearer = "abcdEFGHijklMNOP1234"
        dirty_password = "supersecretpw"
        dirty_xsec = "xsec_token=" + "live-secret-value-999"
        report = _sample_agent_report()
        report["notes"] = f"Failed near {dirty_home}/src/App.tsx {dirty_xsec}"
        telemetry = {
            "driver": "koto",
            "agent_report": report,
            "koto_logs": [
                f"ERROR save failed token={dirty_token}",
                f"ERROR auth failed Authorization: Bearer {dirty_bearer}",
            ],
            "koto_telemetry": {"url": "http://127.0.0.1/app", "password": dirty_password},
            "koto_snapshot": {"window": "Editor", "note": f"password={dirty_password}"},
            "server_logs": [
                {
                    "source": f"{dirty_home}/logs/api.log",
                    "kind": "file_delta",
                    "bytes_delta": 512,
                    "error_count": 1,
                    "error_lines": [f"ERROR persist failed {dirty_xsec}"],
                    "tail": "ERROR persist failed",
                }
            ],
            "authorization": "Bearer " + "should-be-dropped",
        }

        clean = ui_review._redact_telemetry(telemetry)

        self.assertEqual(clean.get("driver"), "koto")
        self.assertNotIn("authorization", clean)
        self.assertIsInstance(clean.get("agent_report"), dict)
        self.assertEqual(clean["agent_report"]["status"], "FAIL")
        self.assertEqual(len(clean["agent_report"]["cases"]), 3)
        self.assertEqual(clean["agent_report"]["cases"][1]["status"], "FAIL")
        self.assertEqual(clean["agent_report"]["cases"][2]["status"], "BLOCKED")
        self.assertEqual(len(clean["agent_report"]["observations"]), 2)
        self.assertIsInstance(clean.get("koto_logs"), list)
        self.assertEqual(len(clean["koto_logs"]), 2)
        self.assertIsInstance(clean.get("koto_telemetry"), dict)
        self.assertEqual(clean["koto_telemetry"]["url"], "http://127.0.0.1/app")
        self.assertIsInstance(clean.get("koto_snapshot"), dict)
        self.assertEqual(clean["koto_snapshot"]["window"], "Editor")
        self.assertIsInstance(clean.get("server_logs"), list)
        self.assertEqual(clean["server_logs"][0]["error_count"], 1)
        self.assertNotIn("password", clean["koto_telemetry"])

        dumped = json.dumps(clean, ensure_ascii=False)
        self.assertNotIn(dirty_token, dumped)
        self.assertNotIn(dirty_bearer, dumped)
        self.assertNotIn(dirty_password, dumped)
        self.assertNotIn("live-secret-value-999", dumped)
        self.assertNotIn("/Users/" + "jdoe", dumped)
        self.assertIn("<REDACTED_SECRET>", dumped)

    def test_redact_telemetry_normalizes_camel_case_agent_and_koto_aliases(self) -> None:
        report = json.dumps(_sample_agent_report(), ensure_ascii=False)
        logs = json.dumps([{"source": "koto.log", "error_count": 1, "error_lines": ["ERROR boom"]}])
        telemetry = {
            "driver": "koto",
            "kotoReport": report,
            "kotoLogs": logs,
            "kotoTelemetry": {"url": "http://127.0.0.1/app", "max_turns": 3},
            "kotoSnapshot": {"window": "Editor", "elements": 12},
        }

        clean = ui_review._redact_telemetry(telemetry)

        self.assertIsInstance(clean["agent_report"], dict)
        self.assertEqual(clean["agent_report"]["cases"][0]["status"], "PASS")
        self.assertEqual(clean["koto_logs"][0]["error_lines"][0], "ERROR boom")
        self.assertEqual(clean["koto_telemetry"]["max_turns"], 3)
        self.assertEqual(clean["koto_snapshot"]["elements"], 12)
        for alias in ("kotoReport", "kotoLogs", "kotoTelemetry", "kotoSnapshot"):
            self.assertNotIn(alias, clean)

    def test_redact_telemetry_normalizes_agent_report_camel_alias(self) -> None:
        clean = ui_review._redact_telemetry({
            "driver": "koto",
            "agentReport": json.dumps(_sample_agent_report(), ensure_ascii=False),
        })
        self.assertIsInstance(clean["agent_report"], dict)
        self.assertEqual(clean["agent_report"]["status"], "FAIL")
        self.assertNotIn("agentReport", clean)

    def test_redact_telemetry_skydive_keys_unchanged_when_agent_keys_absent(self) -> None:
        telemetry = {
            "driver": "skydive",
            "skydive_report": {"status": "FAIL", "cases": [{"name": "A", "status": "FAIL"}]},
            "server_logs": [{"source": "app.log", "error_count": 1, "error_lines": ["ERROR boom"]}],
        }
        clean = ui_review._redact_telemetry(telemetry)
        self.assertEqual(clean["skydive_report"]["status"], "FAIL")
        self.assertNotIn("agent_report", clean)
        self.assertNotIn("skydiveReport", clean)
        self.assertNotIn("serverLogs", clean)

    # -- generalized report helpers -----------------------------------------

    def test_agent_report_label_and_lookup_helpers(self) -> None:
        self.assertEqual(ui_review._agent_report_label({"driver": "koto"}), "Koto")
        self.assertEqual(ui_review._agent_report_label({"driver": "skydive"}), "Skydive")
        self.assertEqual(ui_review._agent_report_label({"skydive_report": {}}), "Skydive")
        self.assertEqual(ui_review._agent_report_label({"agent_report": {}}), "Desktop agent")
        self.assertEqual(ui_review._agent_report_label({}), "Desktop agent")
        self.assertEqual(ui_review._agent_report_label(None), "Desktop agent")

        both = {
            "driver": "koto",
            "agent_report": {"status": "FAIL", "cases": [{"name": "A"}]},
            "skydive_report": {"status": "PASS", "cases": [{"name": "B"}]},
        }
        self.assertEqual(ui_review._lookup_agent_report(both)["status"], "FAIL")

        fallback = {"driver": "koto", "skydive_report": {"status": "PASS"}}
        self.assertEqual(ui_review._lookup_agent_report(fallback)["status"], "PASS")

        self.assertEqual(
            ui_review._agent_report_cases({"criteria": [{"name": "c"}]}),
            [{"name": "c"}],
        )
        self.assertEqual(ui_review._agent_report_cases("not-a-report"), [])
        self.assertEqual(
            ui_review._skydive_report_cases({"checks": [{"name": "k"}]}),
            ui_review._agent_report_cases({"checks": [{"name": "k"}]}),
        )

    # -- Stage 0 -------------------------------------------------------------

    def test_stage0_accepts_keyframe_only_koto_capture_with_soft_signals(self) -> None:
        telemetry = {
            "driver": "koto",
            "agent_report": _sample_agent_report(),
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
        self.assertEqual(stage0.blocking_p0, [])
        self.assertIn("Koto report status=FAIL", stage0.soft_signals)
        self.assertIn("Koto case FAIL: Save document", stage0.soft_signals)
        self.assertIn("Koto case BLOCKED: Export PDF", stage0.soft_signals)
        self.assertTrue(any("Server log errors" in item for item in stage0.soft_signals))
        self.assertFalse(any(item.startswith("Skydive") for item in stage0.soft_signals))

    def test_stage0_koto_blocked_overall_emits_soft_signal_without_short_circuit(self) -> None:
        telemetry = {
            "driver": "koto",
            "agent_report": {
                "status": "BLOCKED",
                "cases": [{"name": "Export PDF", "status": "BLOCKED", "evidence": "depends on save"}],
            },
        }
        stage0 = ui_review.run_stage0_precheck(
            keyframe_paths=[self.keyframe],
            telemetry=telemetry,
        )
        self.assertTrue(stage0.ok)
        self.assertFalse(stage0.short_circuit)
        self.assertEqual(stage0.blocking_p0, [])
        self.assertIn("Koto report status=BLOCKED", stage0.soft_signals)
        self.assertIn("Koto case BLOCKED: Export PDF", stage0.soft_signals)

    def test_stage0_koto_without_video_or_keyframes_is_inconclusive(self) -> None:
        stage0 = ui_review.run_stage0_precheck(
            video_path=None,
            keyframe_paths=[],
            telemetry={"driver": "koto", "agent_report": _sample_agent_report()},
        )
        self.assertFalse(stage0.ok)
        self.assertTrue(stage0.short_circuit)
        self.assertEqual(stage0.decision, "inconclusive")
        self.assertEqual(stage0.reason, "media_missing_or_empty")

    def test_stage0_koto_blank_keyframes_still_fail_with_blank_screen_p0(self) -> None:
        blank = self.tmp / "kf_blank.png"
        blank.write_bytes(_make_blank_png_bytes())
        stage0 = ui_review.run_stage0_precheck(
            keyframe_paths=[blank],
            telemetry={"driver": "koto", "agent_report": _sample_agent_report()},
        )
        self.assertFalse(stage0.ok)
        self.assertEqual(stage0.decision, "fail")
        self.assertEqual(stage0.blocking_p0[0]["category"], "blank_screen")
        self.assertIn("Koto report status=FAIL", stage0.soft_signals)

    # -- VLM prompt ----------------------------------------------------------

    def _build_koto_prompt(self, telemetry: dict) -> str:
        return ui_review._build_vlm_prompt(
            selection=ui_review.ReviewerSelection(cli="agy", model_family="gemini"),
            staged_media_dir=self.tmp / "media",
            video_name="",
            keyframe_names=["kf_01.png"],
            telemetry_obj=ui_review._redact_telemetry(telemetry),
            soft_signals=["Koto report status=FAIL"],
            task_context="Verify desktop save flow",
            acceptance_criteria=["Save document succeeds"],
        )

    def test_vlm_prompt_includes_koto_agent_report_observations_and_logs(self) -> None:
        dirty_token = "sk" + "-1234567890abcdefghijklmn"
        telemetry = {
            "driver": "koto",
            "agent_report": _sample_agent_report(),
            "koto_logs": [
                f"ERROR save failed token={dirty_token}",
                "INFO click Save at (420, 310)",
            ],
            "koto_telemetry": {"url": "http://127.0.0.1/app", "max_turns": 4},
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
        prompt = self._build_koto_prompt(telemetry)

        self.assertIn("Koto structured report and correlated server logs:", prompt)
        self.assertIn("You MAY also use the provided Koto structured report", prompt)
        self.assertIn("Cross-check Koto case statuses", prompt)
        self.assertIn("PASS/FAIL/BLOCKED", prompt)
        self.assertIn("blocking_p0 defects", prompt)
        self.assertIn("Koto overall status: FAIL", prompt)
        self.assertIn("Koto notes: Save flow blocked after submit", prompt)
        self.assertIn("Koto observations:", prompt)
        self.assertIn("Toast visible: Save failed, retry later", prompt)
        self.assertIn("[FAIL] Save document", prompt)
        self.assertIn("[BLOCKED] Export PDF", prompt)
        self.assertIn("Koto logs:", prompt)
        self.assertIn("INFO click Save at (420, 310)", prompt)
        self.assertIn("Koto telemetry:", prompt)
        self.assertIn("ERROR NullPointerException: save failed", prompt)
        self.assertIn("Redacted Koto/logs payload:", prompt)
        self.assertNotIn("ONLY cite what is directly visible on screen", prompt)
        self.assertNotIn(dirty_token, prompt)

    def test_vlm_prompt_koto_falls_back_to_skydive_report_key(self) -> None:
        telemetry = {
            "driver": "koto",
            "skydive_report": {
                "status": "FAIL",
                "cases": [{"name": "Save document", "status": "FAIL", "evidence": "disabled"}],
            },
        }
        prompt = self._build_koto_prompt(telemetry)
        self.assertIn("Koto structured report and correlated server logs:", prompt)
        self.assertIn("Koto overall status: FAIL", prompt)
        self.assertIn("[FAIL] Save document", prompt)
        self.assertNotIn("Skydive structured report", prompt)

    def test_vlm_prompt_generic_agent_report_uses_desktop_agent_label(self) -> None:
        telemetry = {
            "agent_report": {
                "summary": "Editor window never appeared",
                "observations": ["Desktop stayed on login screen"],
                "cases": [{"name": "Open editor", "status": "FAIL"}],
            }
        }
        prompt = self._build_koto_prompt(telemetry)
        self.assertIn("Desktop agent structured report and correlated server logs:", prompt)
        self.assertIn("Desktop agent observations:", prompt)
        self.assertIn("[FAIL] Open editor", prompt)
        self.assertNotIn("ONLY cite what is directly visible on screen", prompt)

    def test_vlm_prompt_koto_report_only_renders_labeled_section(self) -> None:
        prompt = self._build_koto_prompt({
            "driver": "koto",
            "agent_report": {"status": "PASS", "cases": []},
        })
        self.assertIn("Koto structured report and correlated server logs:", prompt)
        self.assertIn("Koto overall status: PASS", prompt)

    def test_skydive_fail_not_shadowed_by_generic_agent_report_pass(self) -> None:
        telemetry = {
            "driver": "skydive",
            "skydive_report": {"status": "FAIL", "notes": "Skydive failure", "cases": []},
            "agent_report": {"overall": "PASS", "summary": "Generic pass", "cases": []},
        }
        stage0 = ui_review.run_stage0_precheck(keyframe_paths=[self.keyframe], telemetry=telemetry)
        self.assertTrue(any("Skydive report status=FAIL" in sig for sig in stage0.soft_signals))
        prompt = self._build_koto_prompt(telemetry)
        self.assertIn("Skydive overall status: FAIL", prompt)

    def test_quoted_json_credentials_and_refresh_token_redacted_in_vlm_prompt(self) -> None:
        telemetry = {
            "driver": "koto",
            "agent_report": {
                "overall": "FAIL",
                "summary": 'Auth error {"token": "tok-leak-99", "refreshToken": "rt-leak-99"}',
                "refreshToken": "rt-struct-99",
            },
            "server_logs": [
                {"source": "api.log", "error_count": 1, "error_lines": ['{"apiKey": "ak-leak-99"}'], "tail": '{"password": "pw-leak-99"}'},
            ],
        }
        clean = ui_review._redact_telemetry(telemetry)
        prompt = self._build_koto_prompt(clean)
        for leak in ("tok-leak-99", "rt-leak-99", "rt-struct-99", "ak-leak-99", "pw-leak-99"):
            self.assertNotIn(leak, json.dumps(clean))
            self.assertNotIn(leak, prompt)

    def test_apostrophe_in_double_quoted_json_secret_is_redacted(self) -> None:
        secret = "fixture'apostrophe-ui-review"
        cleaned = ui_review._redact_text(f'{{"clientSecret": "{secret}"}}')
        self.assertNotIn(secret, cleaned)
        self.assertIn("<REDACTED_SECRET>", cleaned)

    def test_direct_vlm_review_enforces_koto_confirm_block_without_media(self) -> None:
        res = ui_review.run_vlm_review(
            video_path=None,
            keyframe_paths=[],
            telemetry={
                "driver": "koto",
                "koto_status": "blocked",
                "koto_confirm_blocked": True,
                "agent_report": {"overall": "BLOCKED", "summary": "Denied pendingConfirm"},
            },
            policy=UiVerifyPolicy(mode="always", driver="koto"),
        )
        self.assertEqual(res.decision, "fail")
        self.assertTrue(any(f.get("category") == "koto_confirm_blocked" for f in res.blocking_p0))

    def test_query_string_redaction_does_not_leak_escaped_json_secret_suffix(self) -> None:
        raw = r'{"token": "https://a.test/?token=abc\"suffix-secret-99"}'
        cleaned = ui_review._redact_text(raw)
        self.assertNotIn("suffix-secret-99", cleaned)
        self.assertNotIn("abc", cleaned)

    def test_query_string_redaction_scrubs_full_value_containing_literal_backslash(self) -> None:
        raw = r"GET https://a.test/app?session=abc\def-secret-99&ok=1"
        cleaned = ui_review._redact_text(raw)
        self.assertNotIn("abc", cleaned)
        self.assertNotIn("def-secret-99", cleaned)
        self.assertIn("session=<REDACTED_SECRET>", cleaned)


if __name__ == "__main__":
    unittest.main()
