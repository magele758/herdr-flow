"""Offline tests for UI task classification, capture, publish, and closeout gate."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from hflow.contracts import (
    UI_TELEMETRY_SUMMARY_TYPE,
    AuditVerdict,
    ExecutionSpec,
    UiVerifyPolicy,
)
from hflow import ui_review, ui_verify
from hflow.ui_verify import (
    UiCaptureResult,
    UiVerifyGateResult,
    capture_ui,
    classify_ui_task,
    closeout_gate,
    format_ui_verify_block,
    publish_ui_verify_bundle,
    run_ui_verification,
    waive_ui_verify,
)


class _RemoteCapturePool:
    def __init__(self, result: dict[str, object]) -> None:
        self.result = result
        self.calls: list[dict[str, object]] = []

    def run_remote_ui_capture(self, policy, **kwargs):
        self.calls.append({"policy": policy, **kwargs})
        return self.result


def _ui_cfg(**overrides: object) -> dict[str, object]:
    cfg: dict[str, object] = {
        "mode": "auto",
        "reviewer": "",
        "review_mode": "auto",
        "max_duration_secs": 20,
        "block_on": "p0",
        "dual_review": False,
        "cleanup_raw_capture": True,
    }
    cfg.update(overrides)
    return cfg


def _proc(code: int | None = 0, output: bytes = b"", *, pid: int = 424242, timeout: bool = False) -> MagicMock:
    proc = MagicMock()
    proc.pid = pid
    proc.returncode = code
    proc.poll.return_value = None if timeout else 0
    proc.wait.return_value = 0
    if timeout:
        proc.communicate.side_effect = subprocess.TimeoutExpired(cmd="ui", timeout=1)
        proc.wait.side_effect = subprocess.TimeoutExpired(cmd="ui", timeout=2)
    else:
        proc.communicate.return_value = (output, b"")
    proc.stdout = io.BytesIO(b"")
    return proc


class _Memory:
    def __init__(self, *, fail_first_video: bool = False) -> None:
        self.files: list[list[tuple[str, Path]]] = []
        self.verdicts: list[AuditVerdict] = []
        self.fail_first_video = fail_first_video

    def publish_artifact(self, run_id, task_id, attempt_id, *, base_sha, subject_sha, files, actor=""):
        del run_id, task_id, attempt_id, base_sha, subject_sha, actor
        if self.fail_first_video and any(kind == "ui_video" for kind, _path in files):
            self.fail_first_video = False
            raise RuntimeError("Artifact exceeds 104857600 bytes")
        self.files.append(list(files))
        return SimpleNamespace(manifest_id="artifact-1")

    def submit_verdict(self, verdict, *, actor=""):
        del actor
        self.verdicts.append(verdict)
        return Path("verdict.json"), verdict


class _Ledger:
    def __init__(self, verdicts: list[AuditVerdict] | None = None, manifests: list[ArtifactManifest] | None = None) -> None:
        self.verdicts = list(verdicts or [])
        self.manifests = list(manifests or [])
        self.verify_results: list[object] = []

    def list_verdicts(self, run_id, *, subject_sha=None, kind=None):
        rows = []
        for verdict in self.verdicts:
            if verdict.run_id != run_id:
                continue
            if kind is not None and verdict.kind != kind:
                continue
            if subject_sha is not None and verdict.subject_sha != subject_sha:
                continue
            rows.append(verdict)
        return rows

    def list_manifests(self, run_id, *, task_id=None):
        del task_id
        return [manifest for manifest in self.manifests if manifest.run_id == run_id]

    def save_verify_result(self, run_id, task_id, attempt_id, result):
        del run_id, task_id, attempt_id
        self.verify_results.append(result)


class ClassifyTests(unittest.TestCase):
    def setUp(self) -> None:
        ui_verify._PROBE_CACHE.clear()
        ui_verify._FP_CACHE.clear()
        self.tmp = tempfile.TemporaryDirectory(prefix="hflow-ui-cls-")
        self.work = self.tmp.name

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_explicit_non_ui_paths_do_not_spawn(self) -> None:
        spec = {
            "title": "Add ledger helper",
            "description": "persist rows in the store",
            "paths": ["src/hflow/ledger.py"],
        }
        with patch("hflow.ui_verify.subprocess.run") as run, patch("hflow.ui_verify.subprocess.Popen") as popen:
            decision = classify_ui_task(spec, work_dir=self.work)
        self.assertFalse(decision.should_run)
        self.assertEqual(decision.status, "not_run")
        self.assertEqual(decision.reason, "paths_non_ui")
        self.assertFalse(decision.is_ui_task)
        run.assert_not_called()
        popen.assert_not_called()

    def test_build_guide_required_are_not_ui_words(self) -> None:
        spec = {
            "title": "build the required guide",
            "description": "guide required for the build",
            "paths": [],
        }
        decision = classify_ui_task(spec, work_dir=self.work, changed_files=["README.md"])
        self.assertEqual(decision.reason, "non_ui_diff")
        self.assertFalse(decision.should_run)

    def test_strong_file_paths_skip_git(self) -> None:
        def boom(work_dir: str, base_sha: str) -> list[str]:
            del work_dir, base_sha
            raise AssertionError("git should not run")

        cases = [
            "src/hflow/viz_web.py",
            "src/hflow/config_ui.py",
            "web/index.html",
            "src/Button.tsx",
            "src/button.stories.ts",
            "mods/hflow-graph/main.js",
        ]
        for path in cases:
            with self.subTest(path=path):
                decision = classify_ui_task(
                    {"title": "touch files", "paths": [path]},
                    work_dir=self.work,
                    git_name_only=boom,
                )
                self.assertTrue(decision.should_run, path)
                self.assertEqual(decision.reason, "path_strong")
                self.assertIn(path, decision.matched_files)

    def test_mods_docs_are_not_strong(self) -> None:
        decision = classify_ui_task(
            {"title": "notes", "paths": ["mods/hflow-graph/README.md"]},
            work_dir=self.work,
            changed_files=["src/App.tsx"],
        )
        self.assertEqual(decision.reason, "paths_non_ui")

    def test_strong_text_only_falls_back_on_empty_or_unavailable_diff(self) -> None:
        spec = {"title": "Polish the React page", "description": "界面间距", "paths": ["src/hflow/ledger.py"]}
        for changed in ([], None):
            with self.subTest(changed=changed):
                decision = classify_ui_task(spec, work_dir=self.work, git_name_only=lambda *_: changed)
                self.assertEqual(decision.reason, "text_strong")
                self.assertTrue(decision.should_run)

    def test_backend_diff_overrides_ui_wording(self) -> None:
        changed = ["src/hflow/ledger.py", "tests/test_ledger.py", "README.md"]
        spec = {"title": "重构 dashboard 页面按钮的后端逻辑", "ui_verify": {"mode": "auto"}}
        for paths in ([], ["src/hflow/ledger.py"], ["src/components/view.py"]):
            with self.subTest(paths=paths):
                decision = classify_ui_task({**spec, "paths": paths}, work_dir=self.work, changed_files=changed)
                self.assertFalse(decision.should_run)
                self.assertEqual(decision.reason, "non_ui_diff")
        with patch.object(ui_verify, "capture_ui") as capture:
            result = run_ui_verification(spec, work_dir=self.work, git_name_only=lambda *_: changed)
        self.assertEqual((result.status, result.reason), ("not_run", "non_ui_diff"))
        capture.assert_not_called()

    def test_backend_diff_does_not_override_explicit_url(self) -> None:
        decision = classify_ui_task(
            UiVerifyPolicy(mode="auto", base_url="http://localhost:3000"), changed_files=["app.py"],
        )
        self.assertTrue(decision.should_run)
        self.assertEqual(decision.reason, "explicit")

    def test_weak_path_confirmed_by_weak_text_without_subprocess(self) -> None:
        with patch("hflow.ui_verify.subprocess.run") as run:
            decision = classify_ui_task(
                {"title": "调整按钮", "description": "", "paths": ["src/components/view.py"]},
                work_dir=self.work,
            )
        self.assertEqual(decision.reason, "path_weak_confirmed")
        self.assertTrue(decision.should_run)
        run.assert_not_called()

    def test_unconfirmed_weak_concrete_path_is_non_ui(self) -> None:
        with patch("hflow.ui_verify.subprocess.run") as run:
            decision = classify_ui_task(
                {"title": "adjust parser", "paths": ["src/components/view.py"]},
                work_dir=self.work,
            )
        self.assertEqual(decision.reason, "paths_non_ui")
        run.assert_not_called()

    def test_weak_diff_confirmed_by_package_fingerprint(self) -> None:
        pkg = Path(self.work) / "package.json"
        pkg.write_text(json.dumps({"dependencies": {"react": "18.0.0"}}), encoding="utf-8")
        decision = classify_ui_task(
            {"title": "update parser", "description": "no visual copy", "paths": []},
            work_dir=self.work,
            changed_files=["src/util.ts"],
        )
        self.assertEqual(decision.reason, "diff_weak_confirmed")
        self.assertIn("fingerprint", decision.matched_signals)

    def test_weak_diff_confirmed_by_weak_text(self) -> None:
        decision = classify_ui_task(
            {"title": "Tighten the dashboard layout", "paths": []},
            work_dir=self.work,
            changed_files=["src/util.ts"],
        )
        self.assertEqual(decision.reason, "diff_weak_confirmed")

    def test_negative_text_vetoes_weak_but_not_strong_files(self) -> None:
        pkg = Path(self.work) / "package.json"
        pkg.write_text(json.dumps({"devDependencies": {"vite": "5.0.0"}}), encoding="utf-8")
        weak = classify_ui_task(
            {"title": "docs: button tweak", "description": "readme typo", "paths": []},
            work_dir=self.work,
            changed_files=["src/components/a.ts"],
        )
        strong = classify_ui_task(
            {"title": "docs: typo", "paths": []},
            work_dir=self.work,
            changed_files=["src/App.tsx"],
        )
        self.assertEqual(weak.reason, "non_ui")
        self.assertEqual(strong.reason, "diff_strong")

    def test_git_callback_and_diff_unavailable(self) -> None:
        seen: list[tuple[str, str]] = []

        def names(work_dir: str, base_sha: str) -> list[str]:
            seen.append((work_dir, base_sha))
            return ["src/App.vue"]

        decision = classify_ui_task(
            {"title": "update", "paths": []},
            work_dir=self.work,
            base_sha="abc123",
            git_name_only=names,
        )
        self.assertEqual(decision.reason, "diff_strong")
        self.assertEqual(seen, [(self.work, "abc123")])
        missing = classify_ui_task(
            {"title": "update", "paths": []},
            work_dir=self.work,
            git_name_only=lambda _work, _sha: None,
        )
        self.assertEqual(missing.reason, "diff_unavailable")

        def explode(work_dir: str, base_sha: str) -> list[str]:
            del work_dir, base_sha
            raise RuntimeError("git down")

        exploded = classify_ui_task(
            {"title": "update", "paths": []},
            work_dir=self.work,
            git_name_only=explode,
        )
        self.assertEqual(exploded.reason, "diff_unavailable")

    def test_default_git_invokes_name_only_and_untracked(self) -> None:
        completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=b"src/app.py\0", stderr=b"")
        with patch("hflow.ui_verify.subprocess.run", return_value=completed) as run:
            decision = classify_ui_task(
                {"title": "touch parser", "paths": []},
                work_dir=self.work,
                base_sha="",
            )
        self.assertEqual(decision.reason, "non_ui_diff")
        self.assertGreaterEqual(run.call_count, 2)
        diff_argv = run.call_args_list[0].args[0]
        other_argv = run.call_args_list[1].args[0]
        self.assertEqual(diff_argv[:3], ["git", "-C", self.work])
        self.assertIn("--name-only", diff_argv)
        self.assertIn("-z", diff_argv)
        self.assertIn("--diff-filter=ACMRTUXB", diff_argv)
        self.assertIn("HEAD", diff_argv)
        self.assertIn("ls-files", other_argv)
        self.assertIn("--others", other_argv)

    def test_changed_files_override_git_callback(self) -> None:
        def boom(work_dir: str, base_sha: str) -> list[str]:
            del work_dir, base_sha
            raise AssertionError("callback should not run")

        decision = classify_ui_task(
            {"title": "update", "paths": []},
            work_dir=self.work,
            git_name_only=boom,
            changed_files=["web/app.css"],
        )
        self.assertEqual(decision.reason, "diff_strong")

    def test_directory_paths_fall_through_to_changed_files(self) -> None:
        decision = classify_ui_task(
            {"title": "update", "paths": ["src"]},
            work_dir=self.work,
            changed_files=["src/hflow/ledger.py"],
        )
        self.assertEqual(decision.reason, "non_ui_diff")

    def test_short_circuits(self) -> None:
        def boom(work_dir: str, base_sha: str) -> list[str]:
            del work_dir, base_sha
            raise AssertionError("git should not run")

        off = classify_ui_task(
            {"title": "React page", "paths": ["a.tsx"], "ui_verify": {"mode": "off"}},
            git_name_only=boom,
        )
        self.assertEqual(off.reason, "disabled")
        explicit = classify_ui_task(
            {"title": "backend", "paths": ["src/hflow/ledger.py"], "ui_verify": {"recordCommand": "echo hi"}},
            git_name_only=boom,
        )
        self.assertEqual(explicit.reason, "explicit")
        always = classify_ui_task(
            {"title": "backend", "paths": ["src/hflow/ledger.py"], "ui_verify": {"mode": "always"}},
            git_name_only=boom,
        )
        self.assertEqual(always.reason, "mode_always")
        readonly = classify_ui_task(
            {"title": "React page", "paths": ["a.tsx"], "dry_run": True},
            role="implementer",
            git_name_only=boom,
        )
        self.assertEqual(readonly.reason, "readonly")
        auditor = classify_ui_task(
            ExecutionSpec.from_dict({"title": "React page", "paths": ["a.tsx"]}),
            role="Auditor",
            git_name_only=boom,
        )
        self.assertEqual(auditor.reason, "readonly")
        enabled = classify_ui_task(
            {"title": "React page", "ui_verify": {"enabled": False, "mode": "auto"}},
            git_name_only=boom,
        )
        self.assertEqual(enabled.reason, "explicit_off")
        with patch.dict(os.environ, {"HFLOW_UI_VERIFY": "0"}):
            env_off = classify_ui_task({"title": "React page", "paths": ["a.tsx"]}, git_name_only=boom)
        self.assertEqual(env_off.reason, "disabled")
        configured = classify_ui_task(
            {"title": "React page", "paths": ["a.tsx"]},
            user_cfg={"mode": "off"},
            git_name_only=boom,
        )
        self.assertEqual(configured.reason, "disabled")
        with patch.dict(os.environ, {"HFLOW_UI_VERIFY": "always"}):
            forced = classify_ui_task(
                {"title": "backend", "ui_verify": {"enabled": False}},
                git_name_only=boom,
            )
        self.assertEqual(forced.reason, "mode_always")


class CaptureTests(unittest.TestCase):
    def setUp(self) -> None:
        ui_verify._PROBE_CACHE.clear()
        ui_verify._FP_CACHE.clear()
        self.tmp = tempfile.TemporaryDirectory(prefix="hflow-ui-cap-")
        self.out = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_mode_a_collects_media_and_redacts_output(self) -> None:
        def popen(argv, **kwargs):
            self.assertEqual(argv[:2], ["/bin/sh", "-c"])
            self.assertTrue(kwargs["start_new_session"])
            out = Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"])
            self.assertEqual(stat.S_IMODE(out.stat().st_mode), 0o700)
            (out / "recording.webm").write_bytes(b"webm")
            (out / "keyframes").mkdir()
            (out / "keyframes" / "01-initial.png").write_bytes(b"png")
            (out / "telemetry.json").write_text(
                json.dumps({"console_errors": [{"text": "Bearer abcdef token=supersecret"}]}),
                encoding="utf-8",
            )
            synthetic_home = "/" + "Users/" + "someone"
            return _proc(0, f"saw Bearer abcdef and {synthetic_home}/secret token=supersecret".encode("utf-8"))

        policy = UiVerifyPolicy(record_command="record-ui", record_timeout_secs=30)
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg") as killpg, \
                patch("hflow.ui_verify.shutil.which", return_value=None):
            result = capture_ui(policy, work_dir=self.out, output_dir=self.out / "run")
        self.assertEqual(result.status, "captured")
        self.assertEqual(result.mode_used, "mode_a")
        self.assertEqual(result.runner_used, "custom")
        self.assertTrue(result.video_path.endswith("recording.webm"))
        self.assertEqual(len(result.keyframe_paths), 1)
        self.assertNotIn("abcdef", result.output_tail)
        self.assertNotIn("supersecret", result.output_tail)
        self.assertNotIn("/" + "Users/" + "someone", result.output_tail)
        self.assertNotIn("supersecret", json.dumps(result.telemetry))
        self.assertEqual(result.postprocess_status, "skipped_unavailable")
        self.assertEqual(result.postprocess_reason, "ffmpeg_missing")
        killpg.assert_called()

    def test_mode_a_exit_127_zero_media_and_failure(self) -> None:
        def make(code: int, write: bool):
            def popen(argv, **kwargs):
                del argv
                if write:
                    Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"]).mkdir(exist_ok=True)
                return _proc(code, b"missing")
            return popen

        policy = UiVerifyPolicy(record_command="missing-tool")
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=make(127, False)), \
                patch("hflow.ui_verify.os.killpg"), \
                patch("hflow.ui_verify.shutil.which", return_value=None):
            missing = capture_ui(policy, output_dir=self.out / "m127")
        self.assertEqual(missing.status, "skipped_unavailable")
        self.assertEqual(missing.reason, "record_command_missing")

        with patch("hflow.ui_verify.subprocess.Popen", side_effect=make(0, False)), \
                patch("hflow.ui_verify.os.killpg"), \
                patch("hflow.ui_verify.shutil.which", return_value=None):
            empty = capture_ui(policy, output_dir=self.out / "empty")
        self.assertEqual(empty.status, "capture_error")
        self.assertEqual(empty.reason, "no_media")

        with patch("hflow.ui_verify.subprocess.Popen", side_effect=make(1, False)), \
                patch("hflow.ui_verify.os.killpg"), \
                patch("hflow.ui_verify.shutil.which", return_value=None):
            failed = capture_ui(policy, output_dir=self.out / "fail")
        self.assertEqual(failed.status, "capture_error")
        self.assertEqual(failed.reason, "command_failed")

    def test_mode_a_timeout_kills_process_group_and_keeps_partial_media(self) -> None:
        def popen(argv, **kwargs):
            del argv
            out = Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"])
            (out / "recording.webm").write_bytes(b"partial")
            return _proc(None, timeout=True, pid=515151)

        policy = UiVerifyPolicy(record_command="slow-record")
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg") as killpg, \
                patch("hflow.ui_verify.shutil.which", return_value=None):
            result = capture_ui(policy, output_dir=self.out / "slow")
        self.assertEqual(result.status, "capture_error")
        self.assertEqual(result.reason, "timeout")
        self.assertTrue(result.partial)
        self.assertTrue(result.video_path.endswith("recording.webm"))
        signals = [call.args[1] for call in killpg.call_args_list if call.args and call.args[0] == 515151]
        self.assertIn(signal.SIGTERM, signals)
        self.assertIn(signal.SIGKILL, signals)

    def test_symlink_and_oversize_media_are_rejected(self) -> None:
        def popen(argv, **kwargs):
            del argv
            out = Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"])
            outside = self.out / "outside.webm"
            outside.write_bytes(b"x")
            (out / "recording.webm").symlink_to(outside)
            return _proc(0)

        policy = UiVerifyPolicy(record_command="link")
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg"), \
                patch("hflow.ui_verify.shutil.which", return_value=None):
            linked = capture_ui(policy, output_dir=self.out / "link")
        self.assertEqual(linked.status, "capture_error")
        self.assertEqual(linked.reason, "unsafe_output")

        def write_big(argv, **kwargs):
            del argv
            Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"], "recording.mp4").write_bytes(b"12345")
            return _proc(0)

        with patch("hflow.ui_verify.subprocess.Popen", side_effect=write_big), \
                patch("hflow.ui_verify.os.killpg"), \
                patch("hflow.ui_verify.shutil.which", return_value=None), \
                patch("hflow.ui_verify._MAX_MEDIA_BYTES", 4):
            huge = capture_ui(policy, output_dir=self.out / "huge")
        self.assertEqual(huge.status, "capture_error")
        self.assertEqual(huge.reason, "unsafe_output")

    def test_remote_and_forbidden_urls_do_not_spawn(self) -> None:
        urls = [
            "http://example.com",
            "http://0.0.0.0:8080",
            "javascript:alert(1)",
            "file:///tmp/page.html",
            "data:text/html,hi",
        ]
        for url in urls:
            with self.subTest(url=url):
                policy = UiVerifyPolicy(mode="always", base_url=url)
                with patch("hflow.ui_verify.subprocess.Popen") as popen:
                    result = capture_ui(policy, output_dir=self.out / "bad")
                self.assertEqual(result.status, "capture_error")
                self.assertEqual(result.reason, "bad_scenario")
                popen.assert_not_called()

    def test_remote_capture_is_returned_for_local_review(self) -> None:
        output = self.out / "remote"
        output.mkdir()
        video = output / "recording.webm"
        video.write_bytes(b"remote-video")
        frame = output / "keyframes" / "kf-01.png"
        frame.parent.mkdir()
        frame.write_bytes(b"remote-frame")
        pool = _RemoteCapturePool({
            "ok": True, "host": "win-fleet", "video_path": str(video),
            "keyframe_paths": [str(frame)], "telemetry": {"console_errors": []},
        })
        policy = UiVerifyPolicy(capture_host="win-fleet", base_url="http://localhost:3000")
        with patch("hflow.ui_verify._postprocess") as postprocess:
            result = capture_ui(policy, work_dir=str(self.out), output_dir=output,
                                subject_sha="a" * 40, compute_pool=pool)
        self.assertEqual(result.status, "captured")
        self.assertEqual(result.video_path, str(video))
        self.assertEqual(result.keyframe_paths, [str(frame)])
        self.assertEqual(result.telemetry["capture_host"], "win-fleet")
        self.assertEqual(result.telemetry["remote"], True)
        self.assertEqual(pool.calls[0]["preferred_host"], "win-fleet")
        postprocess.assert_called_once()
        self.assertTrue(Path(result.video_path).is_file())
        self.assertTrue(Path(result.keyframe_paths[0]).is_file())

    def test_capture_host_local_bypasses_remote_pool(self) -> None:
        local = UiCaptureResult(status="captured", video_path="local.webm")
        policy = UiVerifyPolicy(capture_host="local", record_command="record")
        with patch("hflow.ui_verify._capture_mode_a", return_value=local) as capture, \
                patch("hflow.ui_verify._capture_remote") as remote:
            result = capture_ui(policy, work_dir=str(self.out), output_dir=self.out / "local")
        self.assertIs(result, local)
        capture.assert_called_once()
        remote.assert_not_called()

    def test_remote_unavailable_falls_back_to_local_capture(self) -> None:
        policy = UiVerifyPolicy(capture_host="win-fleet", record_command="record")
        pool = _RemoteCapturePool({"ok": False, "reason": "no_capable_node"})
        local = UiCaptureResult(status="captured", mode_used="mode_a")
        with patch("hflow.ui_verify.compute_pool_config", return_value={"fallback_local": True}), \
                patch("hflow.ui_verify._capture_mode_a", return_value=local) as capture:
            result = capture_ui(policy, work_dir=str(self.out), output_dir=self.out / "fallback",
                                subject_sha="a" * 40, compute_pool=pool)
        self.assertIs(result, local)
        capture.assert_called_once()

    def test_capture_host_resolution_and_policy_merge(self) -> None:
        with patch("hflow.ui_verify.compute_pool_config", return_value={"enabled": True, "ui_host": "win-fleet"}):
            self.assertEqual(ui_verify._resolve_ui_capture_host(UiVerifyPolicy()), "win-fleet")
            self.assertEqual(ui_verify._resolve_ui_capture_host(UiVerifyPolicy(capture_host="auto")), "win-fleet")
            self.assertEqual(ui_verify._resolve_ui_capture_host(UiVerifyPolicy(capture_host="local")), "local")
        with patch("hflow.ui_verify.compute_pool_config", return_value={"enabled": False, "ui_host": "win-fleet"}):
            self.assertEqual(ui_verify._resolve_ui_capture_host(UiVerifyPolicy()), "local")
        merged = ui_verify.merge_ui_verify_policy(
            UiVerifyPolicy(), {"compute_pool": {"enabled": True, "ui_host": "win-fleet"}}
        )
        self.assertEqual(merged.capture_host, "win-fleet")
        explicit = ui_verify.merge_ui_verify_policy(
            UiVerifyPolicy(capture_host="local"), {"compute_pool": {"enabled": True, "ui_host": "win-fleet"}}
        )
        self.assertEqual(explicit.capture_host, "local")

    def test_remote_capture_skips_dirty_workspace_without_subject_sha(self) -> None:
        pool = _RemoteCapturePool({"ok": True})
        with patch("hflow.ui_verify._worktree_is_dirty", return_value=True), \
                patch("hflow.compute_pool.remote_checkout_ignores_dirty_edits", return_value=False):
            result = ui_verify._capture_remote(
                UiVerifyPolicy(capture_host="win-fleet"), work_dir=str(self.out),
                output_dir=self.out / "dirty", subject_sha="", preferred_host="win-fleet",
                env=None, compute_pool=pool,
            )
        self.assertIsNone(result)
        self.assertEqual(pool.calls, [])

    def test_remote_capture_skips_dirty_workspace_even_with_subject_sha(self) -> None:
        repo = self.out / "dirty-git-repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
        subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True)
        (repo / "app.txt").write_text("v1\n", encoding="utf-8")
        subprocess.run(["git", "add", "app.txt"], cwd=repo, check=True)
        subprocess.run(["git", "commit", "-qm", "c1"], cwd=repo, check=True)
        older_sha = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True,
        ).stdout.strip()
        (repo / "app.txt").write_text("v2\n", encoding="utf-8")
        subprocess.run(["git", "add", "app.txt"], cwd=repo, check=True)
        subprocess.run(["git", "commit", "-qm", "c2"], cwd=repo, check=True)
        head_full = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True,
        ).stdout.strip()
        head_short = head_full[:7]
        branch = subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=repo, check=True, capture_output=True, text=True,
        ).stdout.strip()
        # Dirty the working tree with an uncommitted edit.
        (repo / "app.txt").write_text("dirty edit\n", encoding="utf-8")

        for ref in ("", "HEAD", head_full, head_short, branch):
            with self.subTest(ref=ref):
                pool = _RemoteCapturePool({"ok": True})
                result = ui_verify._capture_remote(
                    UiVerifyPolicy(capture_host="win-fleet"), work_dir=str(repo),
                    output_dir=self.out / f"dirty-{ref or 'empty'}", subject_sha=ref, preferred_host="win-fleet",
                    env=None, compute_pool=pool,
                )
                self.assertIsNone(result)
                self.assertEqual(pool.calls, [])

        # Explicit older commit (not HEAD) is still allowed to capture remotely.
        old_out = self.out / "older-commit"
        old_out.mkdir(parents=True, exist_ok=True)
        frame = old_out / "frame.png"
        frame.write_bytes(b"png")
        pool_old = _RemoteCapturePool({"ok": True, "host": "win-fleet", "keyframe_paths": [str(frame)]})
        allowed = ui_verify._capture_remote(
            UiVerifyPolicy(capture_host="win-fleet"), work_dir=str(repo),
            output_dir=old_out, subject_sha=older_sha, preferred_host="win-fleet",
            env=None, compute_pool=pool_old,
        )
        self.assertIsNotNone(allowed)
        self.assertEqual(allowed.status, "captured")
        self.assertEqual(len(pool_old.calls), 1)

    def test_remote_capture_workspace_sync_failed_falls_back_locally(self) -> None:
        pool = _RemoteCapturePool({
            "ok": False, "host": "win-fleet", "reason": "workspace_sync_failed",
            "failure_domain": "remote_env_error", "output_tail": "ssh closed",
        })
        with patch("hflow.compute_pool.remote_checkout_ignores_dirty_edits", return_value=False), \
                patch("hflow.ui_verify.compute_pool_config", return_value={"enabled": True, "fallback_local": True}):
            result = ui_verify._capture_remote(
                UiVerifyPolicy(capture_host="win-fleet"), work_dir=str(self.out),
                output_dir=self.out / "sync-fail", subject_sha="abc", preferred_host="win-fleet",
                env=None, compute_pool=pool,
            )
        self.assertIsNone(result)
        self.assertEqual(len(pool.calls), 1)

    def test_localhost_is_not_rejected_as_remote(self) -> None:
        policy = UiVerifyPolicy(base_url="http://localhost:9")
        with patch("hflow.ui_verify.subprocess.Popen", return_value=_proc(1, b"Executable doesn't exist")), \
                patch("hflow.ui_verify.os.killpg"):
            result = capture_ui(policy, output_dir=self.out / "local", probe_url_fn=lambda *_: True)
        self.assertNotEqual(result.reason, "bad_scenario")
        self.assertEqual(result.status, "skipped_unavailable")
        self.assertEqual(result.reason, "browser_unavailable")

    def test_unreachable_target_skips_before_browser_probe(self) -> None:
        policy = UiVerifyPolicy(base_url="http://localhost:3000", capture_host="local")
        for error in (None, ConnectionRefusedError(), TimeoutError()):
            with self.subTest(error=error):
                probe = MagicMock(return_value=False, side_effect=error)
                with patch.object(ui_verify, "_probe_runners") as runners, patch("hflow.ui_verify.subprocess.Popen") as popen:
                    start = time.monotonic()
                    result = capture_ui(policy, probe_url_fn=probe)
                    self.assertLess(time.monotonic() - start, 1)
                probe.assert_called_once_with(policy.base_url, 2.5)
                self.assertEqual((result.status, result.mode_used), ("skipped_unavailable", "mode_b"))
                self.assertTrue(result.reason.startswith("target_unreachable: "), result.reason)
                runners.assert_not_called()
                popen.assert_not_called()

    def test_missing_base_url_skips_before_remote_or_browser_dispatch(self) -> None:
        policy = UiVerifyPolicy(capture_host="win-fleet", scenario={"actions": [{"op": "click", "selector": "#ok"}]})
        with patch.object(ui_verify, "_capture_remote") as remote, patch.object(ui_verify, "_probe_runners") as runners:
            result = capture_ui(policy)
        self.assertEqual((result.status, result.reason), ("skipped_unavailable", "no_base_url"))
        remote.assert_not_called()
        runners.assert_not_called()

    def test_dev_server_exit_interrupts_readiness_wait(self) -> None:
        policy = UiVerifyPolicy(dev_server_command="echo failed; exit 7", ready_timeout_secs=30)
        with subprocess.Popen(["/bin/sh", "-c", policy.dev_server_command], stdout=subprocess.PIPE) as proc:
            start = time.monotonic()
            ready, reason, output = ui_verify._wait_for_server(proc, "", policy)
            self.assertLess(time.monotonic() - start, 1)
        self.assertFalse(ready)
        self.assertEqual(reason, "dev_server_exited(7)")
        self.assertIn(b"failed", output)

    def test_unknown_action_rejected_before_browser(self) -> None:
        policy = UiVerifyPolicy(
            base_url="http://127.0.0.1:9",
            scenario={"actions": [{"op": "explode", "selector": "button"}]},
        )
        with patch("hflow.ui_verify.subprocess.Popen") as popen:
            result = capture_ui(policy, output_dir=self.out / "bad-action")
        self.assertEqual(result.reason, "bad_scenario")
        popen.assert_not_called()

    def test_browser_unavailable_does_not_start_dev_server(self) -> None:
        argv_log: list[list[str]] = []

        def popen(argv, **kwargs):
            del kwargs
            argv_log.append(list(argv))
            return _proc(1, b"please run playwright install\nExecutable doesn't exist")

        policy = UiVerifyPolicy(
            base_url="http://127.0.0.1:9",
            dev_server_command="npm run dev",
        )
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg"):
            result = capture_ui(policy, output_dir=self.out / "nopw", work_dir=self.out)
        self.assertEqual(result.status, "skipped_unavailable")
        self.assertEqual(result.reason, "browser_unavailable")
        self.assertTrue(argv_log)
        self.assertFalse(any(argv[:2] == ["/bin/sh", "-c"] for argv in argv_log))

    def test_mode_b_passes_actions_in_private_json_not_shell(self) -> None:
        selector = "button'; rm -rf /"
        seen: list[list[str]] = []

        def popen(argv, **kwargs):
            del kwargs
            seen.append(list(argv))
            proc = _proc(0, b"ok")
            if argv and str(argv[-1]).endswith(".json"):
                payload = json.loads(Path(argv[-1]).read_text(encoding="utf-8"))
                self.assertEqual(payload["actions"][0]["selector"], selector)
                script = Path(argv[-2]).read_text(encoding="utf-8")
                self.assertNotIn(selector, script)
                self.assertEqual(stat.S_IMODE(Path(argv[-1]).stat().st_mode), 0o600)
                out = Path(payload["outputDir"])
                (out / "recording.webm").write_bytes(b"webm")
                (out / "telemetry.json").write_text(
                    json.dumps({"console_errors": [], "pageerrors": [], "http_errors": []}),
                    encoding="utf-8",
                )
            return proc

        policy = UiVerifyPolicy(
            base_url="http://127.0.0.1:9",
            scenario={"actions": [{"op": "click", "selector": selector}]},
        )
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg"), \
                patch("hflow.ui_verify._http_ready", return_value=True), \
                patch("hflow.ui_verify.shutil.which", side_effect=lambda name: "/usr/bin/node" if name == "node" else None):
            result = capture_ui(policy, output_dir=self.out / "b", work_dir=self.out)
        self.assertEqual(result.status, "captured")
        self.assertEqual(result.mode_used, "mode_b")
        self.assertFalse(any(argv[:2] == ["/bin/sh", "-c"] and selector in " ".join(argv) for argv in seen))
        self.assertTrue(any(str(arg).endswith("scenario.json") for argv in seen for arg in argv))

    def test_dev_server_is_killed_and_ready_line_is_honored(self) -> None:
        def popen(argv, **kwargs):
            del kwargs
            if argv[:2] == ["/bin/sh", "-c"]:
                proc = _proc(None, pid=616161)
                proc.poll.return_value = None
                proc.stdout = io.BytesIO(b"HFLOW_UI_READY http://127.0.0.1:43123/ready\n")
                proc.wait.return_value = 0
                return proc
            proc = _proc(0, b"ok")
            if argv and str(argv[-1]).endswith(".json"):
                payload = json.loads(Path(argv[-1]).read_text(encoding="utf-8"))
                self.assertTrue(payload["baseUrl"].startswith("http://127.0.0.1:43123"))
                out = Path(payload["outputDir"])
                (out / "recording.mp4").write_bytes(b"mp4")
            return proc

        policy = UiVerifyPolicy(dev_server_command="npm run dev", ready_timeout_secs=2)
        with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg") as killpg, \
                patch("hflow.ui_verify.shutil.which", side_effect=lambda name: "/usr/bin/node" if name == "node" else None):
            result = capture_ui(policy, output_dir=self.out / "dev", work_dir=self.out)
        self.assertEqual(result.status, "captured")
        self.assertTrue(any(call.args[:2] == (616161, signal.SIGTERM) for call in killpg.call_args_list))

    def test_ffmpeg_transcode_keyframes_and_missing_tool(self) -> None:
        commands: list[list[str]] = []

        def which(name: str) -> str | None:
            if name in ("ffmpeg", "ffprobe"):
                return f"/usr/bin/{name}"
            return None

        def popen(argv, **kwargs):
            commands.append(list(argv))
            if argv[0] == "/bin/sh":
                Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"], "recording.webm").write_bytes(b"webm")
                return _proc(0, b"")
            if str(argv[0]).endswith("ffprobe"):
                payload = {"format": {"duration": "3.0"}, "streams": [{"codec_type": "video"}]}
                return _proc(0, json.dumps(payload).encode())
            dest = Path(argv[-1])
            dest.parent.mkdir(parents=True, exist_ok=True)
            if "kf-%02d.png" in dest.name:
                (dest.parent / "kf-01.png").write_bytes(b"a")
                (dest.parent / "kf-02.png").write_bytes(b"b")
            else:
                dest.write_bytes(b"out")
            return _proc(0, b"")

        policy = UiVerifyPolicy(record_command="record", max_duration_secs=12)
        with patch("hflow.ui_verify.shutil.which", side_effect=which), \
                patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg"):
            result = capture_ui(policy, output_dir=self.out / "ff")
        self.assertEqual(result.status, "captured")
        self.assertEqual(result.postprocess_status, "captured")
        self.assertTrue(result.video_path.endswith("review.mp4"))
        self.assertGreaterEqual(len(result.keyframe_paths), 2)
        self.assertTrue(result.contact_sheet_path.endswith("contact-sheet.png"))
        self.assertEqual(result.duration_ms, 3000)
        transcode = next(argv for argv in commands if "libx264" in argv)
        self.assertIn("veryfast", transcode)
        self.assertIn("28", transcode)
        self.assertIn("yuv420p", transcode)
        self.assertIn("+faststart", transcode)
        self.assertIn("scale=-2:720:force_original_aspect_ratio=decrease", transcode)
        self.assertIn("12", transcode)
        self.assertTrue(any(argv[0].endswith("ffprobe") for argv in commands))

    def test_ffmpeg_failure_keeps_original_capture(self) -> None:
        def which(name: str) -> str | None:
            if name in ("ffmpeg", "ffprobe"):
                return f"/usr/bin/{name}"
            return None

        def popen(argv, **kwargs):
            if argv[0] == "/bin/sh":
                Path(kwargs["env"]["HFLOW_UI_VERIFY_DIR"], "recording.webm").write_bytes(b"webm")
                return _proc(0, b"")
            if str(argv[0]).endswith("ffprobe"):
                return _proc(0, b'{"format":{"duration":"1.0"}}')
            return _proc(1, b"ffmpeg failed")

        policy = UiVerifyPolicy(record_command="record")
        with patch("hflow.ui_verify.shutil.which", side_effect=which), \
                patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                patch("hflow.ui_verify.os.killpg"):
            result = capture_ui(policy, output_dir=self.out / "ff-fail")
        self.assertEqual(result.status, "captured")
        self.assertTrue(result.video_path.endswith("recording.webm"))
        self.assertEqual(result.postprocess_status, "capture_error")
        self.assertEqual(result.postprocess_reason, "transcode_failed")

    def test_decision_skip_and_internal_errors_do_not_raise(self) -> None:
        skipped = capture_ui(
            UiVerifyPolicy(record_command="echo"),
            ui_verify.UiTaskDecision(should_run=False, reason="paths_non_ui"),
        )
        self.assertEqual(skipped.status, "not_run")
        self.assertEqual(skipped.reason, "paths_non_ui")
        synthetic_home = "/" + "Users/" + "someone"
        with patch("hflow.ui_verify._prepare_output_dir", side_effect=RuntimeError(f"token=sekret {synthetic_home}/x")):
            broken = capture_ui(UiVerifyPolicy(record_command="echo"), output_dir=self.out / "x")
        self.assertEqual(broken.status, "capture_error")
        self.assertEqual(broken.reason, "internal_error")
        self.assertNotIn("sekret", broken.output_tail)
        self.assertNotIn(synthetic_home, broken.output_tail)

    def test_module_stays_stdlib_only(self) -> None:
        source = Path("src/hflow/ui_verify.py").read_text(encoding="utf-8")
        self.assertNotIn("import playwright", source)
        self.assertNotIn("selftest", source)
        self.assertNotIn('["timeout"', source)
        self.assertNotIn("gtimeout", source)
        self.assertNotIn("/usr/bin/timeout", source)

    def test_probe_temp_dirs_are_removed(self) -> None:
        created: list[str] = []
        real_mkdtemp = tempfile.mkdtemp

        def track(*args: object, **kwargs: object) -> str:
            path = real_mkdtemp(*args, **kwargs)  # type: ignore[arg-type]
            created.append(path)
            return path

        modules = str(self.out / "node_modules")
        ui_verify._PROBE_CACHE.clear()
        with patch("hflow.ui_verify.tempfile.mkdtemp", side_effect=track), \
                patch("hflow.ui_verify._run_group", return_value=(1, b"Executable doesn't exist", False)), \
                patch("hflow.ui_verify.shutil.which", return_value="/usr/bin/node"), \
                patch("hflow.ui_verify._node_candidates", return_value=[("repo", modules)]):
            runner, _label, _tail = ui_verify._probe_runners(str(self.out), UiVerifyPolicy(runner="node"))
        self.assertEqual(runner, "")
        self.assertTrue(created)
        self.assertTrue(all("hflow-ui-probe-" in path for path in created))
        self.assertTrue(all(not Path(path).exists() for path in created))

        created.clear()
        ui_verify._PROBE_CACHE.clear()
        with patch("hflow.ui_verify.tempfile.mkdtemp", side_effect=track), \
                patch("hflow.ui_verify._run_group", side_effect=RuntimeError("probe boom")):
            with self.assertRaises(RuntimeError):
                ui_verify._probe_runners(str(self.out), UiVerifyPolicy(runner="python"))
        self.assertTrue(created)
        self.assertTrue(all("hflow-ui-probe-" in path for path in created))
        self.assertTrue(all(not Path(path).exists() for path in created))

    def test_harness_auto_shots_and_finally_closes_browser(self) -> None:
        compile(ui_verify._PY_HARNESS, "scenario.py", "exec")
        for source in (ui_verify._NODE_HARNESS, ui_verify._PY_HARNESS):
            self.assertIn("autoActionScreenshots", source)
            self.assertIn("finally", source)
            tail = source.split("finally", 1)[1]
            self.assertIn("context.close", tail)
            self.assertIn("browser.close", tail)
        self.assertIn("autoShots >= 12", ui_verify._NODE_HARNESS)
        self.assertIn('padStart(2, "0")', ui_verify._NODE_HARNESS)
        self.assertIn("act-", ui_verify._NODE_HARNESS)
        self.assertIn('auto_shots["n"] >= 12', ui_verify._PY_HARNESS)
        self.assertIn("act-{auto_shots['n']:02d}-{op}.png", ui_verify._PY_HARNESS)
        self.assertIn('snapAuto("goto")', ui_verify._NODE_HARNESS)
        self.assertIn('snap_auto("click")', ui_verify._PY_HARNESS)
        self.assertIn('snap_auto("fill")', ui_verify._PY_HARNESS)

    def test_mode_b_scenario_passes_auto_action_screenshots(self) -> None:
        seen: dict[str, object] = {}

        def popen(argv, **kwargs):
            del kwargs
            if argv and str(argv[-1]).endswith(".json"):
                payload = json.loads(Path(argv[-1]).read_text(encoding="utf-8"))
                seen["payload"] = payload
                out = Path(payload["outputDir"])
                (out / "recording.webm").write_bytes(b"webm")
                (out / "telemetry.json").write_text("{}", encoding="utf-8")
            return _proc(0, b"ok")

        def capture(policy: UiVerifyPolicy) -> None:
            seen.clear()
            with patch("hflow.ui_verify.subprocess.Popen", side_effect=popen), \
                    patch("hflow.ui_verify.os.killpg"), \
                    patch("hflow.ui_verify._http_ready", return_value=True), \
                    patch("hflow.ui_verify.shutil.which", side_effect=lambda name: "/usr/bin/node" if name == "node" else None):
                result = capture_ui(policy, output_dir=self.out / "auto-shot", work_dir=self.out)
            self.assertEqual(result.status, "captured")

        capture(UiVerifyPolicy(
            base_url="http://127.0.0.1:9",
            scenario={"actions": [{"op": "goto", "url": "/"}]},
        ))
        self.assertIs(seen["payload"]["autoActionScreenshots"], True)  # type: ignore[index]
        capture(UiVerifyPolicy(
            base_url="http://127.0.0.1:9",
            auto_action_screenshots=False,
            scenario={"actions": [{"op": "click", "selector": "#go"}]},
        ))
        self.assertIs(seen["payload"]["autoActionScreenshots"], False)  # type: ignore[index]

    def test_twelve_frames_keep_paths_and_cap_contact_sheet(self) -> None:
        out = self.out / "sheet"
        out.mkdir()
        video = out / "recording.webm"
        video.write_bytes(b"webm")
        result = UiCaptureResult(status="captured", video_path=str(video), keyframe_paths=[])
        commands: list[list[str]] = []

        def run_group(argv, **kwargs):
            del kwargs
            commands.append(list(argv))
            if str(argv[0]).endswith("ffprobe"):
                return 0, b'{"format":{"duration":"8.0"}}', False
            dest = Path(argv[-1])
            dest.parent.mkdir(parents=True, exist_ok=True)
            if "kf-%02d.png" in dest.name:
                for index in range(1, 13):
                    (dest.parent / f"kf-{index:02d}.png").write_bytes(b"png")
            else:
                dest.write_bytes(b"out")
            return 0, b"", False

        with patch("hflow.ui_verify._tool_path", side_effect=lambda name: f"/usr/bin/{name}"), \
                patch("hflow.ui_verify._run_group", side_effect=run_group):
            ui_verify._postprocess(result, out, UiVerifyPolicy(), cwd=str(out), env={})
        self.assertEqual(len(result.keyframe_paths), 12)
        extract = next(argv for argv in commands if any("kf-%02d.png" in arg for arg in argv))
        self.assertEqual(extract[extract.index("-frames:v") + 1], "12")
        sheet = next(argv for argv in commands if str(argv[-1]).endswith("contact-sheet.png"))
        inputs = [sheet[index + 1] for index, token in enumerate(sheet) if token == "-i"]
        self.assertEqual(len(inputs), 6)
        self.assertTrue(inputs[0].endswith("kf-01.png"))
        self.assertTrue(inputs[-1].endswith("kf-12.png"))
        graph = sheet[sheet.index("-filter_complex") + 1]
        self.assertIn("tile=3x2:nb_frames=6", graph)
        self.assertTrue(result.contact_sheet_path.endswith("contact-sheet.png"))

    def test_action_screenshots_still_sample_the_settled_frame(self) -> None:
        out = self.out / "acts"
        frames = out / "keyframes"
        frames.mkdir(parents=True)
        action_names = ("act-01-goto.png", "act-02-click.png")
        for name in action_names:
            (frames / name).write_bytes(b"png")
        video = out / "recording.webm"
        video.write_bytes(b"webm")
        result = UiCaptureResult(
            status="captured",
            video_path=str(video),
            keyframe_paths=[str(frames / name) for name in action_names],
        )
        commands: list[list[str]] = []

        def run_group(argv, **kwargs):
            del kwargs
            commands.append(list(argv))
            if str(argv[0]).endswith("ffprobe"):
                return 0, b'{"format":{"duration":"4.0"}}', False
            dest = Path(argv[-1])
            dest.parent.mkdir(parents=True, exist_ok=True)
            if "kf-%02d.png" in dest.name:
                for index in range(1, 13):
                    (dest.parent / f"kf-{index:02d}.png").write_bytes(b"png")
            else:
                dest.write_bytes(b"out")
            return 0, b"", False

        with patch("hflow.ui_verify._tool_path", side_effect=lambda name: f"/usr/bin/{name}"), \
                patch("hflow.ui_verify._run_group", side_effect=run_group):
            ui_verify._postprocess(result, out, UiVerifyPolicy(), cwd=str(out), env={})
        self.assertTrue(any("kf-%02d.png" in arg for argv in commands for arg in argv))
        names = [Path(path).name for path in result.keyframe_paths]
        self.assertIn("act-01-goto.png", names)
        self.assertIn("act-02-click.png", names)
        self.assertIn("kf-12.png", names)
        self.assertLessEqual(len(names), 12)

    def test_keyframe_cap_keeps_action_and_sample_spread(self) -> None:
        actions = [f"/tmp/act-{index:02d}.png" for index in range(1, 13)]
        samples = [f"/tmp/kf-{index:02d}.png" for index in range(1, 13)]
        names = [Path(path).name for path in ui_verify._cap_keyframes(actions + samples, 12)]
        self.assertLessEqual(len(names), 12)
        self.assertIn("act-01.png", names)
        self.assertIn("act-12.png", names)
        self.assertIn("kf-01.png", names)
        self.assertIn("kf-12.png", names)
        self.assertTrue(any(
            name.startswith("kf-") and name not in {"kf-01.png", "kf-12.png"} for name in names
        ))
        self.assertGreaterEqual(sum(name.startswith("act-") for name in names), 2)
        self.assertGreaterEqual(sum(name.startswith("kf-") for name in names), 2)

    def test_mode_b_readiness_failure_records_output_dir(self) -> None:
        created = Path(tempfile.mkdtemp(prefix="hflow-ui-", dir=self.out))
        policy = UiVerifyPolicy(dev_server_command="npm run dev", ready_timeout_secs=1)
        with patch("hflow.ui_verify._probe_runners", return_value=("node", "repo", "")), \
                patch("hflow.ui_verify._prepare_output_dir", return_value=created), \
                patch("hflow.ui_verify._spawn", return_value=_proc(None, b"")), \
                patch("hflow.ui_verify._wait_for_server", return_value=(False, "server_not_ready", b"not ready")), \
                patch("hflow.ui_verify._shutdown_group"):
            result = ui_verify._capture_mode_b(
                policy, work_dir=str(self.out), output_dir="", env=None,
            )
        self.assertEqual(result.status, "capture_error")
        self.assertEqual(result.reason, "server_not_ready")
        self.assertEqual(result.output_dir, str(created))
        self.assertTrue(created.is_dir())

    def test_spawn_error_keeps_auto_output_dir_for_cleanup(self) -> None:
        created: dict[str, Path] = {}
        real_prepare = ui_verify._prepare_output_dir

        def prepare(output_dir: str | Path) -> Path:
            path = real_prepare(output_dir)
            created["out"] = path
            return path

        with patch("hflow.ui_verify._prepare_output_dir", side_effect=prepare), \
                patch("hflow.ui_verify._run_group", side_effect=RuntimeError("spawn failed")):
            result = capture_ui(UiVerifyPolicy(record_command="record"))
        leaked = created["out"]
        self.addCleanup(lambda: shutil.rmtree(leaked, ignore_errors=True))
        self.assertEqual(result.status, "capture_error")
        self.assertEqual(result.reason, "internal_error")
        self.assertEqual(result.output_dir, str(leaked))
        self.assertTrue(leaked.is_dir())

        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(cleanup_raw_capture=True)), \
                patch("hflow.ui_verify._prepare_output_dir", side_effect=prepare), \
                patch("hflow.ui_verify._run_group", side_effect=RuntimeError("spawn failed")):
            cleaned = run_ui_verification(
                UiVerifyPolicy(mode="always", record_command="record"),
                skip_review=True,
            )
        self.assertEqual(cleaned.status, "capture_error")
        self.assertFalse(created["out"].exists())
        self.assertTrue(leaked.is_dir())


class PublishAndRunTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="hflow-ui-pub-")
        self.out = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _capture(self) -> UiCaptureResult:
        video = self.out / "recording.webm"
        frame = self.out / "kf-01.png"
        telemetry = self.out / "telemetry.json"
        video.write_bytes(b"webm")
        frame.write_bytes(b"png")
        telemetry.write_text(json.dumps({"console_errors": [], "pageerrors": [], "http_errors": []}), encoding="utf-8")
        return UiCaptureResult(
            status="captured",
            mode_used="mode_b",
            runner_used="node",
            video_path=str(video),
            keyframe_paths=[str(frame)],
            telemetry_path=str(telemetry),
            telemetry={"console_errors": [], "pageerrors": [], "http_errors": []},
            duration_ms=1500,
        )

    def test_publish_one_manifest_and_ui_visual_verdict(self) -> None:
        review = ui_review.VlmReviewResult(
            decision="fail",
            summary="button clipped",
            blocking_p0=[{"category": "clipped_or_unusable_control", "summary": "cut off", "severity": "P0"}],
            advisory_p1=[{"category": "alignment_or_spacing_polish", "summary": "gap", "severity": "P1"}],
            error_fingerprint="abc",
        )
        memory = _Memory()
        published = publish_ui_verify_bundle(
            memory,
            run_id="run-1",
            task_id="task-1",
            attempt_id="att-1",
            base_sha="base",
            subject_sha="subject",
            capture=self._capture(),
            review=review,
            scratch_dir=self.out,
            reviewer_label="codex",
        )
        self.assertEqual(len(memory.files), 1)
        kinds = [kind for kind, _path in memory.files[0]]
        self.assertEqual(kinds.count("ui_video"), 1)
        self.assertIn("ui_keyframe", kinds)
        self.assertIn("ui_telemetry", kinds)
        self.assertIn("ui_review", kinds)
        self.assertIn("ui_result", kinds)
        verdict = published["verdict"]
        self.assertIsInstance(verdict, AuditVerdict)
        self.assertEqual(verdict.kind, "ui_visual")
        self.assertEqual(verdict.decision, "fail")
        self.assertEqual(verdict.evidence_refs, ["artifact:artifact-1"])
        self.assertEqual(verdict.findings[0]["type"], UI_TELEMETRY_SUMMARY_TYPE)
        self.assertEqual(verdict.findings[0]["severity"], "info")
        self.assertEqual(verdict.findings[1]["severity"], "P0")
        self.assertEqual(verdict.findings[2]["severity"], "P1")
        self.assertEqual(published["manifest_id"], "artifact-1")
        self.assertEqual(published["verdict_id"], verdict.verdict_id)

    def test_oversized_video_downgrades_to_keyframes(self) -> None:
        review = ui_review.VlmReviewResult(decision="pass", summary="looks fine")
        memory = _Memory()
        capture = self._capture()
        Path(capture.video_path).write_bytes(b"0123456789abcdef")
        with patch("hflow.ui_verify._MAX_PUBLISH_BYTES", 8):
            published = publish_ui_verify_bundle(
                memory,
                run_id="run-1",
                task_id="task-1",
                attempt_id="att-1",
                base_sha="base",
                subject_sha="subject",
                capture=capture,
                review=review,
                scratch_dir=self.out,
            )
        kinds = [kind for kind, _path in memory.files[0]]
        self.assertNotIn("ui_video", kinds)
        self.assertIn("ui_keyframe", kinds)
        self.assertEqual(published["verdict"].decision, "inconclusive")
        self.assertEqual(published["verdict"].findings[0]["video_dropped"], "size")

    def test_publish_retries_without_video_when_memory_rejects_size(self) -> None:
        review = ui_review.VlmReviewResult(decision="fail", summary="broken")
        memory = _Memory(fail_first_video=True)
        published = publish_ui_verify_bundle(
            memory,
            run_id="run-1",
            task_id="task-1",
            attempt_id="att-1",
            base_sha="base",
            subject_sha="subject",
            capture=self._capture(),
            review=review,
            scratch_dir=self.out,
        )
        self.assertEqual(len(memory.files), 1)
        self.assertNotIn("ui_video", [kind for kind, _path in memory.files[0]])
        self.assertEqual(published["verdict"].decision, "fail")

    def test_run_blocks_from_policy_and_never_raises(self) -> None:
        idle = run_ui_verification(
            {"title": "Add ledger helper", "paths": ["src/hflow/ledger.py"], "ui_verify": {"mode": "auto"}},
            changed_files=[],
        )
        self.assertEqual(idle.status, "not_run")
        self.assertFalse(idle.blocked)

        policy = UiVerifyPolicy(mode="always", required=True, base_url="http://127.0.0.1:9", block_on="p0")
        capture = UiCaptureResult(status="captured", video_path=str(self.out / "v.webm"), telemetry={})
        review = ui_review.VlmReviewResult(
            decision="fail",
            summary="blank",
            blocking_p0=[{"severity": "P0", "category": "blank_screen", "summary": "blank"}],
        )
        with patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", return_value=review):
            blocked = run_ui_verification(policy, run_id="run-1")
        self.assertEqual(blocked.decision, "fail")
        self.assertTrue(blocked.blocked)
        self.assertEqual(blocked.p0_count, 1)

        warned = UiVerifyPolicy(mode="always", required=True, block_on="p0", on_fail="warn", base_url="http://127.0.0.1:9")
        with patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", return_value=review):
            soft = run_ui_verification(warned)
        self.assertFalse(soft.blocked)

        never = UiVerifyPolicy(mode="always", required=True, block_on="never", base_url="http://127.0.0.1:9")
        with patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", return_value=review):
            open_gate = run_ui_verification(never)
        self.assertFalse(open_gate.blocked)

        p1_only = ui_review.VlmReviewResult(
            decision="fail",
            summary="spacing",
            advisory_p1=[{"severity": "P1", "category": "alignment_or_spacing_polish", "summary": "gap"}],
        )
        with patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", return_value=p1_only):
            p1 = run_ui_verification(policy)
        self.assertFalse(p1.blocked)
        p1_policy = UiVerifyPolicy(mode="always", required=True, block_on="p1", base_url="http://127.0.0.1:9")
        with patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", return_value=p1_only):
            p1_block = run_ui_verification(p1_policy)
        self.assertTrue(p1_block.blocked)

        with patch("hflow.ui_verify.capture_ui", side_effect=RuntimeError("token=sekret")), \
                patch("hflow.ui_verify.ui_review.run_vlm_review") as review_mock:
            exploded = run_ui_verification(policy)
        self.assertEqual(exploded.status, "capture_error")
        self.assertNotIn("sekret", exploded.capture["output_tail"])
        review_mock.assert_not_called()

        with patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", side_effect=RuntimeError("vlm down")):
            review_down = run_ui_verification(policy)
        self.assertEqual(review_down.decision, "inconclusive")
        self.assertIn("vlm down", review_down.summary)

        memory = _Memory()
        with patch("hflow.ui_verify.capture_ui", return_value=self._capture()), \
                patch("hflow.ui_verify.ui_review.run_vlm_review") as skipped:
            recorded = run_ui_verification(
                UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9"),
                memory=memory,
                run_id="run-9",
                task_id="task-9",
                attempt_id="att-9",
                subject_sha="sha",
                skip_review=True,
                run_dir=self.out,
            )
        skipped.assert_not_called()
        self.assertEqual(recorded.decision, "pass")
        self.assertFalse(recorded.blocked)
        self.assertEqual(recorded.manifest_id, "artifact-1")
        self.assertEqual(memory.verdicts[0].kind, "ui_visual")

    def test_skip_review_does_not_pass_required_criteria(self) -> None:
        policy = UiVerifyPolicy(
            mode="always",
            base_url="http://127.0.0.1:9",
            acceptance_criteria=["Save button is visible", "URL shows /dashboard"],
            required=True,
        )
        memory = _Memory()
        with patch("hflow.ui_verify.capture_ui", return_value=self._capture()), \
                patch("hflow.ui_verify.ui_review.run_vlm_review") as skipped:
            recorded = run_ui_verification(
                policy,
                memory=memory,
                run_id="run-1",
                task_id="task-1",
                attempt_id="att-1",
                subject_sha="abc123456789",
                skip_review=True,
                run_dir=self.out,
            )
        skipped.assert_not_called()
        self.assertEqual(recorded.decision, "fail")
        self.assertTrue(recorded.blocked)
        verdict = memory.verdicts[0]
        self.assertEqual(verdict.decision, "fail")
        self.assertGreaterEqual(sum(
            1 for item in verdict.findings if isinstance(item, dict) and item.get("severity") == "P0"
        ), 2)
        gate = closeout_gate(
            _Ledger([verdict]),
            "run-1",
            head_sha="abc123456789",
            policy=policy,
        )
        self.assertEqual(gate.state, "blocked")
        self.assertTrue(gate.blocked)
        self.assertEqual(gate.reason, "acceptance criteria were not satisfied")

    def test_review_mp4_does_not_republish_raw_webm(self) -> None:
        review_mp4 = self.out / "review.mp4"
        raw = self.out / "recording.webm"
        frame = self.out / "kf-01.png"
        review_mp4.write_bytes(b"mp4")
        raw.write_bytes(b"webm")
        frame.write_bytes(b"png")
        capture = UiCaptureResult(
            status="captured",
            video_path=str(review_mp4),
            video_alt_paths=[str(raw)],
            keyframe_paths=[str(frame)],
            telemetry={"console_errors": [], "pageerrors": [], "http_errors": []},
        )
        review = ui_review.VlmReviewResult(decision="pass", summary="ok")
        memory = _Memory()
        publish_ui_verify_bundle(
            memory,
            run_id="run-1",
            task_id="task-1",
            attempt_id="att-1",
            base_sha="base",
            subject_sha="subject",
            capture=capture,
            review=review,
            scratch_dir=self.out,
            keep_raw_alt_video=False,
        )
        videos = [path.name for kind, path in memory.files[0] if kind == "ui_video"]
        self.assertEqual(videos, ["review.mp4"])
        self.assertFalse(any(path.suffix == ".webm" for _kind, path in memory.files[0]))

        kept = _Memory()
        publish_ui_verify_bundle(
            kept,
            run_id="run-1",
            task_id="task-1",
            attempt_id="att-1",
            base_sha="base",
            subject_sha="subject",
            capture=capture,
            review=review,
            scratch_dir=self.out,
            keep_raw_alt_video=True,
        )
        suffixes = [path.suffix for kind, path in kept.files[0] if kind == "ui_video"]
        self.assertEqual(suffixes, [".mp4", ".webm"])

    def test_fallback_publish_dir_is_removed(self) -> None:
        created: list[Path] = []
        real_mkdtemp = tempfile.mkdtemp

        def track(*args: object, **kwargs: object) -> str:
            path = real_mkdtemp(*args, **kwargs)  # type: ignore[arg-type]
            created.append(Path(path))
            return path

        capture = UiCaptureResult(status="captured", telemetry={"ok": True})
        review = ui_review.VlmReviewResult(decision="pass", summary="ok")
        with patch("hflow.ui_verify.tempfile.mkdtemp", side_effect=track):
            published = publish_ui_verify_bundle(
                _Memory(),
                run_id="run-1",
                task_id="task-1",
                attempt_id="att-1",
                base_sha="base",
                subject_sha="subject",
                capture=capture,
                review=review,
            )
        self.assertEqual(published["manifest_id"], "artifact-1")
        pub_dirs = [path for path in created if path.name.startswith("hflow-ui-pub-")]
        self.assertTrue(pub_dirs)
        self.assertTrue(all(not path.exists() for path in pub_dirs))

        created.clear()

        class _Boom(_Memory):
            def publish_artifact(self, run_id, task_id, attempt_id, *, base_sha, subject_sha, files, actor=""):
                del run_id, task_id, attempt_id, base_sha, subject_sha, files, actor
                raise RuntimeError("disk full")

        with patch("hflow.ui_verify.tempfile.mkdtemp", side_effect=track):
            with self.assertRaises(RuntimeError):
                publish_ui_verify_bundle(
                    _Boom(),
                    run_id="run-1",
                    task_id="task-1",
                    attempt_id="att-1",
                    base_sha="base",
                    subject_sha="subject",
                    capture=capture,
                    review=review,
                )
        pub_dirs = [path for path in created if path.name.startswith("hflow-ui-pub-")]
        self.assertTrue(pub_dirs)
        self.assertTrue(all(not path.exists() for path in pub_dirs))

    def test_criteria_and_cfg_defaults_reach_review_policy(self) -> None:
        spec = ExecutionSpec(
            task_id="task-1",
            project="demo",
            repo_path=".",
            title="Add button",
            description="frontend button",
            criteria=["primary button is visible", "no overlap"],
            ui_verify=UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9"),
        )
        seen: dict[str, UiVerifyPolicy] = {}

        def review(**kwargs):
            seen["policy"] = kwargs["policy"]
            return ui_review.VlmReviewResult(decision="pass", summary="ok")

        capture = UiCaptureResult(status="captured", video_path=str(self.out / "v.webm"), telemetry={})
        (self.out / "v.webm").write_bytes(b"webm")
        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(dual_review=True, cleanup_raw_capture=False)), \
                patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", side_effect=review):
            result = run_ui_verification(spec)
        self.assertEqual(result.decision, "pass")
        self.assertEqual(seen["policy"].acceptance_criteria, ["primary button is visible", "no overlap"])
        self.assertTrue(seen["policy"].dual_review)
        self.assertFalse(seen["policy"].cleanup_raw_capture)
        self.assertEqual(spec.ui_verify.acceptance_criteria, ["primary button is visible", "no overlap"])

        explicit = ExecutionSpec(
            task_id="task-2",
            project="demo",
            repo_path=".",
            title="Add button",
            description="frontend button",
            criteria=["from cli"],
            ui_verify=UiVerifyPolicy(
                mode="always",
                base_url="http://127.0.0.1:9",
                acceptance_criteria=["already set"],
                dual_review=True,
                cleanup_raw_capture=False,
            ),
        )
        seen.clear()
        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(dual_review=False, cleanup_raw_capture=True)), \
                patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", side_effect=review):
            run_ui_verification(explicit)
        self.assertEqual(seen["policy"].acceptance_criteria, ["already set"])
        self.assertTrue(seen["policy"].dual_review)
        self.assertFalse(seen["policy"].cleanup_raw_capture)

        from_spec = ExecutionSpec.from_dict({
            "taskId": "task-3",
            "project": "demo",
            "repoPath": ".",
            "title": "Add button",
            "description": "frontend button",
            "uiVerify": {
                "mode": "always",
                "baseUrl": "http://127.0.0.1:9",
                "dualReview": False,
                "cleanupRawCapture": True,
            },
        })
        seen.clear()
        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(dual_review=True, cleanup_raw_capture=False)), \
                patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review", side_effect=review):
            run_ui_verification(from_spec)
        self.assertFalse(seen["policy"].dual_review)
        self.assertTrue(seen["policy"].cleanup_raw_capture)

    def test_raw_capture_removed_only_inside_allowed_roots(self) -> None:
        run = self.out / "run"
        notes = run / "notes"
        notes.mkdir(parents=True)
        (notes / "keep.txt").write_text("stay", encoding="utf-8")
        outside = self.out / "outside-capture"
        outside.mkdir()
        (outside / "recording.webm").write_bytes(b"webm")
        capture = UiCaptureResult(
            status="captured",
            video_path=str(outside / "recording.webm"),
            telemetry={"console_errors": [], "pageerrors": [], "http_errors": []},
        )
        memory = _Memory()
        policy = UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9")
        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(cleanup_raw_capture=True)), \
                patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review") as skipped:
            recorded = run_ui_verification(
                policy,
                memory=memory,
                run_id="run-raw",
                task_id="task-raw",
                attempt_id="att-raw",
                run_dir=run,
                skip_review=True,
            )
        skipped.assert_not_called()
        self.assertEqual(recorded.manifest_id, "artifact-1")
        self.assertEqual(list((run / "ui-verify").glob("uiv-*")), [])
        self.assertTrue((notes / "keep.txt").is_file())
        self.assertTrue((outside / "recording.webm").is_file())

        kept_policy = UiVerifyPolicy(
            mode="always",
            base_url="http://127.0.0.1:9",
            cleanup_raw_capture=False,
        )
        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(cleanup_raw_capture=True)), \
                patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review"):
            kept = run_ui_verification(
                kept_policy,
                memory=_Memory(),
                run_id="run-keep",
                run_dir=run,
                skip_review=True,
            )
        self.assertEqual(kept.manifest_id, "artifact-1")
        self.assertTrue(list((run / "ui-verify").glob("uiv-*")))

        temp_capture = Path(tempfile.mkdtemp(prefix="hflow-ui-"))
        try:
            (temp_capture / "recording.webm").write_bytes(b"webm")
            temp_result = UiCaptureResult(
                status="captured",
                video_path=str(temp_capture / "recording.webm"),
                telemetry={"console_errors": [], "pageerrors": [], "http_errors": []},
            )
            with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg()), \
                    patch("hflow.ui_verify.capture_ui", return_value=temp_result), \
                    patch("hflow.ui_verify.ui_review.run_vlm_review"):
                cleaned = run_ui_verification(
                    policy,
                    memory=_Memory(),
                    run_id="run-temp",
                    skip_review=True,
                )
            self.assertEqual(cleaned.manifest_id, "artifact-1")
            self.assertFalse(temp_capture.exists(), "auto hflow-ui temp capture should be removed")
        finally:
            shutil.rmtree(temp_capture, ignore_errors=True)

        decoy = Path(tempfile.mkdtemp(prefix="hflow-ui-pub-"))
        try:
            decoy_video = decoy / "nested" / "recording.webm"
            decoy_video.parent.mkdir()
            decoy_video.write_bytes(b"webm")
            decoy_capture = UiCaptureResult(status="captured", video_path=str(decoy_video), telemetry={})
            ui_verify._cleanup_raw_capture(decoy_capture, "", None)
            self.assertTrue(decoy_video.is_file())
        finally:
            shutil.rmtree(decoy, ignore_errors=True)

    def test_scratch_removed_when_publish_fails_or_manifest_is_empty(self) -> None:
        leaked = Path(tempfile.mkdtemp(prefix="hflow-ui-", dir=self.out))
        (leaked / "raw.txt").write_text("raw", encoding="utf-8")
        capture = UiCaptureResult(
            status="capture_error",
            reason="server_not_ready",
            mode_used="mode_b",
            output_dir=str(leaked),
            telemetry={},
        )

        class Boom:
            def publish_artifact(self, *args, **kwargs):
                del args, kwargs
                raise RuntimeError("publish failed")

            def submit_verdict(self, *args, **kwargs):
                del args, kwargs
                raise AssertionError("verdict should not be submitted")

        policy = UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9")
        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(cleanup_raw_capture=True)), \
                patch("hflow.ui_verify.capture_ui", return_value=capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review"):
            failed = run_ui_verification(policy, memory=Boom(), run_id="run-fail", skip_review=True)
        self.assertEqual(failed.manifest_id, "")
        self.assertFalse(leaked.exists())

        run = self.out / "owned-run"
        created: dict[str, Path] = {}

        def fake_capture(policy, decision=None, **kwargs):
            del policy, decision
            out = Path(kwargs["output_dir"])
            out.mkdir(parents=True, exist_ok=True)
            (out / "raw.txt").write_text("raw", encoding="utf-8")
            created["out"] = out
            return UiCaptureResult(
                status="capture_error",
                reason="server_not_ready",
                mode_used="mode_b",
                output_dir=str(out),
                telemetry={},
            )

        class EmptyManifest:
            def publish_artifact(self, *args, **kwargs):
                del args, kwargs
                return SimpleNamespace(manifest_id="")

            def submit_verdict(self, verdict, *, actor=""):
                del actor
                return Path("verdict.json"), verdict

        with patch("hflow.ui_verify.ui_verify_config", return_value=_ui_cfg(cleanup_raw_capture=True)), \
                patch("hflow.ui_verify.capture_ui", side_effect=fake_capture), \
                patch("hflow.ui_verify.ui_review.run_vlm_review"), \
                patch("hflow.ui_verify.publish_ui_verify_bundle", return_value={"manifest_id": "", "verdict_id": ""}):
            empty = run_ui_verification(
                policy,
                memory=EmptyManifest(),
                run_id="run-empty",
                run_dir=run,
                skip_review=True,
            )
        self.assertEqual(empty.manifest_id, "")
        self.assertTrue(created["out"])
        self.assertFalse(created["out"].exists())


class GateTests(unittest.TestCase):
    def _verdict(self, **overrides: object) -> AuditVerdict:
        data: dict[str, object] = {
            "passed": True,
            "verify_passed": True,
            "auditor_runner": "codex",
            "summary": "UI visual",
            "kind": "ui_visual",
            "decision": "pass",
            "run_id": "run-1",
            "subject_sha": "abc123456789",
            "findings": [{"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info", "duration_ms": 38000, "console_errors": 0, "page_errors": 0, "failed_requests": 0, "http_5xx": 0}],
        }
        data.update(overrides)
        return AuditVerdict(**data)  # type: ignore[arg-type]

    def test_closeout_states(self) -> None:
        ledger = _Ledger()
        off = closeout_gate(ledger, "run-1", cfg={"mode": "off"}, changed_paths=["src/App.tsx"])
        self.assertEqual(off.state, "off")
        self.assertFalse(off.blocked)

        auto_idle = closeout_gate(ledger, "run-1", cfg={"mode": "auto"}, changed_paths=["src/hflow/ledger.py"])
        self.assertEqual(auto_idle.state, "off")
        self.assertFalse(auto_idle.blocked)

        advisory = closeout_gate(
            ledger,
            "run-1",
            cfg={"mode": "auto"},
            changed_paths=["src/App.tsx"],
            policy=UiVerifyPolicy(mode="auto", required=False),
        )
        self.assertEqual(advisory.state, "off")
        self.assertFalse(advisory.blocked)

        missing = closeout_gate(
            ledger,
            "run-1",
            head_sha="abc123456789",
            cfg={"mode": "auto", "block_on": "p0"},
            changed_paths=["src/App.tsx"],
            policy=UiVerifyPolicy(mode="auto", required=True, block_on="p0"),
        )
        self.assertEqual(missing.state, "missing")
        self.assertTrue(missing.blocked)

        always_missing = closeout_gate(ledger, "run-1", cfg={"mode": "always"})
        self.assertEqual(always_missing.state, "missing")
        self.assertTrue(always_missing.blocked)

        fresh = self._verdict()
        passed = closeout_gate(_Ledger([fresh]), "run-1", head_sha="abc123456789", cfg={"mode": "auto"})
        self.assertEqual(passed.state, "pass")
        self.assertFalse(passed.blocked)
        self.assertEqual(passed.subject_sha, "abc123456789")

        stale = closeout_gate(_Ledger([fresh]), "run-1", head_sha="fff999", cfg={"mode": "auto"})
        self.assertEqual(stale.state, "stale")
        self.assertTrue(stale.blocked)

        blocked_verdict = self._verdict(
            passed=False,
            decision="fail",
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
                {"severity": "P0", "summary": "clipped", "frame": "kf-003", "t_ms": 12400},
                {"severity": "P1", "summary": "contrast"},
            ],
        )
        blocked = closeout_gate(_Ledger([blocked_verdict]), "run-1", head_sha="abc123456789", cfg={"mode": "always", "block_on": "p0"})
        self.assertEqual(blocked.state, "blocked")
        self.assertTrue(blocked.blocked)
        self.assertEqual(blocked.p0_count, 1)
        self.assertEqual(blocked.p1_count, 1)

        p1_only = self._verdict(
            passed=False,
            decision="fail",
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
                {"severity": "P1", "summary": "spacing"},
            ],
        )
        shown = closeout_gate(_Ledger([p1_only]), "run-1", head_sha="abc123456789", cfg={"block_on": "p0", "mode": "always"})
        self.assertEqual(shown.state, "pass")
        self.assertFalse(shown.blocked)
        strict = closeout_gate(
            _Ledger([p1_only]),
            "run-1",
            head_sha="abc123456789",
            cfg={"mode": "always"},
            policy=UiVerifyPolicy(mode="always", block_on="p1"),
        )
        self.assertEqual(strict.state, "blocked")
        self.assertTrue(strict.blocked)

        inconclusive = self._verdict(passed=False, decision="inconclusive")
        hard = closeout_gate(_Ledger([inconclusive]), "run-1", head_sha="abc123456789", cfg={"mode": "always", "block_on": "p0"})
        self.assertEqual(hard.state, "inconclusive")
        self.assertTrue(hard.blocked)
        soft = closeout_gate(
            _Ledger([inconclusive]),
            "run-1",
            head_sha="abc123456789",
            policy=UiVerifyPolicy(mode="always", block_on="never"),
            cfg={"mode": "always"},
        )
        self.assertEqual(soft.state, "inconclusive")
        self.assertFalse(soft.blocked)

        bare_pass = self._verdict()
        criteria_policy = UiVerifyPolicy(
            mode="always",
            acceptance_criteria=["Save button is visible"],
        )
        skipped = closeout_gate(
            _Ledger([bare_pass]),
            "run-1",
            head_sha="abc123456789",
            policy=criteria_policy,
        )
        self.assertEqual(skipped.state, "blocked")
        self.assertTrue(skipped.blocked)
        covered = self._verdict(findings=[
            {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
            {
                "type": "ui_criteria",
                "severity": "info",
                "criteria_results": [{
                    "criterion": "Save button is visible",
                    "status": "pass",
                    "evidence": "Save is on screen.",
                    "timestamp_sec": 1,
                }],
            },
        ])
        accepted = closeout_gate(
            _Ledger([covered]),
            "run-1",
            head_sha="abc123456789",
            policy=criteria_policy,
        )
        self.assertEqual(accepted.state, "pass")
        self.assertFalse(accepted.blocked)

        failed = self._verdict(
            passed=False,
            decision="fail",
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
                {"severity": "P0", "summary": "Save is missing"},
                {
                    "type": "ui_criteria",
                    "severity": "info",
                    "criteria_results": [{
                        "criterion": "Save button is visible",
                        "status": "fail",
                        "evidence": "Save is not shown.",
                        "timestamp_sec": 1,
                    }],
                },
            ],
        )
        warn_policy = UiVerifyPolicy(
            mode="always",
            required=True,
            block_on="p0",
            on_fail="warn",
            acceptance_criteria=["Save button is visible"],
        )
        warned = closeout_gate(
            _Ledger([failed]),
            "run-1",
            head_sha="abc123456789",
            policy=warn_policy,
        )
        self.assertFalse(warned.blocked)
        self.assertFalse(ui_verify._should_block(warn_policy, "fail", 1, 0, "captured"))
        never_policy = UiVerifyPolicy(
            mode="always",
            required=True,
            block_on="never",
            on_fail="block",
            acceptance_criteria=["Save button is visible"],
        )
        never = closeout_gate(
            _Ledger([failed]),
            "run-1",
            head_sha="abc123456789",
            policy=never_policy,
        )
        self.assertFalse(never.blocked)
        self.assertFalse(ui_verify._should_block(never_policy, "fail", 1, 0, "captured"))

    def test_waive_submits_human_pass_and_gate_accepts_it(self) -> None:
        prior = self._verdict(
            passed=False,
            decision="fail",
            evidence_refs=["artifact:artifact-9"],
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
                {"severity": "P0", "summary": "clipped"},
            ],
        )
        ledger = _Ledger([prior])
        memory = _Memory()
        waived = waive_ui_verify(memory, ledger, run_id="run-1", reason="accepted for launch", subject_sha="abc123456789")
        self.assertEqual(waived.auditor_runner, "human")
        self.assertEqual(waived.kind, "ui_visual")
        self.assertEqual(waived.decision, "pass")
        self.assertTrue(waived.summary.startswith("waived:"))
        self.assertEqual(waived.findings[0]["type"], UI_TELEMETRY_SUMMARY_TYPE)
        self.assertTrue(any(ref.startswith("verdict:") for ref in waived.evidence_refs))
        self.assertIn("artifact:artifact-9", waived.evidence_refs)
        ledger.verdicts.append(waived)
        gate = closeout_gate(ledger, "run-1", head_sha="abc123456789", cfg={"mode": "always", "block_on": "p0"})
        self.assertEqual(gate.state, "pass")
        self.assertFalse(gate.blocked)
        self.assertEqual(gate.reason, "waived")

    def test_format_block(self) -> None:
        self.assertEqual(format_ui_verify_block(UiVerifyGateResult(state="off")), "")
        quiet = format_ui_verify_block({"state": "off", "run_id": "run-1"}, color=True)
        self.assertEqual(quiet, "")
        passed = closeout_gate(
            _Ledger([self._verdict()]),
            "run-1",
            head_sha="abc123456789",
            cfg={"mode": "always"},
        )
        passed.video_name = "capture.webm"
        text = format_ui_verify_block(passed, run_id="run-1")
        self.assertIn("PASS", text)
        self.assertIn("P0×0", text)
        self.assertIn("capture.webm", text)
        self.assertIn("hflow ui-verify show --run run-1", text)
        with patch.dict(os.environ, {"NO_COLOR": ""}, clear=False):
            os.environ.pop("NO_COLOR", None)
            colored = format_ui_verify_block(passed, run_id="run-1", color=True)
        self.assertIn("\033[32m", colored)
        with patch.dict(os.environ, {"NO_COLOR": "1"}):
            plain = format_ui_verify_block(passed, run_id="run-1", color=True)
        self.assertNotIn("\033[", plain)

        blocked = UiVerifyGateResult(
            state="blocked",
            blocked=True,
            run_id="run-1",
            subject_sha="abc123456789",
            head_sha="abc123456789",
            p0_count=1,
            p1_count=1,
            reviewer="codex",
            review_mode="hybrid",
            video_path=str(Path.home() / "runs" / "capture.webm"),
            video_name="capture.webm",
            video_size_bytes=4_200_000,
            video_sha256="9be1c0abcdef",
            duration_ms=38000,
            telemetry={"console_errors": 0, "page_errors": 0, "failed_requests": 1, "http_5xx": 0},
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
                {"severity": "P0", "summary": "button clipped", "frame": "kf-003", "t_ms": 12400},
            ],
        )
        block = format_ui_verify_block(blocked, run_id="run-1")
        self.assertIn("BLOCKED", block)
        self.assertIn("P0×1", block)
        self.assertIn("button clipped", block)
        self.assertIn("kf-003", block)
        self.assertNotIn(str(Path.home()), block)
        self.assertIn("~", block)
        missing = format_ui_verify_block(UiVerifyGateResult(state="missing", blocked=True, run_id="run-1"), run_id="run-1")
        self.assertIn("MISSING", missing)
        stale = format_ui_verify_block(UiVerifyGateResult(state="stale", blocked=True, run_id="run-1"))
        self.assertIn("STALE", stale)
        inconclusive = format_ui_verify_block(UiVerifyGateResult(state="inconclusive", blocked=True, run_id="run-1"), run_id="run-1")
        self.assertIn("INCONCLUSIVE", inconclusive)


class ExistingVideoReviewTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def test_existing_video_copies_redacts_telemetry_and_forwards_context(self) -> None:
        vid = self.root / "trial.mp4"
        vid.write_bytes(b"\x00" * 4096)
        tel = self.root / "tel.json"
        tel.write_text(json.dumps({"console_errors": [{"text": "Bearer secret123"}]}), encoding="utf-8")

        policy = UiVerifyPolicy.from_dict({
            "videoPath": str(vid),
            "telemetryPath": str(tel),
            "context": "Verify modal does not block submit",
        })
        self.assertTrue(policy.has_capture_target())
        decision = classify_ui_task(policy, work_dir=str(self.root))
        self.assertTrue(decision.should_run)
        self.assertEqual(decision.reason, "explicit")

        with patch("hflow.ui_verify.shutil.which", return_value=None):
            cap = capture_ui(policy, decision, work_dir=str(self.root), output_dir=self.root / "out")
        self.assertEqual(cap.status, "captured")
        self.assertEqual(cap.mode_used, "existing_video")
        self.assertEqual(cap.runner_used, "existing")
        self.assertTrue(cap.video_path.endswith("recording.mp4"))
        self.assertNotIn("secret123", json.dumps(cap.telemetry))
        self.assertIn("Verify modal does not block submit", ui_verify._task_context(policy)[0])

    def test_existing_video_rejects_missing_bad_ext_and_symlink(self) -> None:
        missing = capture_ui(UiVerifyPolicy(video_path="nope.mp4"), work_dir=str(self.root), output_dir=self.root / "o1")
        self.assertEqual((missing.status, missing.reason), ("capture_error", "missing_video"))

        txt = self.root / "notes.txt"
        txt.write_text("hi", encoding="utf-8")
        bad = capture_ui(UiVerifyPolicy(video_path=str(txt)), work_dir=str(self.root), output_dir=self.root / "o2")
        self.assertEqual((bad.status, bad.reason), ("capture_error", "unsupported_video"))

        real = self.root / "real.mp4"
        real.write_bytes(b"\x00" * 4096)
        link = self.root / "link.mp4"
        link.symlink_to(real)
        sym = capture_ui(UiVerifyPolicy(video_path=str(link)), work_dir=str(self.root), output_dir=self.root / "o3")
        self.assertEqual((sym.status, sym.reason), ("capture_error", "unsafe_output"))

    def test_closeout_gate_inherits_spec_criteria_and_config_block_on_p1(self) -> None:
        v_no_criteria = AuditVerdict(
            passed=True,
            verify_passed=True,
            auditor_runner="agy",
            summary="UI visual: P0×0 P1×1 ok",
            kind="ui_visual",
            decision="pass",
            run_id="run-g",
            task_id="t1",
            attempt_id="a1",
            subject_sha="sha123",
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info"},
                {"severity": "P1", "summary": "minor contrast"},
            ],
        )
        # 1) Inherited spec_criteria blocks when verdict did not check it
        gate_crit = closeout_gate(
            _Ledger([v_no_criteria]),
            "run-g",
            head_sha="sha123",
            policy=UiVerifyPolicy(mode="always"),
            spec_criteria=["Model switches immediately after save"],
        )
        self.assertTrue(gate_crit.blocked)
        self.assertEqual(gate_crit.state, "blocked")

        # 2) Config-level block_on=p1 blocks when policy did not explicitly set block_on,
        #    including after round-tripping ExecutionSpec through to_dict/from_dict.
        spec_implicit = ExecutionSpec.from_dict({
            "taskId": "t1", "project": "p", "repoPath": "/repo", "title": "t", "description": "d",
            "uiVerify": {"mode": "always"},
        })
        reloaded_implicit = ExecutionSpec.from_dict(spec_implicit.to_dict())
        gate_p1 = closeout_gate(
            _Ledger([v_no_criteria]),
            "run-g",
            head_sha="sha123",
            cfg={"mode": "always", "block_on": "p1"},
            policy=reloaded_implicit.ui_verify,
        )
        self.assertTrue(gate_p1.blocked)
        self.assertEqual(gate_p1.state, "blocked")

        # 3) Sole explicit block_on=p0 survives serialization and overrides machine p1
        spec_explicit_p0 = ExecutionSpec.from_dict({
            "taskId": "t1", "project": "p", "repoPath": "/repo", "title": "t", "description": "d",
            "uiVerify": {"blockOn": "p0"},
        })
        reloaded_p0 = ExecutionSpec.from_dict(spec_explicit_p0.to_dict())
        self.assertIn("block_on", reloaded_p0.ui_verify.explicit_fields())
        gate_override = closeout_gate(
            _Ledger([v_no_criteria]),
            "run-g",
            head_sha="sha123",
            cfg={"mode": "always", "block_on": "p1"},
            policy=reloaded_p0.ui_verify,
        )
        self.assertFalse(gate_override.blocked)
        self.assertEqual(gate_override.state, "pass")

    def test_skip_review_redacts_criterion_secrets(self) -> None:
        secret = "sk-" + "1234567890abcdefghij"
        bare = "ghp_" + "abcdefghij1234567890abcd"
        policy = UiVerifyPolicy(mode="always", acceptance_criteria=[f"Use key={secret} and {bare} safely"])
        cap = UiCaptureResult(status="captured", telemetry={"console_errors": [], "pageerrors": [], "http_errors": []})
        res = ui_verify._skip_review_result(cap, policy)
        serialized = json.dumps(res.to_dict(), ensure_ascii=False)
        self.assertEqual(res.decision, "fail")
        self.assertNotIn(secret, serialized)
        self.assertNotIn(bare, serialized)

    def test_publish_falls_back_to_alt_when_primary_oversized_or_trimmed(self) -> None:
        big_primary = self.root / "review.mp4"
        big_primary.write_bytes(b"x" * 2048)
        small_raw = self.root / "recording.webm"
        small_raw.write_bytes(b"y" * 256)
        frame = self.root / "kf.png"
        frame.write_bytes(b"z" * 64)
        cap = UiCaptureResult(
            status="captured",
            video_path=str(big_primary),
            video_alt_paths=[str(small_raw)],
            keyframe_paths=[str(frame)],
            telemetry={"console_errors": [], "pageerrors": [], "http_errors": []},
        )
        review = ui_review.VlmReviewResult(decision="pass", summary="ok")
        mem = _Memory()
        with patch.object(ui_verify, "_MAX_PUBLISH_BYTES", 1024):
            pub = publish_ui_verify_bundle(
                mem,
                run_id="run-v",
                task_id="t1",
                attempt_id="a1",
                base_sha="b",
                subject_sha="s",
                capture=cap,
                review=review,
                scratch_dir=self.root,
                keep_raw_alt_video=False,
            )
        published_videos = [p.name for kind, p in mem.files[0] if kind == "ui_video"]
        self.assertEqual(published_videos, ["recording.webm"])
        self.assertEqual(pub["verdict"].decision, "pass")

        # When primary was trimmed shorter than source, keep full recording alt too
        trimmed_cap = UiCaptureResult(
            status="captured",
            video_path=str(small_raw),
            video_alt_paths=[str(big_primary)],
            keyframe_paths=[str(frame)],
            telemetry={"console_errors": [], "pageerrors": [], "http_errors": [], "video_trimmed": True},
        )
        mem2 = _Memory()
        publish_ui_verify_bundle(
            mem2,
            run_id="run-v2",
            task_id="t1",
            attempt_id="a1",
            base_sha="b",
            subject_sha="s",
            capture=trimmed_cap,
            review=review,
            scratch_dir=self.root,
            keep_raw_alt_video=False,
        )
        published_videos2 = [p.name for kind, p in mem2.files[0] if kind == "ui_video"]
        self.assertEqual(published_videos2, ["recording.webm", "review.mp4"])

        # Trimmed primary + one oversized alt + one usable alt -> stays pass
        huge_alt = self.root / "huge.webm"
        huge_alt.write_bytes(b"h" * 2048)
        usable_alt = self.root / "full.webm"
        usable_alt.write_bytes(b"u" * 300)
        trimmed_mixed = UiCaptureResult(
            status="captured",
            video_path=str(small_raw),
            video_alt_paths=[str(huge_alt), str(usable_alt)],
            keyframe_paths=[str(frame)],
            telemetry={"console_errors": [], "pageerrors": [], "http_errors": [], "video_trimmed": True},
        )
        mem3 = _Memory()
        with patch.object(ui_verify, "_MAX_PUBLISH_BYTES", 1024):
            pub3 = publish_ui_verify_bundle(
                mem3,
                run_id="run-v3",
                task_id="t1",
                attempt_id="a1",
                base_sha="b",
                subject_sha="s",
                capture=trimmed_mixed,
                review=review,
                scratch_dir=self.root,
                keep_raw_alt_video=False,
            )
        self.assertEqual([p.name for kind, p in mem3.files[0] if kind == "ui_video"], ["recording.webm", "full.webm"])
        self.assertEqual(pub3["verdict"].decision, "pass")
        self.assertEqual(pub3["verdict"].findings[0]["video_dropped"], "")


class RunUiVerificationPoolTests(unittest.TestCase):
    def test_run_ui_verification_forwards_the_shared_pool(self):
        pool = object()
        decision = ui_verify.UiTaskDecision(should_run=True, status="run", reason="ui", is_ui_task=True)
        with patch.object(ui_verify, "classify_ui_task", return_value=decision), \
                patch.object(ui_verify, "capture_ui", return_value=UiCaptureResult(status="not_run")) as capture:
            run_ui_verification(UiVerifyPolicy(mode="on"), compute_pool=pool, skip_review=True)
        self.assertIs(capture.call_args.kwargs["compute_pool"], pool)


if __name__ == "__main__":
    unittest.main()
