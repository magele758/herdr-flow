"""Disk GC and orphaned-temp cleanup. All fixtures stay inside TemporaryDirectory."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
import inspect
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from hflow import cli, research, worktree_gc
from hflow.contracts import ArtifactManifest, AuditVerdict, DeliveryResult, ExecutionSpec, ResearchPolicy
from hflow.ledger import Ledger
from hflow.memory import SharedMemory
from hflow.prune import (
    PrunePolicy,
    _broad_temp_roots,
    _build_protected_index,
    _collect,
    _collect_protected_inodes,
    _darwin_user_temp_dir,
    _default_list_all_terminals,
    _default_rm_terminal,
    _default_tmp_dirs,
    _normalize_terminal_inventory,
    _scan_finished_terminals,
    _scan_orphan_terminals,
    read_terminal_inventory,
    cleanup_orphaned_tmp,
    cleanup_run_ui_scratch,
    format_prune_report,
    guarded_worktree_remove_lock,
    plan_prune,
    run_prune,
    stale_judging_max_age_secs,
)


def _backdate(path: Path, *, days: float = 0.0, hours: float = 0.0) -> None:
    stamp = time.time() - (days * 86400.0) - (hours * 3600.0)
    directories: list[Path] = []

    def touch(target: Path) -> None:
        if not target.is_symlink():
            os.utime(target, (stamp, stamp))

    if path.is_dir() and not path.is_symlink():
        for dirpath, dirnames, filenames in os.walk(path, followlinks=False):
            base = Path(dirpath)
            dirnames[:] = [name for name in dirnames if not (base / name).is_symlink()]
            directories.append(base)
            for name in filenames:
                touch(base / name)
        for directory in reversed(directories):
            touch(directory)
    else:
        touch(path)


def _write(path: Path, payload: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def _iso_ago(seconds: float) -> str:
    stamp = datetime.now(timezone.utc) - timedelta(seconds=seconds)
    return stamp.strftime("%Y-%m-%dT%H:%M:%SZ")


def _set_delivery_updated_at(ledger: Ledger, delivery_id: str, updated_at: str) -> None:
    connection = sqlite3.connect(ledger.db_path)
    try:
        connection.row_factory = sqlite3.Row
        row = connection.execute(
            "SELECT data FROM deliveries WHERE delivery_id = ?",
            (delivery_id,),
        ).fetchone()
        data = json.loads(row["data"])
        data["updated_at"] = updated_at
        connection.execute(
            "UPDATE deliveries SET updated_at = ?, data = ? WHERE delivery_id = ?",
            (updated_at, json.dumps(data, ensure_ascii=False, sort_keys=True), delivery_id),
        )
        connection.commit()
    finally:
        connection.close()


def _term(tid: str, *, name: str = "hf-worker", state: str = "finished", **extra) -> dict:
    record = {"address": tid, "name": name, "state": state}
    record.update(extra)
    return record


def _isolated_policy(root: Path, **overrides) -> PrunePolicy:
    policy = PrunePolicy(
        runs_dir=root / "runs",
        tmp_dirs=[root / "no-tmp"],
        include_tmp=False,
        include_media=False,
        include_scratch=False,
        include_terminals=False,
    )
    for key, value in overrides.items():
        setattr(policy, key, value)
    return policy


def _delivery_snapshot(ledger: Ledger) -> list[tuple[str, str, str, str]]:
    connection = sqlite3.connect(ledger.db_path)
    try:
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            "SELECT delivery_id, status, updated_at, data FROM deliveries ORDER BY delivery_id"
        ).fetchall()
        return [(row["delivery_id"], row["status"], row["updated_at"], row["data"]) for row in rows]
    finally:
        connection.close()


class PruneEngineTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        # Keep discovery, removal, and legacy-batch scans off the host.
        self._hc_live_patch = patch("hflow.prune._default_list_live_terminals", return_value=[])
        self._hc_list_patch = patch("hflow.prune._default_list_all_terminals", return_value=[])
        self._hc_rm_patch = patch("hflow.prune._default_rm_terminal", return_value=False)
        self._home_patch = patch(
            "hflow.prune.hflow_home", return_value=self.root / "isolated-hflow-home",
        )
        self._legacy_home_patch = patch(
            "hflow.prune._default_hflow_home", return_value=self.root / "isolated-hflow-home",
        )
        self._hc_live_patch.start()
        self._hc_list_patch.start()
        self._hc_rm_patch.start()
        self._home_patch.start()
        self._legacy_home_patch.start()
        self.addCleanup(self._stop_hc_patches)
        self.addCleanup(self._home_patch.stop)
        self.addCleanup(self._legacy_home_patch.stop)

    def _stop_hc_patches(self) -> None:
        for item in (self._hc_live_patch, self._hc_list_patch, self._hc_rm_patch):
            try:
                item.stop()
            except RuntimeError:
                pass

    def test_policy_and_report_contracts_round_trip(self) -> None:
        policy = PrunePolicy(runs_dir=self.root / "runs", tmp_dirs=[self.root / "tmp"])
        data = policy.to_dict()
        self.assertEqual(data["max_age_days"], 7.0)
        self.assertEqual(data["max_total_mb"], 500.0)
        self.assertEqual(data["keep_verdicts"], True)
        self.assertEqual(data["dry_run"], True)
        self.assertEqual(data["runs_dir"], str(self.root / "runs"))
        self.assertEqual(data["tmp_dirs"], [str(self.root / "tmp")])

    def test_default_tmp_dirs_are_resolved_and_deduped(self) -> None:
        roots = _default_tmp_dirs()
        self.assertEqual(len(roots), len(set(roots)))
        self.assertIn(Path(tempfile.gettempdir()).resolve(), roots)
        self.assertIn(Path("/tmp").resolve(), roots)

    def test_cleanup_ui_scratch_dry_run_and_apply_leave_artifacts(self) -> None:
        run = self.root / "run-done"
        scratch = run / "ui-verify"
        nested = _write(scratch / "nested" / "pad.txt", b"scratch-bytes")
        top = _write(scratch / "top.txt", b"xyz")
        artifact = _write(run / "artifacts" / "art" / "files" / "keep.mp4", b"video")
        ledger = _write(run / "ledger.db", b"db")
        expected = len(b"scratch-bytes") + len(b"xyz")

        preview = cleanup_run_ui_scratch(run, dry_run=True)
        self.assertTrue(preview["ok"])
        self.assertTrue(preview["dry_run"])
        self.assertEqual(preview["reclaimed_bytes"], expected)
        self.assertIn(str(scratch), preview["removed"])
        self.assertTrue(nested.is_file())
        self.assertTrue(top.is_file())

        applied = cleanup_run_ui_scratch(str(run), dry_run=False)
        self.assertTrue(applied["ok"])
        self.assertFalse(applied["dry_run"])
        self.assertEqual(applied["reclaimed_bytes"], expected)
        self.assertFalse(scratch.exists())
        self.assertTrue(artifact.is_file())
        self.assertEqual(ledger.read_bytes(), b"db")
        self.assertTrue(run.is_dir())

    def test_cleanup_ui_scratch_refuses_symlink_and_missing_dirs(self) -> None:
        missing = cleanup_run_ui_scratch(self.root / "missing")
        self.assertTrue(missing["ok"])
        self.assertEqual(missing["removed"], [])
        self.assertEqual(missing["reclaimed_bytes"], 0)

        run = self.root / "run"
        run.mkdir()
        empty = cleanup_run_ui_scratch(run)
        self.assertTrue(empty["ok"])
        self.assertEqual(empty["removed"], [])
        self.assertTrue(run.is_dir())

        outside = self.root / "outside"
        secret = _write(outside / "secret.txt", b"secret")
        link = run / "ui-verify"
        link.symlink_to(outside, target_is_directory=True)
        refused = cleanup_run_ui_scratch(run, dry_run=False)
        self.assertTrue(any("symlink" in err for err in refused["errors"]))
        self.assertTrue(link.is_symlink())
        self.assertEqual(secret.read_bytes(), b"secret")
        self.assertEqual(refused["removed"], [])

        nested = self.root / "nested-link"
        nested.mkdir()
        real = _write(nested / "ui-verify" / "plain.txt", b"plain")
        pointed = _write(self.root / "pointed.txt", b"pointed")
        (nested / "ui-verify" / "alias.txt").symlink_to(pointed)
        held = cleanup_run_ui_scratch(nested, dry_run=False)
        self.assertTrue(any("symlink" in err for err in held["errors"]))
        self.assertTrue(real.is_file())
        self.assertEqual(pointed.read_bytes(), b"pointed")

    def test_orphaned_tmp_prefixes_symlinks_age_and_active_worktrees(self) -> None:
        scan = self.root / "scan"
        scan.mkdir()
        other = scan / "scan-link"
        other.symlink_to(scan, target_is_directory=True)
        probe = scan / "hflow-ui-probe-old"
        _write(probe / "probe.txt", b"probe")
        _backdate(probe, hours=48)
        pub = scan / "hflow-ui-pub-old"
        _write(pub / "pub.txt", b"pub")
        _backdate(pub, hours=48)
        ui_old = scan / "hflow-ui-old"
        _write(ui_old / "ui.txt", b"ui")
        _backdate(ui_old, hours=48)
        ui_fresh = scan / "hflow-ui-fresh"
        _write(ui_fresh / "fresh.txt", b"fresh")
        probe_fresh = scan / "hflow-ui-probe-fresh"
        _write(probe_fresh / "fresh.txt", b"fresh-probe")
        unrelated = scan / "pytest-cache"
        _write(unrelated / "data.txt", b"keep")
        _backdate(unrelated, hours=100)
        outside = self.root / "outside"
        secret = _write(outside / "secret.txt", b"secret")
        link = scan / "hflow-link"
        link.symlink_to(outside, target_is_directory=True)
        live = scan / "hflow-live-work"
        _write(live / "main.txt", b"live")
        (live / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        _backdate(live, hours=72)
        orphan = scan / "hflow-orphan-work"
        _write(orphan / "main.txt", b"orphan")
        (orphan / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        _backdate(orphan, hours=72)
        active_probe = scan / "hflow-ui-probe-active"
        _write(active_probe / "busy.txt", b"busy")
        _backdate(active_probe, hours=72)

        preview = cleanup_orphaned_tmp(
            tmp_dirs=[scan, other],
            max_age_hours=24,
            dry_run=True,
            active_paths={str(live), str(active_probe)},
        )
        self.assertTrue(preview["ok"])
        self.assertTrue(preview["dry_run"])
        self.assertEqual(preview["tmp_dirs"], [str(scan.resolve())])
        removed = {Path(path).name for path in preview["removed"]}
        self.assertEqual(removed, {
            "hflow-ui-probe-old",
            "hflow-ui-pub-old",
            "hflow-ui-old",
        })
        skipped = {Path(item["path"]).name: item["reason"] for item in preview["skipped"]}
        self.assertEqual(skipped["hflow-ui-fresh"], "fresh")
        self.assertEqual(skipped["hflow-ui-probe-fresh"], "fresh")
        self.assertEqual(skipped["hflow-link"], "symlink")
        self.assertEqual(skipped["hflow-live-work"], "active_worktree")
        self.assertEqual(skipped["hflow-ui-probe-active"], "active")
        self.assertEqual(skipped["hflow-orphan-work"], "git_worktree")
        self.assertTrue(probe.is_dir())
        self.assertTrue(secret.is_file())

        applied = cleanup_orphaned_tmp(
            tmp_dirs=[scan],
            max_age_hours=24,
            dry_run=False,
            active_paths={str(live), str(active_probe)},
        )
        self.assertFalse(applied["dry_run"])
        self.assertTrue(applied["ok"])
        self.assertFalse(probe.exists())
        self.assertFalse(pub.exists())
        self.assertFalse(ui_old.exists())
        self.assertTrue(orphan.is_dir())
        self.assertTrue((orphan / "main.txt").is_file())
        self.assertTrue(ui_fresh.is_dir())
        self.assertTrue(probe_fresh.is_dir())
        self.assertTrue(unrelated.is_dir())
        self.assertTrue(link.is_symlink())
        self.assertEqual(secret.read_bytes(), b"secret")
        self.assertTrue(live.is_dir())
        self.assertTrue((live / "main.txt").is_file())
        self.assertTrue(active_probe.is_dir())
        self.assertGreater(applied["reclaimed_bytes"], 0)

    def test_zero_max_age_clears_probe_and_ui_prefixes_but_not_active_paths(self) -> None:
        scan = self.root / "scan"
        scan.mkdir()
        probe = scan / "hflow-ui-probe-now"
        _write(probe / "now.txt", b"now")
        ui = scan / "hflow-ui-now"
        _write(ui / "now.txt", b"now")
        active = scan / "hflow-ui-pub-active"
        _write(active / "now.txt", b"keep")
        result = cleanup_orphaned_tmp(
            tmp_dirs=[scan],
            max_age_hours=0,
            dry_run=False,
            active_paths={str(active)},
        )
        self.assertTrue(result["ok"])
        self.assertFalse(probe.exists())
        self.assertFalse(ui.exists())
        self.assertTrue(active.is_dir())
        self.assertEqual(result["skipped"][0]["reason"], "active")

    def test_missing_and_empty_locations_apply_without_creating_them(self) -> None:
        missing_runs = self.root / "missing-runs"
        missing_tmp = self.root / "missing-tmp"
        policy = PrunePolicy(
            runs_dir=missing_runs,
            tmp_dirs=[missing_tmp],
            include_media=True,
            include_scratch=True,
            include_tmp=True,
        )
        report = run_prune(policy, apply=True)
        self.assertTrue(report.ok)
        self.assertFalse(report.dry_run)
        self.assertEqual(report.summary, "prune apply")
        self.assertEqual(report.items, [])
        self.assertEqual(report.deleted_count, 0)
        self.assertFalse(missing_runs.exists())
        self.assertFalse(missing_tmp.exists())

    def test_policy_dry_run_false_without_apply_does_not_delete(self) -> None:
        scan = self.root / "scan"
        target = scan / "hflow-ui-old"
        _write(target / "old.txt", b"old")
        _backdate(target, hours=48)
        policy = PrunePolicy(
            runs_dir=self.root / "runs",
            tmp_dirs=[scan],
            tmp_max_age_hours=1,
            dry_run=False,
            include_media=False,
            include_scratch=False,
        )
        report = run_prune(policy, apply=False)
        self.assertTrue(report.dry_run)
        self.assertEqual(report.summary, "prune dry-run")
        self.assertEqual(report.deleted_count, 0)
        self.assertTrue(target.is_dir())
        self.assertTrue(report.ok)

        applied = run_prune(policy, apply=True)
        self.assertFalse(applied.dry_run)
        self.assertEqual(applied.summary, "prune apply")
        self.assertFalse(target.exists())

    def test_default_policy_stays_inside_patched_roots(self) -> None:
        home = self.root / "home"
        home.mkdir()
        private = self.root / "scan"
        private.mkdir()
        with patch("hflow.prune.hflow_home", return_value=home), \
             patch("hflow.prune._default_tmp_dirs", return_value=[private]), \
             patch.dict(os.environ, {"HFLOW_LEDGER_DB": ""}):
            report = plan_prune(None)
        self.assertEqual(report.summary, "prune plan")
        self.assertTrue(report.dry_run)
        self.assertEqual(report.deleted_count, 0)
        self.assertEqual(report.items, [])

    def test_active_and_paused_runs_survive_while_inactive_media_is_pruned(self) -> None:
        runs = self.root / "runs"
        runs.mkdir()
        db = self.root / "ledger.db"
        ledger = Ledger(db, runs)
        specs = {
            "run-paused": "paused",
            "run-running": "running",
            "run-done": "done",
        }
        for run_id, status in specs.items():
            spec = ExecutionSpec(
                "task",
                "project",
                "/repo",
                "title",
                "Cleanup fixture",
                request_id=f"req-{run_id}",
            )
            ledger.create_run(spec, run_id=run_id, base_sha="abc", resolved_mode="decompose")
            ledger.update_run_status(run_id, status)

        scan = self.root / "scan"
        scan.mkdir()
        live = scan / "hflow-live-work"
        _write(live / "main.txt", b"live")
        (live / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        paused_work = scan / "hflow-paused-work"
        _write(paused_work / "main.txt", b"paused")
        (paused_work / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        ledger.register_attempt(
            "run-running", "task", "att-running", runner="mock", work_dir=str(live), status="running",
        )
        ledger.register_attempt(
            "run-paused", "task", "att-paused", runner="mock", work_dir=str(paused_work), status="paused",
        )
        _backdate(live, hours=72)
        _backdate(paused_work, hours=72)

        done = runs / "run-done"
        art = done / "artifacts" / "art"
        files = art / "files"
        ancient = _write(files / "ancient.mp4", b"a" * 50)
        mid = _write(files / "mid.mp4", b"m" * 100)
        young = _write(files / "young.mp4", b"y" * 100)
        newest = _write(files / "newest.mp4", b"n" * 40)
        review = _write(files / "review.json", b'{"review":true}\n')
        result = _write(files / "result.json", b'{"result":true}\n')
        telemetry = _write(files / "telemetry.json", b'{"telemetry":true}\n')
        verdict_beside = _write(files / "verdict.json", b'{"verdict":true}\n')
        manifest = _write(art / "manifest.json", b'{"manifest":true}\n')
        note_seed = _write(art / "pruned.json", b'{"schema_version":1,"pruned":["earlier.mp4"],"timestamp":"2000-01-01T00:00:00Z"}\n')
        nested = _write(art / "nested" / "secret.mp4", b"z" * 20)
        loose = _write(done / "artifacts" / "loose.mp4", b"l" * 20)
        flat = _write(done / "artifacts" / "flat" / "movie.webm", b"w" * 10)
        verdict = _write(done / "verdicts" / "verdict-1.json", b'{"kind":"ui_visual"}\n')
        scratch = _write(done / "ui-verify" / "nested" / "pad.txt", b"scratch-bytes")
        _write(done / "ui-verify" / "top.txt", b"xyz")
        run_json = (done / "run.json").read_bytes()

        running = runs / "run-running"
        running_scratch = _write(running / "ui-verify" / "keep.txt", b"running")
        running_media = _write(running / "artifacts" / "art" / "files" / "huge.mp4", b"h" * 5000)
        paused = runs / "run-paused"
        paused_scratch = _write(paused / "ui-verify" / "keep.txt", b"paused")
        paused_media = _write(paused / "artifacts" / "art" / "files" / "old.mp4", b"p" * 5000)

        outside = self.root / "outside"
        secret = _write(outside / "secret.txt", b"secret")
        link = scan / "hflow-link"
        link.symlink_to(outside, target_is_directory=True)
        probe = scan / "hflow-ui-probe-old"
        _write(probe / "probe.txt", b"probe")
        ui_old = scan / "hflow-ui-old"
        _write(ui_old / "ui.txt", b"ui")
        ui_fresh = scan / "hflow-ui-fresh"
        _write(ui_fresh / "fresh.txt", b"fresh")
        unrelated = _write(scan / "pytest-cache" / "data.txt", b"keep")

        protected_bytes = {
            review: review.read_bytes(),
            result: result.read_bytes(),
            telemetry: telemetry.read_bytes(),
            verdict_beside: verdict_beside.read_bytes(),
            manifest: manifest.read_bytes(),
            verdict: verdict.read_bytes(),
        }
        _backdate(ancient, days=10)
        _backdate(mid, days=3)
        _backdate(young, days=2)
        _backdate(newest, days=1)
        _backdate(flat, days=30)
        _backdate(nested, days=30)
        _backdate(loose, days=30)
        _backdate(review, days=30)
        _backdate(result, days=30)
        _backdate(telemetry, days=30)
        _backdate(verdict_beside, days=30)
        _backdate(verdict, days=30)
        _backdate(paused_media, days=30)
        _backdate(probe, hours=48)
        _backdate(ui_old, hours=48)
        _backdate(done / "ui-verify", hours=5)

        policy = PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[scan],
            max_age_days=7,
            max_total_mb=80 / (1024 * 1024),
            tmp_max_age_hours=24,
            keep_verdicts=True,
            dry_run=True,
        )
        planned = plan_prune(policy)
        self.assertTrue(planned.ok, planned.errors)
        self.assertEqual(planned.summary, "prune plan")
        self.assertTrue(planned.dry_run)
        self.assertEqual(planned.deleted_count, 0)
        self.assertEqual(planned.skipped_active_runs, ["run-paused", "run-running"])
        self.assertTrue(ancient.is_file())
        self.assertFalse((art / "pruned.json").read_text(encoding="utf-8").startswith('{\n  "schema_version"'))
        self.assertEqual((art / "pruned.json").read_bytes(), note_seed.read_bytes())

        preview = run_prune(policy, apply=False)
        self.assertEqual(preview.summary, "prune dry-run")
        self.assertTrue(preview.dry_run)
        self.assertEqual(preview.deleted_count, 0)
        self.assertTrue(ancient.is_file())
        self.assertTrue(probe.is_dir())

        applied = run_prune(policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertFalse(applied.dry_run)
        self.assertEqual(applied.summary, "prune apply")
        self.assertEqual(applied.skipped_active_runs, ["run-paused", "run-running"])
        media = [(Path(item.path).name, item.reason) for item in applied.items if item.kind == "media"]
        self.assertEqual(media, [
            ("movie.webm", "age_expired"),
            ("ancient.mp4", "age_expired"),
            ("mid.mp4", "size_budget"),
            ("young.mp4", "size_budget"),
        ])
        scratch_items = [item for item in applied.items if item.kind == "ui_scratch"]
        self.assertEqual([item.run_id for item in scratch_items], ["run-done"])
        self.assertEqual(scratch_items[0].reason, "ui_scratch")
        self.assertEqual(scratch_items[0].size_bytes, len(b"scratch-bytes") + len(b"xyz"))
        self.assertGreater(applied.deleted_count, 0)
        self.assertGreater(applied.reclaimed_bytes, 0)

        self.assertFalse(scratch.exists())
        self.assertFalse((done / "ui-verify").exists())
        self.assertFalse(ancient.exists())
        self.assertFalse(mid.exists())
        self.assertFalse(young.exists())
        self.assertFalse(flat.exists())
        self.assertTrue(newest.is_file())
        self.assertTrue(nested.is_file())
        self.assertTrue(loose.is_file())
        self.assertEqual((done / "run.json").read_bytes(), run_json)
        for path, payload in protected_bytes.items():
            self.assertEqual(path.read_bytes(), payload, path.name)
        note = json.loads((art / "pruned.json").read_text(encoding="utf-8"))
        self.assertEqual(note["pruned"][:4], ["earlier.mp4", "ancient.mp4", "mid.mp4", "young.mp4"])
        self.assertNotEqual(note["timestamp"], "2000-01-01T00:00:00Z")
        flat_note = json.loads((done / "artifacts" / "flat" / "pruned.json").read_text(encoding="utf-8"))
        self.assertEqual(flat_note["pruned"], ["movie.webm"])
        self.assertTrue(manifest.is_file())

        self.assertTrue(running_scratch.is_file())
        self.assertTrue(running_media.is_file())
        self.assertTrue(paused_scratch.is_file())
        self.assertTrue(paused_media.is_file())
        self.assertTrue(live.is_dir())
        self.assertTrue(paused_work.is_dir())
        self.assertFalse(probe.exists())
        self.assertFalse(ui_old.exists())
        self.assertTrue(ui_fresh.is_dir())
        self.assertTrue(unrelated.is_file())
        self.assertTrue(link.is_symlink())
        self.assertEqual(secret.read_bytes(), b"secret")
        self.assertTrue(any("symlink" in err and "hflow-link" in err for err in applied.errors))

    def test_size_budget_is_global_and_keeps_an_exact_fit(self) -> None:
        runs = self.root / "runs"
        older = _write(runs / "run-older" / "artifacts" / "art" / "files" / "older.mp4", b"m" * 40)
        newer = _write(runs / "run-newer" / "artifacts" / "art" / "clip.mp4", b"n" * 40)
        _backdate(older, days=3)
        _backdate(newer, days=1)
        over = PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "unused"],
            include_tmp=False,
            max_age_days=7,
            max_total_mb=50 / (1024 * 1024),
        )
        report = run_prune(over, apply=True)
        self.assertEqual(
            [(Path(item.path).name, item.reason, item.run_id) for item in report.items],
            [("older.mp4", "size_budget", "run-older")],
        )
        self.assertFalse(older.exists())
        self.assertTrue(newer.is_file())
        self.assertTrue((runs / "run-older" / "artifacts" / "art" / "pruned.json").is_file())

        fit_root = self.root / "fit"
        fit = _write(fit_root / "run-fit" / "artifacts" / "art" / "files" / "fit.mp4", b"f" * 40)
        _backdate(fit, days=1)
        kept = run_prune(PrunePolicy(
            runs_dir=fit_root,
            tmp_dirs=[self.root / "unused"],
            include_tmp=False,
            max_age_days=7,
            max_total_mb=40 / (1024 * 1024),
        ), apply=True)
        self.assertEqual(kept.items, [])
        self.assertTrue(fit.is_file())

    def test_symlink_media_run_dir_and_disabled_phases(self) -> None:
        runs = self.root / "runs"
        real = self.root / "real-run"
        target = _write(real / "artifacts" / "art" / "files" / "old.mp4", b"o" * 80)
        _write(real / "ui-verify" / "pad.txt", b"pad")
        _backdate(target, days=30)
        link = runs / "run-link"
        link.parent.mkdir(parents=True)
        link.symlink_to(real, target_is_directory=True)
        files = runs / "run-done" / "artifacts" / "art" / "files"
        files.mkdir(parents=True)
        pointed = _write(self.root / "pointed.mp4", b"pointed")
        media_link = files / "alias.mp4"
        media_link.symlink_to(pointed)
        _backdate(media_link, days=30)
        kept = _write(files / "review.json", b"{}\n")

        report = run_prune(PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "unused"],
            include_tmp=False,
            max_age_days=1,
            max_total_mb=1,
        ), apply=True)
        self.assertTrue(target.is_file())
        self.assertTrue((real / "ui-verify" / "pad.txt").is_file())
        self.assertTrue(link.is_symlink())
        self.assertTrue(media_link.is_symlink())
        self.assertEqual(pointed.read_bytes(), b"pointed")
        self.assertEqual(kept.read_bytes(), b"{}\n")
        self.assertTrue(any("symlink" in err for err in report.errors))
        self.assertTrue(report.ok)

        disabled = run_prune(PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "unused"],
            include_media=False,
            include_scratch=False,
            include_tmp=False,
            max_age_days=0,
        ), apply=True)
        self.assertEqual(disabled.items, [])
        self.assertTrue((real / "ui-verify").is_dir())

    def test_awaiting_closeout_worktree_and_artifacts_survive(self) -> None:
        runs = self.root / "runs"
        runs.mkdir()
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec(
            "task", "project", "/repo", "title", "Cleanup fixture", request_id="req-wait",
        )
        ledger.create_run(spec, run_id="run-wait", base_sha="abc", resolved_mode="decompose")
        ledger.update_run_status("run-wait", "awaiting_closeout")
        scan = self.root / "scan"
        work = scan / "hflow-awaiting-work"
        _write(work / "main.txt", b"keep")
        (work / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        ledger.register_attempt(
            "run-wait", "task", "att-wait", runner="mock", work_dir=str(work), status="running",
        )
        _backdate(work, hours=72)
        scratch = _write(runs / "run-wait" / "ui-verify" / "keep.txt", b"scratch")
        media = _write(runs / "run-wait" / "artifacts" / "art" / "files" / "keep.mp4", b"m" * 40)
        _backdate(media, days=30)
        policy = PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[scan],
            max_age_days=1,
            tmp_max_age_hours=1,
            max_total_mb=1 / (1024 * 1024),
        )
        report = run_prune(policy, apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertIn("run-wait", report.skipped_active_runs)
        self.assertTrue(work.is_dir())
        self.assertTrue((work / "main.txt").is_file())
        self.assertTrue(scratch.is_file())
        self.assertTrue(media.is_file())

    def test_awaiting_closeout_summary_workspace_is_kept(self) -> None:
        runs = self.root / "runs"
        runs.mkdir()
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec(
            "task", "project", "/repo", "title", "Cleanup fixture", request_id="req-integration",
        )
        ledger.create_run(spec, run_id="run-wait", base_sha="abc", resolved_mode="decompose")
        scan = self.root / "scan"
        shard = scan / "hflow-shard-work"
        integration = scan / "hflow-integration-work"
        orphan = scan / "hflow-orphan-work"
        for path in (shard, integration, orphan):
            _write(path / "main.txt", b"keep")
            (path / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
            _backdate(path, hours=72)
        ledger.register_attempt(
            "run-wait", "task", "att-shard", runner="mock", work_dir=str(shard), status="running",
        )
        ledger.update_run_status("run-wait", "awaiting_closeout", summary={
            "status": "awaiting_closeout",
            "work_dir": str(integration),
        })
        report = run_prune(PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[scan],
            max_age_days=1,
            tmp_max_age_hours=1,
            max_total_mb=1 / (1024 * 1024),
        ), apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertIn("run-wait", report.skipped_active_runs)
        self.assertTrue((shard / "main.txt").is_file())
        self.assertTrue((integration / "main.txt").is_file())
        self.assertTrue(orphan.is_dir())
        self.assertTrue((orphan / "main.txt").is_file())
        direct = cleanup_orphaned_tmp(
            tmp_dirs=[scan],
            max_age_hours=1,
            dry_run=True,
            active_paths={str(shard), str(integration)},
        )
        reasons = {Path(item["path"]).name: item["reason"] for item in direct["skipped"]}
        self.assertEqual(reasons.get("hflow-orphan-work"), "git_worktree")

    def test_ledger_override_is_read_without_writing_and_protects_its_runs(self) -> None:
        home = self.root / "home"
        db = self.root / "custom" / "ledger.db"
        runs = db.parent / "runs"
        ledger = Ledger(db, runs)
        live = ExecutionSpec(
            "task", "project", "/repo", "title", "Cleanup fixture", request_id="req-live",
        )
        done = ExecutionSpec(
            "task", "project", "/repo", "title", "Cleanup fixture", request_id="req-done",
        )
        ledger.create_run(live, run_id="run-live", base_sha="abc", resolved_mode="decompose")
        ledger.update_run_status("run-live", "running")
        ledger.create_run(done, run_id="run-done", base_sha="abc", resolved_mode="decompose")
        ledger.update_run_status("run-done", "done")
        scan = self.root / "scan"
        work = scan / "hflow-live-work"
        _write(work / "main.txt", b"live")
        (work / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        ledger.register_attempt(
            "run-live", "task", "att-live", runner="mock", work_dir=str(work), status="running",
        )
        _backdate(work, hours=72)
        kept = _write(runs / "run-live" / "artifacts" / "art" / "files" / "live.mp4", b"l" * 30)
        expired = _write(runs / "run-done" / "artifacts" / "art" / "files" / "old.mp4", b"o" * 30)
        _backdate(expired, days=30)
        db_before = db.read_bytes()
        wal = Path(str(db) + "-wal")
        shm = Path(str(db) + "-shm")
        wal_before = wal.read_bytes() if wal.exists() else None
        shm_before = shm.read_bytes() if shm.exists() else None
        policy = PrunePolicy(
            tmp_dirs=[scan],
            max_age_days=1,
            tmp_max_age_hours=1,
            max_total_mb=1 / (1024 * 1024),
        )
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(db)}), \
                patch("hflow.prune.hflow_home", return_value=home):
            planned = plan_prune(policy)
            self.assertFalse(home.exists())
            self.assertEqual(db.read_bytes(), db_before)
            self.assertEqual(wal.read_bytes() if wal.exists() else None, wal_before)
            self.assertEqual(shm.read_bytes() if shm.exists() else None, shm_before)
            self.assertIn("run-live", planned.skipped_active_runs)
            self.assertTrue(any(item.run_id == "run-done" and item.kind == "media" for item in planned.items))
            self.assertFalse(any(item.run_id == "run-live" for item in planned.items))
            applied = run_prune(policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertTrue(work.is_dir())
        self.assertTrue(kept.is_file())
        self.assertFalse(expired.exists())
        self.assertFalse(home.exists())

    def test_home_and_override_ledgers_and_db_file_are_kept(self) -> None:
        home = self.root / "home"
        home_db = home / "ledger.db"
        home_runs = home / "runs"
        home_ledger = Ledger(home_db, home_runs)
        spec = ExecutionSpec(
            "task", "project", "/repo", "title", "Cleanup fixture", request_id="req-home",
        )
        home_ledger.create_run(spec, run_id="run-home", base_sha="abc", resolved_mode="decompose")
        home_ledger.update_run_status("run-home", "running")
        scan = self.root / "scan"
        work = scan / "hflow-home-work"
        _write(work / "main.txt", b"live")
        (work / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
        home_ledger.register_attempt(
            "run-home", "task", "att-home", runner="mock", work_dir=str(work), status="running",
        )
        _backdate(work, hours=72)
        kept = _write(home_runs / "run-home" / "artifacts" / "art" / "files" / "live.mp4", b"l" * 30)
        _backdate(kept, days=30)

        override_db = scan / "hflow-custom.db"
        override_runs = scan / "runs"
        override = Ledger(override_db, override_runs)
        override.create_run(spec, run_id="run-home", base_sha="abc", resolved_mode="decompose")
        override.update_run_status("run-home", "completed")
        old = ExecutionSpec(
            "task", "project", "/repo", "title", "Cleanup fixture", request_id="req-old",
        )
        override.create_run(old, run_id="run-old", base_sha="abc", resolved_mode="decompose")
        override.update_run_status("run-old", "completed")
        expired = _write(override_runs / "run-old" / "artifacts" / "art" / "files" / "old.mp4", b"o" * 30)
        _backdate(expired, days=30)
        orphan = scan / "hflow-orphan-tmp"
        _write(orphan / "note.txt", b"drop")
        _backdate(orphan, hours=72)
        for path in (override_db, Path(str(override_db) + "-wal"), Path(str(override_db) + "-shm")):
            if path.exists():
                _backdate(path, hours=72)
        home_before = home_db.read_bytes()
        override_before = override_db.read_bytes()

        policy = PrunePolicy(
            tmp_dirs=[scan],
            max_age_days=1,
            tmp_max_age_hours=1,
            max_total_mb=1 / (1024 * 1024),
        )
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(override_db)}), \
                patch("hflow.prune.hflow_home", return_value=home):
            report = run_prune(policy, apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertIn("run-home", report.skipped_active_runs)
        self.assertTrue(kept.is_file())
        self.assertTrue((work / "main.txt").is_file())
        self.assertTrue(override_db.is_file())
        self.assertFalse(orphan.exists())
        self.assertFalse(expired.exists())
        self.assertEqual(home_db.read_bytes(), home_before)
        self.assertEqual(override_db.read_bytes(), override_before)

    def test_live_pid_lock_protects_completed_run_ui_verify_scratch(self) -> None:
        runs = self.root / "runs"
        db = self.root / "ledger.db"
        ledger = Ledger(db, runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc", request_id="req-live-lock")
        ledger.create_run(spec, run_id="run-done", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-done", "completed")
        scratch = runs / "run-done" / "ui-verify" / "uiv-live"
        _write(scratch / "recording.mp4", b"m" * 64)
        _write(scratch / ".active.pid", f"{os.getpid()}\n".encode("utf-8"))

        policy = PrunePolicy(runs_dir=runs, include_tmp=False, include_media=False, include_scratch=True)
        report = run_prune(policy, ledger=ledger, apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertTrue((scratch / "recording.mp4").is_file())
        self.assertEqual(report.deleted_count, 0)

        direct = cleanup_run_ui_scratch(runs / "run-done", dry_run=False)
        self.assertTrue((scratch / "recording.mp4").is_file())
        self.assertTrue(any("skip active ui-verify" in err for err in direct["errors"]))

        # TOCTOU: queued ui_scratch that acquires a live lock before apply is also skipped
        from hflow.prune import PruneItem, _apply_run_items
        queued = [PruneItem(kind="ui_scratch", path=str(runs / "run-done" / "ui-verify"), size_bytes=64, age_secs=100.0, reason="ui_scratch", run_id="run-done")]
        deleted, _reclaimed, apply_errors = _apply_run_items(queued)
        self.assertEqual(deleted, 0)
        self.assertTrue((scratch / "recording.mp4").is_file())
        self.assertTrue(any("skip active ui-verify" in err for err in apply_errors))

        # Symlinked runs/ parent directory must be refused by cleanup_run_ui_scratch
        real_runs = self.root / "real-runs"
        keep_file = _write(real_runs / "run-x" / "ui-verify" / "keep.mp4", b"k" * 16)
        link_runs = self.root / "link-runs"
        link_runs.symlink_to(real_runs)
        sym_res = cleanup_run_ui_scratch(link_runs / "run-x", dry_run=False)
        self.assertTrue(keep_file.is_file())
        self.assertTrue(any("skip symlink" in err for err in sym_res["errors"]))

    def test_dual_ledger_same_active_run_protects_work_dirs_from_both_ledgers(self) -> None:
        home = self.root / "dual-home"
        home_runs = home / "runs"
        home_db = home / "ledger.db"
        scan = self.root / "dual-scan"
        work_a = scan / "hflow-work-a"
        work_b = scan / "hflow-work-b"
        for wd in (work_a, work_b):
            _write(wd / "f.txt", b"ok")
            (wd / ".git").write_text("gitdir: ../repo.git\n", encoding="utf-8")
            _backdate(wd, hours=72)

        spec = ExecutionSpec("task", "project", "/repo", "title", "desc", request_id="req-dual-wd")
        l1 = Ledger(home_db, home_runs)
        l1.create_run(spec, run_id="run-shared", base_sha="abc", resolved_mode="decompose")
        l1.update_run_status("run-shared", "awaiting_closeout", summary={"work_dir": str(work_a)})

        override_db = scan / "override.db"
        l2 = Ledger(override_db, scan / "runs")
        l2.create_run(spec, run_id="run-shared", base_sha="abc", resolved_mode="decompose")
        l2.update_run_status("run-shared", "awaiting_closeout", summary={"work_dir": str(work_b)})

        policy = PrunePolicy(tmp_dirs=[scan], tmp_max_age_hours=1, include_media=False, include_scratch=False)
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(override_db)}), \
                patch("hflow.prune.hflow_home", return_value=home):
            report = run_prune(policy, apply=True)
        self.assertTrue(report.ok, report.errors)
        self.assertTrue((work_a / "f.txt").is_file())
        self.assertTrue((work_b / "f.txt").is_file())

    def test_prune_reaps_orphan_terminals_and_protects_live_and_foreign_terminals(self) -> None:
        home = self.root / "term-home"
        runs_dir = home / "runs"
        db_path = home / "ledger.db"
        ledger = Ledger(db_path, runs_dir)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")

        # 1. Truly active run (live coordinator.pid) -> protected
        ledger.create_run(spec, run_id="run-live", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-live", "running")
        ledger.register_attempt("run-live", "t1", "att-live", runner="codex", host="local", work_dir="/repo", terminal_id="t-live", status="running")
        _write(runs_dir / "run-live" / "coordinator.pid", json.dumps({"pid": os.getpid(), "run_id": "run-live"}).encode("utf-8"))

        # 2. Crashed run (SIGKILL'd coordinator: dead PID) -> orphan terminal must be reaped
        ledger.create_run(spec, run_id="run-crashed", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-crashed", "running")
        ledger.register_attempt("run-crashed", "t1", "att-crashed", runner="codex", host="local", work_dir="/repo", terminal_id="t-crashed", status="running")
        _write(runs_dir / "run-crashed" / "coordinator.pid", json.dumps({"pid": 999999, "run_id": "run-crashed"}).encode("utf-8"))

        # 3. Finished / awaiting_closeout run with lingering worker -> orphan terminal must be reaped
        ledger.create_run(spec, run_id="run-done", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-done", "awaiting_closeout")
        ledger.register_attempt("run-done", "t1", "att-done", runner="codex", host="local", work_dir="/repo", terminal_id="t-done", status="completed")

        live_terminals = [
            {"address": "t-live", "name": "hf-1-live", "state": "live", "command": "env HFLOW_WORKER=1 HFLOW_RUN_ID=run-live codex"},
            {"address": "t-crashed", "name": "hf-2-crashed", "state": "live", "command": "env HFLOW_WORKER=1 HFLOW_RUN_ID=run-crashed codex"},
            {"address": "t-done", "name": "hf-3-done", "state": "live", "command": "env HFLOW_WORKER=1 HFLOW_RUN_ID=run-done codex"},
            {"address": "t-foreign", "name": "hf-4-other", "state": "live", "command": "env HFLOW_WORKER=1 HFLOW_RUN_ID=run-other-space codex"},
            {"address": "t-shell", "name": "zsh", "state": "live", "command": "zsh"},
            {"address": "t-caller", "name": "hf-caller", "state": "live", "command": "env HFLOW_WORKER=1 HFLOW_RUN_ID=run-done codex"},
        ]
        closed: list[str] = []
        policy = PrunePolicy(
            runs_dir=runs_dir,
            tmp_dirs=[self.root / "empty-tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=True,
        )
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller", "HFLOW_LEDGER_DB": str(db_path)}), \
                patch("hflow.prune.hflow_home", return_value=home):
            planned = plan_prune(policy, list_terminals_fn=lambda: live_terminals)
            planned_tids = sorted(i.path for i in planned.items if i.kind == "orphan_terminal")
            self.assertEqual(planned_tids, ["t-crashed", "t-done"])
            self.assertEqual(closed, [])
            self.assertIn("run-live", planned.skipped_active_runs)
            self.assertNotIn("run-crashed", planned.skipped_active_runs)

            applied = run_prune(
                policy,
                apply=True,
                list_terminals_fn=lambda: live_terminals,
                close_terminal_fn=lambda tid: closed.append(tid) or True,
            )
            self.assertTrue(applied.ok, applied.errors)
            self.assertEqual(sorted(closed), ["t-crashed", "t-done"])
            self.assertEqual(applied.deleted_count, 2)

    def test_stale_judging_threshold_is_max_of_floor_and_triple_timeout(self) -> None:
        with patch("hflow.prune.delivery_config", return_value={"judge_timeout_secs": 300}):
            self.assertEqual(stale_judging_max_age_secs(), 900)
        with patch("hflow.prune.delivery_config", return_value={"judge_timeout_secs": 400}):
            self.assertEqual(stale_judging_max_age_secs(), 1200)
        with patch("hflow.prune.delivery_config", side_effect=OSError("unavailable")):
            self.assertEqual(stale_judging_max_age_secs(), 900)

    def test_dry_run_detects_stale_judging_deliveries_without_mutating(self) -> None:
        runs = self.root / "runs"
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc", request_id="req-stale")
        ledger.create_run(spec, run_id="run-stale", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-stale", "completed")
        verdict = AuditVerdict(
            True, True, "mock", "kept", run_id="run-stale", verdict_id="vrd-keep",
        )
        verdict_path = ledger.save_verdict(verdict)
        verdict_bytes = verdict_path.read_bytes()
        embedded = {"verdict_id": "vrd-keep", "decision": "pass"}
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-stale",
            run_id="run-stale",
            repo_path="/repo/stale",
            status="judging",
            verdict=embedded,
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-fresh",
            run_id="run-stale",
            repo_path="/repo/fresh",
            status="judging",
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-delivered",
            run_id="run-stale",
            repo_path="/repo/delivered",
            status="delivered",
            ok=True,
            verdict=embedded,
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-broken",
            run_id="run-stale",
            repo_path="/repo/broken",
            status="judging",
        ))
        _set_delivery_updated_at(ledger, "dlv-stale", _iso_ago(48 * 3600))
        _set_delivery_updated_at(ledger, "dlv-delivered", _iso_ago(48 * 3600))
        _set_delivery_updated_at(ledger, "dlv-broken", "not-a-timestamp")
        before = _delivery_snapshot(ledger)
        policy = PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "empty-tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
        )
        planned = plan_prune(policy, ledger=ledger)
        preview = run_prune(policy, ledger=ledger, apply=False)
        self.assertEqual(_delivery_snapshot(ledger), before)
        self.assertEqual(verdict_path.read_bytes(), verdict_bytes)
        self.assertEqual(ledger.get_verdict("vrd-keep").verdict_id, "vrd-keep")
        for report in (planned, preview):
            self.assertTrue(report.ok, report.errors)
            self.assertEqual(report.reaped_delivery_ids, [])
            found = {row["delivery_id"] for row in report.stale_deliveries}
            self.assertEqual(found, {"dlv-stale", "dlv-broken"})
            stale = next(row for row in report.stale_deliveries if row["delivery_id"] == "dlv-stale")
            self.assertEqual(stale["run_id"], "run-stale")
            self.assertEqual(stale["repo_path"], "/repo/stale")
            self.assertGreaterEqual(stale["age_secs"], 900)
            self.assertIn("dlv-stale", format_prune_report(report))
            self.assertIn("stale judging deliveries:", format_prune_report(report))
            self.assertNotIn("reaped deliveries:", format_prune_report(report))
            payload = report.to_dict()
            self.assertEqual(payload["stale_deliveries"], report.stale_deliveries)
            self.assertEqual(payload["reaped_delivery_ids"], [])
            self.assertIn("items", payload)
            self.assertIn("skipped_active_runs", payload)
        self.assertEqual(preview.summary, "prune dry-run")
        self.assertEqual(planned.summary, "prune plan")
        empty = run_prune(PrunePolicy(
            runs_dir=self.root / "empty-home" / "runs",
            tmp_dirs=[self.root / "empty-home" / "tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
        ), apply=False)
        self.assertEqual(empty.stale_deliveries, [])
        self.assertEqual(empty.reaped_delivery_ids, [])
        self.assertNotIn("stale judging", format_prune_report(empty))
        self.assertEqual(empty.summary, "prune dry-run")

    def test_apply_reaps_stale_judging_and_leaves_fresh_and_delivered(self) -> None:
        runs = self.root / "runs"
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc", request_id="req-reap")
        ledger.create_run(spec, run_id="run-reap", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-reap", "completed")
        verdict_path = ledger.save_verdict(AuditVerdict(
            True, True, "mock", "kept", run_id="run-reap", verdict_id="vrd-reap",
        ))
        verdict_bytes = verdict_path.read_bytes()
        embedded = {"verdict_id": "vrd-reap", "decision": "pass", "summary": "keep me"}
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-stale",
            run_id="run-reap",
            repo_path="/repo/stale",
            status="judging",
            verdict=embedded,
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-fresh",
            run_id="run-reap",
            repo_path="/repo/fresh",
            status="judging",
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-delivered",
            run_id="run-reap",
            repo_path="/repo/delivered",
            status="delivered",
            ok=True,
            verdict=embedded,
        ))
        _set_delivery_updated_at(ledger, "dlv-stale", _iso_ago(48 * 3600))
        _set_delivery_updated_at(ledger, "dlv-delivered", _iso_ago(48 * 3600))
        fresh_before = ledger.get_delivery("dlv-fresh")
        delivered_before = ledger.get_delivery("dlv-delivered")
        policy = PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "empty-tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
            keep_verdicts=False,
        )
        applied = run_prune(policy, ledger=ledger, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertEqual(applied.summary, "prune apply")
        self.assertEqual(applied.reaped_delivery_ids, ["dlv-stale"])
        self.assertEqual(
            [row["delivery_id"] for row in applied.stale_deliveries],
            ["dlv-stale"],
        )
        text = format_prune_report(applied)
        self.assertIn("stale judging deliveries: 1", text)
        self.assertIn("dlv-stale", text)
        self.assertIn("reaped deliveries: dlv-stale", text)
        stale = ledger.get_delivery("dlv-stale")
        self.assertEqual(stale["status"], "failed")
        self.assertEqual(stale["verdict"], embedded)
        self.assertFalse(stale["ok"])
        self.assertTrue(any(
            entry.get("step") == "reap_stale_judging" for entry in stale["step_logs"]
        ))
        self.assertEqual(ledger.get_delivery("dlv-fresh"), fresh_before)
        self.assertEqual(ledger.get_delivery("dlv-delivered")["status"], "delivered")
        self.assertEqual(ledger.get_delivery("dlv-delivered")["verdict"], delivered_before["verdict"])
        self.assertEqual(len(_delivery_snapshot(ledger)), 3)
        self.assertEqual(verdict_path.read_bytes(), verdict_bytes)
        self.assertEqual(ledger.get_verdict("vrd-reap").summary, "kept")
        connection = sqlite3.connect(ledger.db_path)
        try:
            count = connection.execute("SELECT COUNT(*) FROM verdicts").fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(count, 1)

    def test_apply_uses_triple_judge_timeout_when_it_exceeds_the_floor(self) -> None:
        runs = self.root / "runs"
        ledger = Ledger(self.root / "ledger.db", runs)
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-mid",
            run_id="run-mid",
            repo_path="/repo/mid",
            status="judging",
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-old",
            run_id="run-old",
            repo_path="/repo/old",
            status="judging",
        ))
        _set_delivery_updated_at(ledger, "dlv-mid", _iso_ago(1000))
        _set_delivery_updated_at(ledger, "dlv-old", _iso_ago(1500))
        policy = PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "empty-tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
        )
        with patch("hflow.prune.delivery_config", return_value={"judge_timeout_secs": 400}):
            preview = run_prune(policy, ledger=ledger, apply=False)
            self.assertEqual(
                [row["delivery_id"] for row in preview.stale_deliveries],
                ["dlv-old"],
            )
            self.assertEqual(ledger.get_delivery("dlv-mid")["status"], "judging")
            self.assertEqual(ledger.get_delivery("dlv-old")["status"], "judging")
            applied = run_prune(policy, ledger=ledger, apply=True)
        self.assertEqual(applied.reaped_delivery_ids, ["dlv-old"])
        self.assertEqual(ledger.get_delivery("dlv-mid")["status"], "judging")
        self.assertEqual(ledger.get_delivery("dlv-old")["status"], "failed")

    def test_disk_ledger_dry_run_is_read_only_and_apply_reaps(self) -> None:
        home = self.root / "home"
        db = home / "ledger.db"
        runs = home / "runs"
        ledger = Ledger(db, runs)
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-disk",
            run_id="run-disk",
            repo_path="/repo/disk",
            status="judging",
            verdict={"verdict_id": "vrd-disk"},
        ))
        ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-disk-fresh",
            run_id="run-disk",
            repo_path="/repo/disk-fresh",
            status="judging",
        ))
        _set_delivery_updated_at(ledger, "dlv-disk", _iso_ago(48 * 3600))
        before = _delivery_snapshot(ledger)
        db_before = db.read_bytes()
        wal = Path(str(db) + "-wal")
        shm = Path(str(db) + "-shm")
        wal_before = wal.read_bytes() if wal.exists() else None
        shm_before = shm.read_bytes() if shm.exists() else None
        policy = PrunePolicy(
            tmp_dirs=[self.root / "empty-tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
        )
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(db), "HFLOW_HOME": str(home)}), \
                patch("hflow.prune.hflow_home", return_value=home):
            planned = plan_prune(policy)
            self.assertEqual(db.read_bytes(), db_before)
            self.assertEqual(wal.read_bytes() if wal.exists() else None, wal_before)
            self.assertEqual(shm.read_bytes() if shm.exists() else None, shm_before)
            self.assertEqual(_delivery_snapshot(ledger), before)
            self.assertEqual(
                [row["delivery_id"] for row in planned.stale_deliveries],
                ["dlv-disk"],
            )
            self.assertEqual(planned.reaped_delivery_ids, [])
            applied = run_prune(policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertEqual(applied.reaped_delivery_ids, ["dlv-disk"])
        self.assertEqual(ledger.get_delivery("dlv-disk")["status"], "failed")
        self.assertEqual(ledger.get_delivery("dlv-disk")["verdict"], {"verdict_id": "vrd-disk"})
        self.assertEqual(ledger.get_delivery("dlv-disk-fresh")["status"], "judging")
        self.assertEqual(len(_delivery_snapshot(ledger)), 2)

    def test_finished_terminal_policy_and_hc_helpers(self) -> None:
        policy = PrunePolicy()
        self.assertTrue(policy.include_finished_terminals)
        self.assertFalse(policy.include_all_finished_terminals)
        data = policy.to_dict()
        self.assertTrue(data["include_finished_terminals"])
        self.assertFalse(data["include_all_finished_terminals"])
        for fn in (plan_prune, run_prune, _collect):
            params = inspect.signature(fn).parameters
            self.assertIn("list_all_terminals_fn", params)
            self.assertIn("rm_terminal_fn", params)
            self.assertIsNone(params["list_all_terminals_fn"].default)
            self.assertIsNone(params["rm_terminal_fn"].default)

        self._stop_hc_patches()
        try:
            state = self.root / "xdg" / "herdr-core" / "default"
            state.mkdir(parents=True)
            inventory = {
                "terminals": {
                    "1": {"address": "t-1", "state": "finished", "name": "hf-1"},
                }
            }
            (state / "terminals.json").write_text(json.dumps(inventory), encoding="utf-8")
            with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-self", "XDG_STATE_HOME": str(self.root / "xdg"), "HC_SESSION": "default"}):
                with patch("hflow.prune.subprocess.run") as run:
                    listed = _default_list_all_terminals()
                    run.assert_not_called()
                self.assertEqual(listed, [{"address": "t-1", "state": "finished", "name": "hf-1", "id": "t-1"}])
                self.assertFalse((state / "start.lock").exists())

                missing = self.root / "empty-state"
                with patch.dict(os.environ, {"XDG_STATE_HOME": str(missing), "HC_SESSION": "default"}):
                    self.assertEqual(_default_list_all_terminals(), [])

                (state / "terminals.json").write_text("{", encoding="utf-8")
                with self.assertRaises(ValueError):
                    _default_list_all_terminals()
                link = state / "linked.json"
                link.symlink_to(state / "terminals.json")
                (state / "terminals.json").unlink()
                (state / "terminals.json").symlink_to(link)
                with self.assertRaises(OSError):
                    _default_list_all_terminals()

                calls: list[tuple[list, dict]] = []

                def fake_run(args, **kwargs):
                    calls.append((list(args), kwargs))
                    return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

                with patch("hflow.prune.subprocess.run", side_effect=fake_run):
                    self.assertTrue(_default_rm_terminal("t-1"))
                self.assertEqual(calls[0][0][1:], ["rm", "t-1"])
                self.assertEqual(calls[0][1]["timeout"], 5)
                self.assertIs(calls[0][1]["stdin"], subprocess.DEVNULL)
                with patch("hflow.prune.subprocess.run", side_effect=OSError("missing")):
                    self.assertFalse(_default_rm_terminal("t-1"))
                with patch("hflow.prune.subprocess.run", side_effect=subprocess.TimeoutExpired("hc", 5)):
                    self.assertFalse(_default_rm_terminal("t-1"))
                with patch("hflow.prune.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 2, stdout="", stderr="Error: terminal not found",
                )):
                    self.assertTrue(_default_rm_terminal("t-missing"))
                with patch("hflow.prune.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 2, stdout="no such terminal", stderr="",
                )):
                    self.assertTrue(_default_rm_terminal("t-gone"))
                with patch("hflow.prune.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 2, stdout="", stderr="IPC socket not found",
                )):
                    self.assertFalse(_default_rm_terminal("t-socket"))
                with patch("hflow.prune.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 2, stdout="", stderr="hc daemon socket unreachable",
                )):
                    self.assertFalse(_default_rm_terminal("t-daemon"))
                with patch("hflow.prune.subprocess.run", return_value=subprocess.CompletedProcess(
                    [], 2, stdout="", stderr="permission denied",
                )):
                    self.assertFalse(_default_rm_terminal("t-denied"))
                with patch("hflow.prune.subprocess.run") as run:
                    self.assertFalse(_default_rm_terminal(""))
                    self.assertFalse(_default_rm_terminal("t-self"))
                    run.assert_not_called()
        finally:
            self._hc_live_patch.start()
            self._hc_list_patch.start()
            self._hc_rm_patch.start()

    def test_scan_finished_terminals_selects_only_safe_targets(self) -> None:
        now = 1_800_000_000.0

        class LedgerView:
            def list_runs(self, limit=None):
                return [
                    {"run_id": "run-live", "status": "running"},
                    {"run_id": "run-old", "status": "completed"},
                ]

            def list_attempts(self, run_id):
                if run_id == "run-live":
                    return [
                        {"host": "local", "terminal_id": "t-ledger-live"},
                        {"terminal_id": "t-blank-host"},
                        {"host": "remote", "terminal_id": "t-remote"},
                        "skip-me",
                    ]
                if run_id == "run-old":
                    return [
                        {"host": "local", "terminal_id": "t-ledger-old"},
                        {"host": "remote", "terminal_id": "t-remote-old"},
                    ]
                raise RuntimeError(f"attempts failed: {run_id}")

        class NoLimit:
            def list_runs(self):
                return []

            def list_attempts(self, run_id):
                return []

        terminals = [
            _term("t-age", finished_ms=int((now - 12.5) * 1000)),
            _term("t-age", name="hf-age-dup"),
            {"id": "t-str", "name": "hf-str", "state": "Finished", "finished_ms": str(int((now - 2) * 1000))},
            _term("t-bad", finished_ms="nope"),
            _term("t-future", finished_ms=(now + 30) * 1000),
            _term("t-bool", finished_ms=True),
            _term("t-zero", finished_ms=0),
            _term("t-live", state="live"),
            _term("t-exited", state="exited"),
            _term("t-both", state="live"),
            _term("t-both", name="hf-both"),
            {"address": "t-dup", "id": "alias-dup", "name": "hf-dup", "state": "finished"},
            {"id": "alias-dup", "name": "hf-dup-2", "state": "finished"},
            _term("t-active", command="env HFLOW_RUN_ID=run-live codex"),
            _term("t-argv", argv=["sh", "-c", "HFLOW_RUN_ID=run-live", "true"]),
            _term("t-ledger-live"),
            _term("t-blank-host"),
            _term("t-ledger-old", command="HFLOW_RUN_ID=run-cmd echo"),
            _term("t-remote"),
            _term("t-remote-old"),
            {"address": "vps/t-ledger-live", "name": "hf-qualified-live", "state": "finished"},
            {"address": "vps/t-unknown", "name": "hf-qualified-unknown", "state": "finished"},
            {"address": "vps/t-remote-old", "name": "hf-qualified-old", "state": "finished"},
            _term("t-caller", name="hf-caller"),
            {"address": "t-caller", "id": "t-caller-alias", "name": "hf-alias", "state": "finished"},
            _term("t-caller-alias", name="hf-alias-2"),
            _term("t-shell", name="zsh", command="zsh"),
            _term("t-notes", name="notes", command="HFLOW_RUN_ID=run-old vim"),
            _term("t-active-shell", name="zsh", command="HFLOW_RUN_ID=run-live zsh"),
            "not-a-dict",
        ]
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}):
            items, errors = _scan_finished_terminals(
                LedgerView(),
                {"run-live"},
                list_all_terminals_fn=lambda: terminals,
                now=now,
            )
        self.assertEqual(errors, [])
        by_id = {item.path: item for item in items}
        self.assertEqual(
            sorted(by_id),
            [
                "t-age", "t-bad", "t-bool", "t-both", "t-dup", "t-future",
                "t-ledger-old", "t-remote-old", "t-str", "t-zero", "vps/t-remote-old",
            ],
        )
        self.assertEqual(len(items), len(by_id))
        self.assertAlmostEqual(by_id["t-age"].age_secs, 12.5, places=3)
        self.assertAlmostEqual(by_id["t-str"].age_secs, 2.0, places=3)
        self.assertEqual(by_id["t-bad"].age_secs, 0.0)
        self.assertEqual(by_id["t-future"].age_secs, 0.0)
        self.assertEqual(by_id["t-bool"].age_secs, 0.0)
        self.assertAlmostEqual(by_id["t-zero"].age_secs, now, places=3)
        self.assertEqual(by_id["t-ledger-old"].run_id, "run-cmd")
        self.assertEqual(by_id["t-ledger-old"].reason, "finished_hf_terminal")
        self.assertNotIn("t-remote", by_id)
        self.assertNotIn("vps/t-ledger-live", by_id)
        self.assertNotIn("vps/t-unknown", by_id)
        self.assertEqual(by_id["t-remote-old"].run_id, "run-old")
        self.assertEqual(by_id["vps/t-remote-old"].run_id, "run-old")
        self.assertEqual(by_id["t-age"].kind, "finished_terminal")
        self.assertEqual(by_id["t-age"].size_bytes, 0)
        self.assertNotIn("t-shell", by_id)
        self.assertNotIn("t-notes", by_id)
        self.assertNotIn("t-caller-alias", by_id)

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}):
            all_items, all_errors = _scan_finished_terminals(
                LedgerView(),
                {"run-live"},
                include_all=True,
                list_all_terminals_fn=lambda: terminals,
                now=now,
            )
        self.assertEqual(all_errors, [])
        all_by_id = {item.path: item for item in all_items}
        self.assertEqual(all_by_id["t-shell"].reason, "finished_terminal")
        self.assertEqual(all_by_id["t-shell"].run_id, "")
        self.assertEqual(all_by_id["t-notes"].reason, "finished_terminal")
        self.assertEqual(all_by_id["t-notes"].run_id, "run-old")
        self.assertNotIn("t-active-shell", all_by_id)
        self.assertNotIn("t-active", all_by_id)
        self.assertNotIn("vps/t-ledger-live", all_by_id)
        self.assertNotIn("vps/t-unknown", all_by_id)
        self.assertNotIn("t-remote", all_by_id)
        self.assertEqual(all_by_id["t-age"].reason, "finished_hf_terminal")

        called: list[int] = []

        class Boom:
            def list_runs(self, limit=None):
                raise RuntimeError("db down")

        blocked, blocked_errors = _scan_finished_terminals(
            Boom(),
            set(),
            list_all_terminals_fn=lambda: called.append(1) or terminals,
        )
        self.assertEqual(blocked, [])
        self.assertEqual(called, [])
        self.assertTrue(any("list_runs failed" in err for err in blocked_errors))

        def explode():
            raise RuntimeError("hc down")

        failed, fail_errors = _scan_finished_terminals(None, set(), list_all_terminals_fn=explode)
        self.assertEqual(failed, [])
        self.assertTrue(any("list terminals failed" in err for err in fail_errors))

        empty, empty_errors = _scan_finished_terminals(
            NoLimit(), set(), list_all_terminals_fn=lambda: None, now=now,
        )
        self.assertEqual(empty, [])
        self.assertEqual(empty_errors, [])

    def test_prune_finished_terminals_plans_and_removes_with_hc_rm(self) -> None:
        home = self.root / "fin-home"
        runs = home / "runs"
        ledger = Ledger(home / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")

        ledger.create_run(spec, run_id="run-live", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-live", "running")
        ledger.register_attempt(
            "run-live", "t1", "att-live", runner="codex", host="local",
            work_dir="/repo", terminal_id="t-live-fin", status="running",
        )
        _write(runs / "run-live" / "coordinator.pid", json.dumps({"pid": os.getpid(), "run_id": "run-live"}).encode())

        ledger.create_run(spec, run_id="run-paused", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-paused", "paused")

        ledger.create_run(spec, run_id="run-wait", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-wait", "awaiting_closeout")

        ledger.create_run(spec, run_id="run-done", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-done", "completed")
        ledger.register_attempt(
            "run-done", "t1", "att-done", runner="codex", host="local",
            work_dir="/repo", terminal_id="t-done-ledger", status="completed",
        )

        ledger.create_run(spec, run_id="run-crashed", base_sha="a", resolved_mode="decompose")
        ledger.update_run_status("run-crashed", "running")
        _write(
            runs / "run-crashed" / "coordinator.pid",
            json.dumps({"pid": 999999, "run_id": "run-crashed"}).encode(),
        )

        age_ms = int((time.time() - 30) * 1000)
        terminals = [
            _term("t-live-fin", command="HFLOW_RUN_ID=run-live codex"),
            _term("t-paused", argv=["HFLOW_RUN_ID=run-paused"]),
            _term("t-wait", command="HFLOW_RUN_ID=run-wait codex"),
            _term("t-done", command="HFLOW_RUN_ID=run-done codex", finished_ms=age_ms),
            _term("t-done-ledger"),
            _term("t-crashed", command="HFLOW_RUN_ID=run-crashed codex"),
            _term("t-missing", command="HFLOW_RUN_ID=run-missing codex"),
            _term("t-anon"),
            _term("t-dup"),
            {"id": "t-dup", "name": "hf-dup", "state": "finished"},
            _term("t-shell", name="zsh", command="zsh"),
            _term("t-live-state", state="live", command="HFLOW_RUN_ID=run-done codex"),
            _term("t-caller", command="HFLOW_RUN_ID=run-done codex"),
        ]
        removed: list[str] = []
        closed: list[str] = []

        def rm(tid: str) -> bool:
            removed.append(tid)
            return True

        def close(tid: str) -> bool:
            closed.append(tid)
            return True

        def refuse_rm(tid: str) -> bool:
            raise AssertionError(tid)

        policy = _isolated_policy(home)
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller", "HFLOW_LEDGER_DB": str(home / "ledger.db")}), \
                patch("hflow.prune.hflow_home", return_value=home), \
                patch("hflow.prune._default_list_all_terminals", side_effect=AssertionError("host hc")):
            planned = plan_prune(
                policy,
                ledger=ledger,
                list_terminals_fn=lambda: terminals,
                rm_terminal_fn=refuse_rm,
            )
        self.assertTrue(planned.ok, planned.errors)
        self.assertEqual(planned.summary, "prune plan")
        self.assertTrue(planned.dry_run)
        self.assertEqual(planned.deleted_count, 0)
        self.assertEqual(removed, [])
        selected = [item for item in planned.items if item.kind == "finished_terminal"]
        self.assertEqual(
            [item.path for item in selected],
            ["t-done", "t-done-ledger", "t-crashed", "t-missing", "t-anon", "t-dup"],
        )
        done = next(item for item in selected if item.path == "t-done")
        self.assertEqual(done.reason, "finished_hf_terminal")
        self.assertEqual(done.run_id, "run-done")
        self.assertGreaterEqual(done.age_secs, 29)
        self.assertLess(done.age_secs, 35)
        self.assertEqual(done.size_bytes, 0)
        ledger_item = next(item for item in selected if item.path == "t-done-ledger")
        self.assertEqual(ledger_item.run_id, "run-done")
        anon = next(item for item in selected if item.path == "t-anon")
        self.assertEqual(anon.run_id, "")
        self.assertIn("run-live", planned.skipped_active_runs)
        self.assertIn("run-paused", planned.skipped_active_runs)
        self.assertIn("run-wait", planned.skipped_active_runs)
        self.assertNotIn("run-crashed", planned.skipped_active_runs)
        self.assertNotIn("run-done", planned.skipped_active_runs)
        text = format_prune_report(planned)
        self.assertIn("  finished_terminal  t-done  finished_hf_terminal  (run=run-done)", text)
        self.assertIn("  finished_terminal  t-anon  finished_hf_terminal", text)
        self.assertNotIn("t-anon  finished_hf_terminal  (run=", text)

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch("hflow.prune.hflow_home", return_value=home):
            preview = run_prune(
                policy, ledger=ledger, apply=False,
                list_all_terminals_fn=lambda: terminals,
                rm_terminal_fn=rm,
                close_terminal_fn=close,
            )
            self.assertEqual(removed, [])
            self.assertEqual(closed, [])
            self.assertEqual(preview.deleted_count, 0)
            self.assertEqual(preview.summary, "prune dry-run")
            self.assertTrue(preview.dry_run)

            applied = run_prune(
                policy, ledger=ledger, apply=True,
                list_all_terminals_fn=lambda: terminals,
                rm_terminal_fn=rm,
                close_terminal_fn=close,
            )
        self.assertTrue(applied.ok, applied.errors)
        self.assertEqual(applied.summary, "prune apply")
        self.assertFalse(applied.dry_run)
        self.assertEqual(removed, ["t-done", "t-done-ledger", "t-crashed", "t-missing", "t-anon", "t-dup"])
        self.assertEqual(closed, [])
        self.assertEqual(applied.deleted_count, 6)
        self.assertEqual(applied.reclaimed_bytes, 0)

        explicit = plan_prune(
            policy,
            ledger=ledger,
            list_terminals_fn=lambda: [_term("t-from-live")],
            list_all_terminals_fn=lambda: [_term("t-from-all")],
        )
        self.assertEqual(
            [item.path for item in explicit.items if item.kind == "finished_terminal"],
            ["t-from-all"],
        )

    def test_finished_terminal_flags_and_rm_errors(self) -> None:
        home = self.root / "flag-home"
        runs = home / "runs"
        ledger = Ledger(home / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        ledger.create_run(spec, run_id="run-live", base_sha="a", resolved_mode="solo")
        ledger.update_run_status("run-live", "running")
        _write(runs / "run-live" / "coordinator.pid", json.dumps({"pid": os.getpid(), "run_id": "run-live"}).encode())
        terminals = [
            _term("t-old", command="HFLOW_RUN_ID=run-old codex"),
            _term("t-live", command="HFLOW_RUN_ID=run-live codex"),
            _term("t-shell", name="zsh"),
            _term("t-caller", name="dev"),
        ]
        calls: list[int] = []

        def spy():
            calls.append(1)
            return terminals

        off = _isolated_policy(home, include_finished_terminals=False, include_all_finished_terminals=False)
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch("hflow.prune.hflow_home", return_value=home):
            skipped = plan_prune(off, ledger=ledger, list_all_terminals_fn=spy)
        self.assertEqual(calls, [])
        self.assertFalse(any(item.kind == "finished_terminal" for item in skipped.items))

        only_all = _isolated_policy(
            home, include_finished_terminals=False, include_all_finished_terminals=True,
        )
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch("hflow.prune.hflow_home", return_value=home):
            widened = plan_prune(only_all, ledger=ledger, list_all_terminals_fn=lambda: terminals)
        widened_items = {item.path: item for item in widened.items if item.kind == "finished_terminal"}
        self.assertEqual(set(widened_items), {"t-old", "t-shell"})
        self.assertEqual(widened_items["t-old"].reason, "finished_hf_terminal")
        self.assertEqual(widened_items["t-old"].run_id, "run-old")
        self.assertEqual(widened_items["t-shell"].reason, "finished_terminal")
        self.assertNotIn("t-live", widened_items)
        self.assertNotIn("t-caller", widened_items)

        calls.clear()
        removed: list[str] = []

        def rm(tid: str) -> bool:
            removed.append(tid)
            if tid == "t-bad":
                return False
            if tid == "t-boom":
                raise RuntimeError("rm exploded")
            return True

        failing = [
            _term("t-ok"),
            _term("t-bad"),
            _term("t-boom"),
        ]
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch("hflow.prune.hflow_home", return_value=home):
            applied = run_prune(
                _isolated_policy(home),
                ledger=ledger,
                apply=True,
                list_all_terminals_fn=lambda: failing,
                rm_terminal_fn=rm,
                close_terminal_fn=lambda tid: calls.append(tid) or True,
            )
        self.assertEqual(removed, ["t-ok", "t-bad", "t-boom"])
        self.assertEqual(calls, [])
        self.assertEqual(applied.deleted_count, 1)
        self.assertFalse(applied.ok)
        self.assertIn("remove finished terminal failed: t-bad", applied.errors)
        self.assertTrue(any("t-boom: rm exploded" in err for err in applied.errors))
        self.assertEqual(applied.summary, "prune apply")

    def test_failed_inventory_is_not_an_empty_plan(self) -> None:
        self._stop_hc_patches()
        try:
            state = self.root / "xdg-bad" / "herdr-core" / "default"
            state.mkdir(parents=True)
            (state / "terminals.json").write_text("{", encoding="utf-8")
            policy = _isolated_policy(self.root / "inv-home")
            with patch.dict(os.environ, {
                "XDG_STATE_HOME": str(self.root / "xdg-bad"),
                "HC_SESSION": "default",
            }), patch("hflow.prune.hflow_home", return_value=self.root / "inv-home"), \
                    patch("hflow.prune.subprocess.run", side_effect=_forbid_hc_subprocess):
                report = plan_prune(policy)
            self.assertFalse(report.ok)
            self.assertTrue(any("list terminals failed" in err for err in report.errors))
            self.assertFalse(any(item.kind == "finished_terminal" for item in report.items))
        finally:
            self._hc_live_patch.start()
            self._hc_list_patch.start()
            self._hc_rm_patch.start()

    def test_open_batch_and_ui_lock_and_foreign_ledger_keep_finished_terminals(self) -> None:
        home = self.root / "guard-home"
        runs = home / "runs"
        ledger = Ledger(home / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        ledger.create_run(spec, run_id="run-done", base_sha="a", resolved_mode="solo")
        ledger.update_run_status("run-done", "completed")
        _write(
            home / "repo-aaaaaaaa" / "batch-open" / "state.json",
            json.dumps({"closed": False, "workers": [{"name": "w", "tid": "t-batch"}]}).encode(),
        )
        _write(
            home / "repo-aaaaaaaa" / "batch-closed" / "state.json",
            json.dumps({"closed": True, "workers": [{"name": "w", "tid": "t-closed"}]}).encode(),
        )
        scratch = runs / "run-done" / "ui-verify"
        _write(scratch / ".active.pid", f"{os.getpid()}\n".encode())
        other = self.root / "other-ledger"
        foreign = Ledger(other / "ledger.db", other / "runs")
        foreign.create_run(spec, run_id="run-foreign", base_sha="a", resolved_mode="solo")
        foreign.update_run_status("run-foreign", "running")
        foreign_db = str(other / "ledger.db")
        terminals = [
            _term("t-batch"),
            _term("t-closed"),
            _term("t-locked", command="HFLOW_RUN_ID=run-done codex"),
            _term("t-foreign", command=f"HFLOW_LEDGER_DB={foreign_db} HFLOW_RUN_ID=run-foreign"),
            _term("t-free"),
        ]
        removed: list[str] = []
        policy = _isolated_policy(home, include_scratch=False)
        with patch.dict(os.environ, {"HC_TERMINAL_ID": ""}), \
                patch("hflow.prune.hflow_home", return_value=home):
            planned = plan_prune(
                policy, ledger=ledger, list_all_terminals_fn=lambda: terminals,
                rm_terminal_fn=lambda tid: removed.append(tid) or True,
            )
            self.assertEqual(removed, [])
            selected = [item.path for item in planned.items if item.kind == "finished_terminal"]
            self.assertEqual(selected, ["t-closed", "t-free"])
            self.assertIn("run-done", planned.skipped_active_runs)
            applied = run_prune(
                policy, ledger=ledger, apply=True,
                list_all_terminals_fn=lambda: terminals,
                rm_terminal_fn=lambda tid: removed.append(tid) or True,
            )
        self.assertEqual(removed, ["t-closed", "t-free"])
        self.assertTrue((scratch / ".active.pid").is_file())
        self.assertTrue(applied.ok, applied.errors)

        bad = self.root / "bad-ledger"
        bad.mkdir()
        blocked, errors = _scan_finished_terminals(
            None,
            set(),
            list_all_terminals_fn=lambda: [
                _term("t-bad", command=f"HFLOW_LEDGER_DB={bad} HFLOW_RUN_ID=run-x"),
                _term("t-ok"),
            ],
            known_db_paths=set(),
        )
        self.assertEqual([item.path for item in blocked], ["t-ok"])
        self.assertTrue(any("ledger open failed" in err for err in errors))

    def test_active_owner_wins_and_recheck_skips_a_run_that_becomes_active(self) -> None:
        class Shared:
            def list_runs(self, limit=None):
                return [
                    {"run_id": "run-old", "status": "completed"},
                    {"run_id": "run-new", "status": "running"},
                ]

            def list_attempts(self, run_id):
                return [{"host": "local" if run_id == "run-new" else "remote", "terminal_id": "t-shared"}]

        class SharedReverse(Shared):
            def list_runs(self, limit=None):
                return list(reversed(Shared.list_runs(self)))

        for view in (Shared(), SharedReverse()):
            items, errors = _scan_finished_terminals(
                view, {"run-new"}, list_all_terminals_fn=lambda: [_term("t-shared")],
            )
            self.assertEqual(errors, [])
            self.assertEqual(items, [])

        home = self.root / "recheck-home"
        runs = home / "runs"
        ledger = Ledger(home / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        ledger.create_run(spec, run_id="run-done", base_sha="a", resolved_mode="solo")
        ledger.update_run_status("run-done", "completed")
        removed: list[str] = []

        def lister() -> list[dict]:
            ledger.update_run_status("run-done", "running")
            _write(
                runs / "run-done" / "coordinator.pid",
                json.dumps({"pid": os.getpid(), "run_id": "run-done"}).encode(),
            )
            return [_term("t-done", command="HFLOW_RUN_ID=run-done codex")]

        policy = _isolated_policy(home)
        with patch("hflow.prune.hflow_home", return_value=home):
            raced = run_prune(
                policy, ledger=ledger, apply=True,
                list_all_terminals_fn=lister,
                rm_terminal_fn=lambda tid: removed.append(tid) or True,
            )
        self.assertEqual(removed, [])
        self.assertFalse(any(item.path == "t-done" for item in raced.items))
        self.assertTrue(raced.ok, raced.errors)

        ledger.update_run_status("run-done", "completed")
        from hflow import prune as prune_mod
        real_reload = prune_mod._reload_active_runs
        seen = {"n": 0}

        def reload_then_activate(*args, **kwargs):
            seen["n"] += 1
            if seen["n"] == 2:
                ledger.update_run_status("run-done", "running")
            return real_reload(*args, **kwargs)

        with patch("hflow.prune.hflow_home", return_value=home), \
                patch("hflow.prune._reload_active_runs", side_effect=reload_then_activate):
            late = run_prune(
                policy, ledger=ledger, apply=True,
                list_all_terminals_fn=lambda: [_term("t-late", command="HFLOW_RUN_ID=run-done codex")],
                rm_terminal_fn=lambda tid: removed.append(tid) or True,
            )
        self.assertEqual(removed, [])
        self.assertTrue(any(item.path == "t-late" for item in late.items))
        self.assertTrue(any("skip active finished terminal: t-late" in err for err in late.errors))
        self.assertFalse(late.ok)

    def test_sqlite_snapshot_reloads_when_a_run_becomes_active(self) -> None:
        home = self.root / "snap-home"
        runs = home / "runs"
        ledger = Ledger(home / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        ledger.create_run(spec, run_id="run-done", base_sha="a", resolved_mode="solo")
        ledger.update_run_status("run-done", "completed")
        removed: list[str] = []

        def lister() -> list[dict]:
            ledger.update_run_status("run-done", "running")
            _write(
                runs / "run-done" / "coordinator.pid",
                json.dumps({"pid": os.getpid(), "run_id": "run-done"}).encode(),
            )
            return [_term("t-done", command="HFLOW_RUN_ID=run-done codex")]

        with patch("hflow.prune.hflow_home", return_value=home):
            raced = run_prune(
                _isolated_policy(home),
                apply=True,
                list_all_terminals_fn=lister,
                rm_terminal_fn=lambda tid: removed.append(tid) or True,
            )
        self.assertEqual(removed, [])
        self.assertFalse(any(item.path == "t-done" for item in raced.items))
        self.assertTrue(raced.ok, raced.errors)

    def test_active_alias_space_path_socket_and_default_home(self) -> None:
        class AliasLedger:
            def list_runs(self, limit=None):
                return [
                    {"run_id": "run-old", "status": "completed"},
                    {"run_id": "run-live", "status": "running"},
                ]

            def list_attempts(self, run_id):
                if run_id == "run-old":
                    return [{"host": "remote", "terminal_id": "vps/t-shared"}]
                return [{"host": "local", "terminal_id": "t-shared"}]

        masked, errors = _scan_finished_terminals(
            AliasLedger(),
            {"run-live"},
            list_all_terminals_fn=lambda: [{
                "address": "vps/t-shared",
                "id": "t-shared",
                "name": "hf-shared",
                "state": "finished",
            }],
        )
        self.assertEqual(errors, [])
        self.assertEqual(masked, [])

        class StaleAttempt:
            def list_runs(self, limit=None):
                return [
                    {"run_id": "run-live", "status": "running"},
                    {"run_id": "run-old", "status": "completed"},
                ]

            def list_attempts(self, run_id):
                if run_id == "run-old":
                    return [{"terminal_id": "t-live"}]
                return []

        live, live_errors = _scan_orphan_terminals(
            StaleAttempt(),
            {"run-live"},
            list_terminals_fn=lambda: [{
                "address": "t-live",
                "name": "hf-worker",
                "state": "live",
                "argv": ["HFLOW_RUN_ID=run-live", "codex"],
            }],
        )
        self.assertEqual(live_errors, [])
        self.assertEqual(live, [])

        space = self.root / "ledger dir"
        foreign = Ledger(space / "ledger.db", space / "runs")
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        foreign.create_run(spec, run_id="run-foreign", base_sha="a", resolved_mode="solo")
        foreign.update_run_status("run-foreign", "running")
        db_path = str(space / "ledger.db")
        kept, path_errors = _scan_finished_terminals(
            None,
            set(),
            list_all_terminals_fn=lambda: [
                _term("t-space", argv=[f"HFLOW_LEDGER_DB={db_path}", "HFLOW_RUN_ID=run-foreign"]),
            ],
            known_db_paths=set(),
        )
        self.assertEqual(path_errors, [])
        self.assertEqual(kept, [])

        default_home = self.root / "default-home"
        override = self.root / "override-home"
        _write(
            default_home / "repo-aaaaaaaa" / "batch-open" / "state.json",
            json.dumps({"closed": False, "workers": [{"tid": "t-batch"}]}).encode(),
        )
        with patch("hflow.prune.hflow_home", return_value=override), \
                patch("hflow.prune._default_hflow_home", return_value=default_home):
            planned = plan_prune(
                _isolated_policy(self.root / "batch-runs"),
                list_all_terminals_fn=lambda: [_term("t-batch"), _term("t-free")],
            )
        selected = [item.path for item in planned.items if item.kind == "finished_terminal"]
        self.assertEqual(selected, ["t-free"])
        self.assertTrue(planned.ok, planned.errors)

        session_a = self.root / "xdg" / "herdr-core" / "default"
        session_b = self.root / "xdg" / "herdr-core" / "other"
        session_a.mkdir(parents=True)
        session_b.mkdir()
        (session_a / "terminals.json").write_text(
            json.dumps({"terminals": {"1": {"address": "t-a", "name": "hf-a", "state": "finished"}}}),
            encoding="utf-8",
        )
        (session_b / "terminals.json").write_text(
            json.dumps({"terminals": {"1": {"address": "t-b", "name": "hf-b", "state": "finished"}}}),
            encoding="utf-8",
        )
        (session_b / "other.sock").write_bytes(b"")
        with patch.dict(os.environ, {
            "XDG_STATE_HOME": str(self.root / "xdg"),
            "HC_SESSION": "default",
            "HC_SOCKET": str(session_b / "other.sock"),
        }):
            listed = read_terminal_inventory()
        self.assertEqual([row["address"] for row in listed], ["t-b"])
        self.assertFalse((session_a / "start.lock").exists())
        self.assertFalse((session_b / "start.lock").exists())

        for payload in ({"version": 1}, {"terminals": {"t": "nope"}}, {"terminals": [1]}, [1]):
            with self.assertRaises(ValueError):
                _normalize_terminal_inventory(payload)
        self.assertEqual(_normalize_terminal_inventory({"terminals": {}}), [])
        self.assertEqual(_normalize_terminal_inventory([]), [])

    def test_host_scoped_matching_order_independence_new_ledger_and_per_item_recheck(self) -> None:
        from hflow.prune import _scan_orphan_terminals

        # 1) Host-scoped matching: completed remote attempt must NOT kill unrelated live local worker,
        #    and completed local attempt must NOT prove ownership for machine-qualified finished terminal.
        class HostScopedLedger:
            def list_runs(self, limit=None):
                return [
                    {"run_id": "run-remote-done", "status": "completed"},
                    {"run_id": "run-local-done", "status": "completed"},
                ]

            def list_attempts(self, run_id):
                if run_id == "run-remote-done":
                    return [{"host": "builder", "terminal_id": "t-same"}]
                return [{"host": "local", "terminal_id": "t-loc"}]

        orphans, o_errs = _scan_orphan_terminals(
            HostScopedLedger(),
            set(),
            list_terminals_fn=lambda: [
                {"address": "t-same", "name": "hf-unrelated-local", "state": "live", "command": "codex"},
            ],
        )
        self.assertEqual(o_errs, [])
        self.assertEqual(orphans, [])

        finished_remote, f_errs = _scan_finished_terminals(
            HostScopedLedger(),
            set(),
            list_all_terminals_fn=lambda: [
                {"address": "builder/t-loc", "id": "t-loc", "name": "hf-remote", "state": "finished"},
            ],
        )
        self.assertEqual(f_errs, [])
        self.assertEqual(finished_remote, [])

        # 2) Foreign-ledger protection must be independent of inventory row order.
        foreign_dir = self.root / "order-foreign"
        foreign_ledger = Ledger(foreign_dir / "ledger.db", foreign_dir / "runs")
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        foreign_ledger.create_run(spec, run_id="run-foreign-live", base_sha="a", resolved_mode="solo")
        foreign_ledger.update_run_status("run-foreign-live", "running")
        foreign_db = str(foreign_dir / "ledger.db")
        row_a = _term("t-owned-by-foreign", command="HFLOW_RUN_ID=run-foreign-live codex")
        row_b = _term("t-mentions-db", command=f"HFLOW_LEDGER_DB={foreign_db} HFLOW_RUN_ID=run-other")
        for ordered in ([row_a, row_b], [row_b, row_a]):
            found, errs = _scan_finished_terminals(
                None, set(), list_all_terminals_fn=lambda rows=ordered: rows, known_db_paths=set(),
            )
            self.assertEqual(errs, [])
            self.assertEqual([item.path for item in found], ["t-mentions-db"])

        # 3) Configured ledger absent at startup but created during discovery must be reloaded on recheck.
        late_home = self.root / "late-ledger-home"
        late_runs = late_home / "runs"
        late_runs.mkdir(parents=True, exist_ok=True)
        created_flag = {"done": False}
        removed_late: list[str] = []

        def discover_and_create_ledger() -> list[dict]:
            if not created_flag["done"]:
                created_flag["done"] = True
                new_ledger = Ledger(late_home / "ledger.db", late_runs)
                new_ledger.create_run(spec, run_id="run-new-active", base_sha="a", resolved_mode="solo")
                new_ledger.update_run_status("run-new-active", "running")
                _write(
                    late_runs / "run-new-active" / "coordinator.pid",
                    json.dumps({"pid": os.getpid(), "run_id": "run-new-active"}).encode(),
                )
            return [_term("t-new-active", command="HFLOW_RUN_ID=run-new-active codex")]

        with patch("hflow.prune.hflow_home", return_value=late_home), \
                patch.dict(os.environ, {"HC_TERMINAL_ID": "", "HFLOW_LEDGER_DB": ""}):
            res_new = run_prune(
                _isolated_policy(late_home),
                apply=True,
                list_all_terminals_fn=discover_and_create_ledger,
                rm_terminal_fn=lambda tid: removed_late.append(tid) or True,
            )
        self.assertEqual(removed_late, [])
        self.assertFalse(any(item.path == "t-new-active" for item in res_new.items))
        self.assertTrue(res_new.ok, res_new.errors)

        # 4) Per-item apply recheck: if removing item 1 activates item 2's owner, item 2 must be skipped.
        race_home = self.root / "per-item-home"
        race_runs = race_home / "runs"
        race_ledger = Ledger(race_home / "ledger.db", race_runs)
        race_ledger.create_run(spec, run_id="run-1", base_sha="a", resolved_mode="solo")
        race_ledger.update_run_status("run-1", "completed")
        race_ledger.create_run(spec, run_id="run-2", base_sha="a", resolved_mode="solo")
        race_ledger.update_run_status("run-2", "completed")
        removed_pair: list[str] = []

        def rm_and_activate_second(tid: str) -> bool:
            removed_pair.append(tid)
            if tid == "t-first":
                race_ledger.update_run_status("run-2", "running")
                _write(
                    race_runs / "run-2" / "coordinator.pid",
                    json.dumps({"pid": os.getpid(), "run_id": "run-2"}).encode(),
                )
            return True

        pair_terms = [
            _term("t-first", command="HFLOW_RUN_ID=run-1 codex"),
            _term("t-second", command="HFLOW_RUN_ID=run-2 codex"),
        ]
        with patch("hflow.prune.hflow_home", return_value=race_home), \
                patch.dict(os.environ, {"HC_TERMINAL_ID": "", "HFLOW_LEDGER_DB": ""}):
            res_pair = run_prune(
                _isolated_policy(race_home),
                ledger=race_ledger,
                apply=True,
                list_all_terminals_fn=lambda: pair_terms,
                rm_terminal_fn=rm_and_activate_second,
            )
        self.assertEqual(removed_pair, ["t-first"])
        self.assertTrue(any("skip active finished terminal: t-second" in err for err in res_pair.errors))
        self.assertFalse(res_pair.ok)

        # 5) local/t-loc is qualified and must NOT match unqualified local attempt t-loc;
        #    alpha/t-q with host="remote" must NOT match beta/t-q.
        class QualifiedHostLedger:
            def list_runs(self, limit=None):
                return [{"run_id": "run-done", "status": "completed"}]

            def list_attempts(self, run_id):
                return [
                    {"host": "local", "terminal_id": "t-loc"},
                    {"host": "remote", "terminal_id": "alpha/t-q"},
                ]

        qual_items, qual_errs = _scan_finished_terminals(
            QualifiedHostLedger(),
            set(),
            list_all_terminals_fn=lambda: [
                {"address": "local/t-loc", "id": "t-loc", "name": "hf-qloc", "state": "finished"},
                {"address": "beta/t-q", "id": "t-q", "name": "hf-beta", "state": "finished"},
                {"address": "alpha/t-q", "id": "t-q", "name": "hf-alpha", "state": "finished"},
            ],
        )
        self.assertEqual(qual_errs, [])
        self.assertEqual([item.path for item in qual_items], ["alpha/t-q"])

        # 6) Two foreign ledgers: attempt in ledger A + active status in ledger B must protect in both orders.
        f1_dir = self.root / "two-foreign-a"
        f2_dir = self.root / "two-foreign-b"
        f1 = Ledger(f1_dir / "ledger.db", f1_dir / "runs")
        f2 = Ledger(f2_dir / "ledger.db", f2_dir / "runs")
        f1.create_run(spec, run_id="run-shared-f", base_sha="a", resolved_mode="solo")
        f1.update_run_status("run-shared-f", "completed")
        f1.register_attempt("run-shared-f", "t1", "att-1", runner="codex", host="local", work_dir="/repo", terminal_id="t-two-f", status="completed")
        f2.create_run(spec, run_id="run-shared-f", base_sha="a", resolved_mode="solo")
        f2.update_run_status("run-shared-f", "running")
        r_f1 = _term("t-ref-f1", state="live", command=f"HFLOW_LEDGER_DB={f1_dir / 'ledger.db'}")
        r_f2 = _term("t-ref-f2", state="live", command=f"HFLOW_LEDGER_DB={f2_dir / 'ledger.db'}")
        r_target = _term("t-two-f")
        for rows in ([r_f1, r_f2, r_target], [r_f2, r_f1, r_target], [r_target, r_f1, r_f2]):
            found_two, errs_two = _scan_finished_terminals(
                None, set(), list_all_terminals_fn=lambda r=rows: r, known_db_paths=set(),
            )
            self.assertEqual(errs_two, [])
            self.assertEqual(found_two, [])

        # 7) Removing the sole terminal referencing a foreign ledger must NOT forget that foreign ledger
        #    on the next per-item recheck when the second terminal's owner becomes active in it.
        rem_home = self.root / "rem-foreign-home"
        rem_foreign_dir = self.root / "rem-foreign-db"
        rem_foreign = Ledger(rem_foreign_dir / "ledger.db", rem_foreign_dir / "runs")
        rem_foreign.create_run(spec, run_id="run-f-a", base_sha="a", resolved_mode="solo")
        rem_foreign.update_run_status("run-f-a", "completed")
        rem_foreign.create_run(spec, run_id="run-f-b", base_sha="a", resolved_mode="solo")
        rem_foreign.update_run_status("run-f-b", "completed")
        live_inv = [
            _term("t-f-first", command=f"HFLOW_LEDGER_DB={rem_foreign_dir / 'ledger.db'} HFLOW_RUN_ID=run-f-a"),
            _term("t-f-second", command="HFLOW_RUN_ID=run-f-b"),
        ]
        removed_rem: list[str] = []

        def rm_and_drop_ref(tid: str) -> bool:
            removed_rem.append(tid)
            live_inv[:] = [row for row in live_inv if row["address"] != tid]
            if tid == "t-f-first":
                rem_foreign.update_run_status("run-f-b", "running")
            return True

        with patch("hflow.prune.hflow_home", return_value=rem_home), \
                patch.dict(os.environ, {"HC_TERMINAL_ID": "", "HFLOW_LEDGER_DB": ""}):
            res_rem = run_prune(
                _isolated_policy(rem_home),
                apply=True,
                list_all_terminals_fn=lambda: list(live_inv),
                rm_terminal_fn=rm_and_drop_ref,
            )
        self.assertEqual(removed_rem, ["t-f-first"])
        self.assertTrue(any("skip active finished terminal: t-f-second" in err for err in res_rem.errors))
        self.assertFalse(res_rem.ok)


def _unused_pid() -> int:
    for pid in (999_999, 2_000_000_001, 2_147_483_646):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return pid
        except PermissionError:
            continue
    raise AssertionError("no unused pid for a dead coordinator")


class _IsolatedPruneCase(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self._hc_live_patch = patch("hflow.prune._default_list_live_terminals", return_value=[])
        self._hc_list_patch = patch("hflow.prune._default_list_all_terminals", return_value=[])
        self._hc_rm_patch = patch("hflow.prune._default_rm_terminal", return_value=False)
        self._home_patch = patch(
            "hflow.prune.hflow_home", return_value=self.root / "isolated-hflow-home",
        )
        for item in (self._hc_live_patch, self._hc_list_patch, self._hc_rm_patch, self._home_patch):
            item.start()
            self.addCleanup(item.stop)


class PruneGitAndReconcileTests(_IsolatedPruneCase):
    def test_running_without_pid_past_grace_is_dead_and_fresh_stays_active(self) -> None:
        from hflow.prune import _active_runs, _dead_coordinator_run

        runs = self.root / "runs"
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc", request_id="req-grace")
        ledger.create_run(spec, run_id="run-fresh", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-fresh", "running")
        fresh_at = str(ledger.get_run("run-fresh")["updated_at"])
        self.assertFalse(_dead_coordinator_run([runs], "run-fresh", updated_at=fresh_at))
        active, _work, errors, blocked = _active_runs(ledger, runs_dirs=[runs])
        self.assertEqual(errors, [])
        self.assertFalse(blocked)
        self.assertIn("run-fresh", active)

        stale_at = _iso_ago(3600)
        connection = sqlite3.connect(ledger.db_path)
        try:
            connection.execute(
                "UPDATE runs SET updated_at = ? WHERE run_id = ?",
                (stale_at, "run-fresh"),
            )
            connection.commit()
        finally:
            connection.close()
        self.assertTrue(_dead_coordinator_run([runs], "run-fresh", updated_at=stale_at))
        active, _work, errors, blocked = _active_runs(ledger, runs_dirs=[runs])
        self.assertEqual(errors, [])
        self.assertFalse(blocked)
        self.assertNotIn("run-fresh", active)

    def test_short_circuit_matches_run_id_when_terminal_id_was_never_stored(self) -> None:
        runs = self.root / "runs"
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc", request_id="req-sigkill")
        ledger.create_run(spec, run_id="run-sigkill", base_sha="abc", resolved_mode="decompose")
        ledger.update_run_status("run-sigkill", "running")
        ledger.register_attempt(
            "run-sigkill", "task", "att-sigkill", runner="codex",
            host="local", work_dir="/repo", terminal_id="", status="running",
        )
        _write(
            runs / "run-sigkill" / "coordinator.pid",
            json.dumps({"pid": _unused_pid(), "run_id": "run-sigkill"}).encode("utf-8"),
        )
        terminals = [{
            "address": "t-env-only",
            "name": "hf-sigkill",
            "state": "live",
            "command": "HFLOW_WORKER=1 HFLOW_RUN_ID=run-sigkill codex",
        }]
        with patch("hflow.prune._default_list_live_terminals", return_value=terminals):
            found, errors = _scan_orphan_terminals(ledger, set())
            self.assertEqual(errors, [])
            self.assertEqual([item.path for item in found], ["t-env-only"])
            self.assertEqual(found[0].run_id, "run-sigkill")
            planned = plan_prune(PrunePolicy(
                runs_dir=runs,
                tmp_dirs=[self.root / "empty-tmp"],
                include_tmp=False,
                include_media=False,
                include_scratch=False,
            ))
        self.assertEqual(
            [item.path for item in planned.items if item.kind == "orphan_terminal"],
            ["t-env-only"],
        )
        self.assertNotIn("run-sigkill", planned.skipped_active_runs)

    def test_apply_cancels_dead_coordinator_run(self) -> None:
        runs = self.root / "runs"
        ledger = Ledger(self.root / "ledger.db", runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        ledger.create_run(spec, run_id="run-dead", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-dead", "running")
        ledger.create_run(spec, run_id="run-live", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-live", "running")
        pid_path = runs / "run-dead" / "coordinator.pid"
        _write(pid_path, json.dumps({"pid": _unused_pid(), "run_id": "run-dead"}).encode("utf-8"))
        _write(
            runs / "run-live" / "coordinator.pid",
            json.dumps({"pid": os.getpid(), "run_id": "run-live"}).encode("utf-8"),
        )
        closed: list[str] = []
        report = run_prune(PrunePolicy(
            runs_dir=runs,
            tmp_dirs=[self.root / "empty-tmp"],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
        ), apply=True, close_terminal_fn=lambda tid: closed.append(tid) or True)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(ledger.get_run("run-dead")["status"], "cancelled")
        self.assertEqual(ledger.get_run("run-live")["status"], "running")
        self.assertEqual(report.reconciled_runs, ["run-dead"])
        self.assertIn("reconciled dead runs: run-dead", format_prune_report(report))
        self.assertFalse(pid_path.exists())
        self.assertEqual(closed, [])

    def test_doctor_warns_for_live_hf_owned_by_dead_or_finished_runs(self) -> None:
        from hflow import selftest

        home = self.root / "doctor-home"
        runs = home / "runs"
        db = home / "ledger.db"
        ledger = Ledger(db, runs)
        spec = ExecutionSpec("task", "project", "/repo", "title", "desc")
        ledger.create_run(spec, run_id="run-dead", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-dead", "running")
        _write(
            runs / "run-dead" / "coordinator.pid",
            json.dumps({"pid": _unused_pid(), "run_id": "run-dead"}).encode("utf-8"),
        )
        ledger.create_run(spec, run_id="run-done", base_sha="abc", resolved_mode="solo")
        ledger.update_run_status("run-done", "cancelled")
        before = ledger.get_run("run-dead")["status"]
        terminals = [
            {"name": "hf-dead", "state": "live", "address": "t-dead", "command": "HFLOW_RUN_ID=run-dead codex"},
            {"name": "hf-done", "state": "live", "address": "t-done", "command": "HFLOW_RUN_ID=run-done codex"},
            {"name": "hf-live", "state": "live", "address": "t-live", "command": "HFLOW_RUN_ID=run-still-alive codex"},
            {"name": "zsh", "state": "live", "command": "zsh"},
        ]
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(db), "HFLOW_HOME": str(home)}):
            check = selftest._probe_shell_hygiene(
                None,
                run_cmd=lambda *_args, **_kwargs: None,
                is_posix=False,
                inventory_fn=lambda: terminals,
            )
        self.assertEqual(check.status, "WARN")
        self.assertNotEqual(check.status, "FAIL")
        self.assertIn("orphaned live hf-* terminals (2)", check.summary)
        self.assertIn("orphan_live_hf=2", check.detail)
        self.assertIn("hflow prune --apply", check.remediation)
        self.assertIn("hflow stop --run <id> --apply", check.remediation)
        self.assertEqual(ledger.get_run("run-dead")["status"], before)
        self.assertEqual(ledger.get_run("run-done")["status"], "cancelled")


@unittest.skipUnless(shutil.which("git"), "requires Git")
class PruneRealGitTests(_IsolatedPruneCase):
    def setUp(self) -> None:
        super().setUp()
        # Git records macOS temp checkouts under /private/var. Match that spelling
        # so worktree registration and prune planning see one path.
        self.root = self.root.resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git_env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.git_env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        env = patch.dict(os.environ, self.git_env, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "HFlow Test")
        self.git("config", "user.email", "hflow@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        (self.repo / ".gitignore").write_text("node_modules\n", encoding="utf-8")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Base")
        self.base_sha = self.git("rev-parse", "HEAD")
        self.runs = self.root / "runs"
        self.ledger = Ledger(self.root / "ledger.db", self.runs)

    def git(self, *args: str, cwd: Path | None = None) -> str:
        return subprocess.run(
            ["git", "-C", str(cwd or self.repo), *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=20,
            env=self.git_env,
        ).stdout.strip()

    def worktree(self, branch: str) -> Path:
        path = self.root / "checkouts" / branch.replace("/", "-")
        path.parent.mkdir(parents=True, exist_ok=True)
        self.git("worktree", "add", "-qb", branch, str(path))
        return path

    def branches(self) -> set[str]:
        return set(self.git("for-each-ref", "--format=%(refname:short)", "refs/heads").splitlines())

    def make_run(self, run_id: str, status: str, work: Path, branch: str) -> None:
        spec = ExecutionSpec(
            "task", "project", str(self.repo), "title", "desc",
            request_id=f"req-{run_id}", target_branch="main",
        )
        self.ledger.create_run(
            spec, run_id=run_id, base_sha=self.base_sha, target_ref="main", resolved_mode="decompose",
        )
        self.ledger.update_run_status(run_id, status)
        self.ledger.register_attempt(
            run_id, "task", f"att-{run_id}", runner="codex", host="local",
            work_dir=str(work), branch=branch, status="running",
        )

    def policy(self) -> PrunePolicy:
        return PrunePolicy(
            runs_dir=self.runs,
            tmp_dirs=[self.root / "empty-tmp"],
            include_media=False,
            include_scratch=False,
            include_terminals=False,
            include_tmp=True,
        )

    def completed_media_run(self, run_id: str) -> Path:
        spec = ExecutionSpec("task", "project", str(self.repo), "Research", "Record findings")
        self.ledger.create_run(spec, run_id=run_id, base_sha=self.base_sha)
        self.ledger.update_run_status(run_id, "completed")
        return self.ledger.run_dir(run_id)

    def publish_aged_media(self, run_id: str, files: list[tuple[str, Path]]) -> ArtifactManifest:
        manifest = SharedMemory(self.ledger).publish_artifact(
            run_id, "task", "attempt", base_sha=self.base_sha, subject_sha=self.base_sha, files=files,
        )
        for entry in manifest.entries:
            _backdate(Path(entry.uri), days=30)
        return manifest

    def prune_media_cli(self, *args: str) -> str:
        stdout, stderr = io.StringIO(), io.StringIO()
        env = {
            "HFLOW_HOME": str(self.root / "isolated-hflow-home"),
            "HFLOW_LEDGER_DB": str(self.ledger.db_path),
            "PATH": os.environ.get("PATH", ""),
        }
        with (
            patch.dict(os.environ, env, clear=True),
            patch.object(Ledger, "__init__", side_effect=AssertionError("prune must use the SQLite snapshot")),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            status = cli.main([
                "prune", "--days", "1", "--no-tmp", "--no-scratch",
                "--no-terminals", "--no-finished-terminals", "--no-rule-evidence", "--no-evolve", *args,
            ])
        self.assertEqual(status, cli.EXIT_OK, stderr.getvalue())
        return stdout.getvalue()

    def test_cli_prune_recovers_broken_manifest_sidecars_from_read_only_snapshot(self) -> None:
        run_id = "run-media-sidecars"
        run_dir = self.completed_media_run(run_id)
        protected: list[Path] = []
        disposable: list[Path] = []
        for case in ("missing", "invalid-json", "non-list-entries"):
            manifest = self.publish_aged_media(run_id, [
                ("figure", _write(run_dir / case / "figure.png", b"research figure")),
                ("screenshot", _write(run_dir / case / "screen.png", b"ordinary screenshot")),
            ])
            sidecar = run_dir / "artifacts" / f"{manifest.manifest_id}.json"
            if case == "missing":
                sidecar.unlink()
            elif case == "invalid-json":
                sidecar.write_text("{", encoding="utf-8")
            else:
                sidecar.write_text(json.dumps({**manifest.to_dict(), "entries": {}}), encoding="utf-8")
            protected.append(Path(manifest.entries[0].uri))
            disposable.append(Path(manifest.entries[1].uri))

        db_files = [Path(f"{self.ledger.db_path}{suffix}") for suffix in ("", "-wal", "-shm")]
        db_before = {path: path.read_bytes() for path in db_files if path.exists()}
        hint = f"hflow research promote --from-run {run_id} --topic <slug>"
        self.assertIn(f"unpromoted_research: {run_id} (3); hint: {hint}", self.prune_media_cli())
        report = json.loads(self.prune_media_cli("--apply", "--json"))
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["unpromoted_research"], [{"run_id": run_id, "count": 3, "hint": hint}])
        self.assertCountEqual(
            [(item["path"], item["reason"]) for item in report["items"] if item["kind"] == "media"],
            [(str(path), "age_expired") for path in disposable],
        )
        self.assertEqual(report["deleted_count"], 3)
        for figure, screenshot in zip(protected, disposable):
            self.assertEqual(figure.read_bytes(), b"research figure")
            self.assertFalse(screenshot.exists())
        self.assertEqual({path: path.read_bytes() for path in db_files if path.exists()}, db_before)

    def test_cli_prune_only_reclaims_surviving_overwrite_digest(self) -> None:
        run_id = "run-media-overwrite"
        run_dir = self.completed_media_run(run_id)
        earlier_payload, final_payload = b"first figure", b"final figure"
        earlier, = self.publish_aged_media(run_id, [
            ("figure", _write(run_dir / "draft" / "figure.png", earlier_payload)),
        ]).entries
        final, = self.publish_aged_media(run_id, [
            ("figure", _write(run_dir / "final" / "figure.png", final_payload)),
        ]).entries

        promoted = research.promote_research(
            self.repo, topic_ref="findings", create_topic=True, date="2027-01-01",
            from_run=run_id, on_conflict="overwrite", ledger=self.ledger,
            home=self.root / "isolated-hflow-home", env={},
        )
        destination = "docs/research/2027-01-01-findings/assets/figure.png"
        self.assertEqual(
            [(item["status"], item["surviving"], item["dest"]) for item in promoted["items"]],
            [("superseded", False, destination), ("overwritten", True, destination)],
        )
        event, = self.ledger.list_events(run_id, event_types=["research.promoted"])
        self.assertEqual(event.payload["sha256s"], [final.sha256])
        self.assertEqual(event.payload["promoted_files"], [destination])
        self.assertEqual(event.payload["source_uris"], [final.uri])

        report = json.loads(self.prune_media_cli("--apply", "--json"))
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual([item["path"] for item in report["items"] if item["kind"] == "media"], [final.uri])
        self.assertEqual([(item["run_id"], item["count"]) for item in report["unpromoted_research"]], [(run_id, 1)])
        self.assertEqual(Path(earlier.uri).read_bytes(), earlier_payload)
        self.assertFalse(Path(final.uri).exists())
        self.assertEqual((self.repo / destination).read_bytes(), final_payload)

    def test_cli_prune_protects_first_promotion_after_later_promotion_overwrites_dest(self) -> None:
        run_id = "run-media-two-step-overwrite"
        run_dir = self.completed_media_run(run_id)
        first_payload, second_payload = b"first promoted figure", b"second promoted figure"
        first, = self.publish_aged_media(run_id, [
            ("figure", _write(run_dir / "v1" / "figure.png", first_payload)),
        ]).entries
        second, = self.publish_aged_media(run_id, [
            ("figure", _write(run_dir / "v2" / "figure.png", second_payload)),
        ]).entries
        home = self.root / "isolated-hflow-home"

        # Step 1: Promote v1 into repo
        res1 = research.promote_research(
            self.repo, topic_ref="findings", create_topic=True, date="2027-01-01",
            from_run=run_id, artifact_id=Path(first.uri).parent.name,
            on_conflict="overwrite", ledger=self.ledger, home=home, env={},
        )
        self.assertTrue(res1["ok"])
        destination = "docs/research/2027-01-01-findings/assets/figure.png"
        self.assertEqual((self.repo / destination).read_bytes(), first_payload)

        # Step 2: Later promotion overwrites the same project destination with v2
        res2 = research.promote_research(
            self.repo, topic_ref="findings", date="2027-01-01",
            from_run=run_id, artifact_id=Path(second.uri).parent.name,
            on_conflict="overwrite", ledger=self.ledger, home=home, env={},
        )
        self.assertTrue(res2["ok"])
        self.assertEqual((self.repo / destination).read_bytes(), second_payload)

        # Prune must PROTECT v1 (no longer backed on disk) and reclaim only v2
        report = json.loads(self.prune_media_cli("--apply", "--json"))
        self.assertTrue(report["ok"], report["errors"])
        self.assertEqual([item["path"] for item in report["items"] if item["kind"] == "media"], [second.uri])
        self.assertEqual([(item["run_id"], item["count"]) for item in report["unpromoted_research"]], [(run_id, 1)])
        self.assertEqual(Path(first.uri).read_bytes(), first_payload)
        self.assertFalse(Path(second.uri).exists())

        # Case-insensitive destination aliases in one invocation supersede the earlier item
        upper_src = _write(run_dir / "case1" / "Figure.png", b"upper case figure")
        lower_src = _write(run_dir / "case2" / "figure.png", b"lower case figure")
        res_case = research.promote_research(
            self.repo, topic_ref="case-alias", create_topic=True, date="2027-01-02",
            from_paths=[upper_src, lower_src], on_conflict="overwrite",
            home=home, env={},
        )
        self.assertEqual(
            [(item["status"], item["surviving"]) for item in res_case["items"]],
            [("superseded", False), ("overwritten", True)],
        )

    def test_apply_rechecks_promoted_destination_before_deleting_media(self) -> None:
        from hflow.prune import PruneItem, _apply_run_items

        run_id = "run-media-toctou"
        run_dir = self.completed_media_run(run_id)
        payload = b"promoted payload"
        entry, = self.publish_aged_media(run_id, [
            ("figure", _write(run_dir / "fig" / "figure.png", payload)),
        ]).entries
        dest_rel = "docs/research/2027-01-01-toctou/assets/figure.png"
        dest_file = _write(self.repo / dest_rel, payload)
        # Destination overwritten between planning and deletion
        dest_file.write_bytes(b"overwritten payload")

        item = PruneItem("media", entry.uri, len(payload), 86400.0, "age_expired", run_id=run_id)
        policy = _isolated_policy(self.root, include_research_artifacts=False)
        deleted, _reclaimed, apply_errors = _apply_run_items(
            [item],
            policy=policy,
            research_digests={entry.uri: entry.sha256},
            research_destinations={entry.uri: [(str(self.repo), dest_rel)]},
        )
        self.assertEqual(deleted, 0)
        self.assertTrue(any("promoted research destination no longer matches digest" in e for e in apply_errors))
        self.assertEqual(Path(entry.uri).read_bytes(), payload)

    def test_stop_and_snapshot_prune_keep_ignored_research_from_spec_root(self) -> None:
        run_id, branch = "run-spec-research", "hf-spec-research"
        research_dir = "internal/findings"
        excludes = self.repo / ".git" / "info" / "exclude"
        with excludes.open("a", encoding="utf-8") as stream:
            stream.write(f"\n/{research_dir}/\n")
        checkout = self.worktree(branch)
        relative = f"{research_dir}/2027-01-01-study/report.md"
        report_file = _write(checkout / relative, b"Pending research")
        self.assertEqual(self.git("status", "--porcelain", "--untracked-files=all", cwd=checkout), "")

        spec = ExecutionSpec(
            "task", "project", str(self.repo), "Research", "Record findings",
            research=ResearchPolicy.from_dict({"rootDir": research_dir}), target_branch="main",
        )
        self.ledger.create_run(spec, run_id=run_id, base_sha=self.base_sha, target_ref="main")
        self.ledger.update_run_status(run_id, "awaiting_closeout")
        self.ledger.register_attempt(
            run_id, "task", "attempt", runner="mock", work_dir=str(checkout), branch=branch, status="completed",
        )
        policy = _isolated_policy(
            self.root, include_tmp=True, include_finished_terminals=False, include_rule_evidence=False,
            include_evolve=False,
        )
        env = {"HFLOW_HOME": str(self.root / "isolated-hflow-home"), "HFLOW_RESEARCH_DIR": ""}
        with patch.dict(os.environ, env):
            plan, = worktree_gc.plan_run_git_gc(
                self.repo, self.ledger.list_attempts(run_id), base_sha=self.base_sha,
                run=self.ledger.get_run(run_id),
            )
            self.assertEqual((plan.action, plan.reason, plan.dirty), ("keep", "unpromoted_research", True))
            self.assertEqual(plan._research_paths, [relative])

            stopped = worktree_gc.execute_stop_run(self.ledger, run_id)
            self.assertTrue(stopped.ok, stopped.errors)
            self.assertEqual(stopped.new_status, "cancelled")
            self.assertEqual(stopped.git_gc.kept_paths, [str(checkout)])
            self.assertEqual([item.reason for item in stopped.git_gc.plans], ["unpromoted_research"])

            pruned = run_prune(policy, apply=True)
            self.assertTrue(pruned.ok, pruned.errors)
            self.assertNotIn(run_id, pruned.skipped_active_runs)
            self.assertFalse(any(item.path == str(checkout) for item in pruned.items))
            self.assertIn(branch, self.branches())
            self.assertEqual(report_file.read_bytes(), b"Pending research")

            report_file.unlink()
            control = plan_prune(policy)
            self.assertTrue(control.ok, control.errors)
            self.assertEqual(
                [item.path for item in control.items if item.kind == "git_worktree"],
                [str(checkout)],
            )

    @unittest.skipUnless(os.name == "posix", "requires symlinks")
    def test_dead_run_clean_worktree_is_removed_and_hydration_target_survives(self) -> None:
        path = self.worktree("hf-dead")
        cache = self.root / "dependency-cache"
        cache.mkdir()
        (cache / "keep").write_text("dependency", encoding="utf-8")
        (path / "node_modules").symlink_to(cache, target_is_directory=True)
        self.make_run("run-dead", "running", path, "hf-dead")
        _write(
            self.runs / "run-dead" / "coordinator.pid",
            json.dumps({"pid": _unused_pid(), "run_id": "run-dead"}).encode("utf-8"),
        )
        planned = plan_prune(self.policy())
        self.assertTrue(planned.dry_run)
        self.assertTrue(path.is_dir())
        self.assertTrue(any(
            item.kind == "git_worktree" and item.run_id == "run-dead" and item.path == str(path)
            for item in planned.items
        ))
        self.assertEqual(self.ledger.get_run("run-dead")["status"], "running")

        applied = run_prune(self.policy(), apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertFalse(path.exists())
        self.assertNotIn("hf-dead", self.branches())
        self.assertNotIn(str(path), self.git("worktree", "list", "--porcelain"))
        self.assertEqual((cache / "keep").read_text(encoding="utf-8"), "dependency")
        self.assertEqual(self.ledger.get_run("run-dead")["status"], "cancelled")
        self.assertIn("run-dead", applied.reconciled_runs)
        self.assertFalse((self.runs / "run-dead" / "coordinator.pid").exists())

    def test_unique_commit_and_dirty_tracked_file_and_awaiting_closeout_stay(self) -> None:
        unique = self.worktree("hf-unique")
        self.git("commit", "--allow-empty", "-qm", "Unique", cwd=unique)
        dirty = self.worktree("hf-dirty")
        (dirty / ".gitignore").write_text("node_modules\nlocal edit\n", encoding="utf-8")
        waiting = self.worktree("hf-wait")
        self.make_run("run-unique", "completed", unique, "hf-unique")
        self.make_run("run-dirty", "completed", dirty, "hf-dirty")
        self.make_run("run-wait", "awaiting_closeout", waiting, "hf-wait")

        applied = run_prune(self.policy(), apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertTrue(unique.is_dir())
        self.assertTrue(dirty.is_dir())
        self.assertTrue(waiting.is_dir())
        self.assertIn("hf-unique", self.branches())
        self.assertIn("hf-dirty", self.branches())
        self.assertIn("hf-wait", self.branches())
        self.assertIn("run-wait", applied.skipped_active_runs)
        self.assertFalse(any(item.path == str(unique) for item in applied.items))
        self.assertFalse(any(item.path == str(dirty) for item in applied.items))
        self.assertFalse(any(item.path == str(waiting) for item in applied.items))
        self.assertEqual((dirty / ".gitignore").read_text(encoding="utf-8"), "node_modules\nlocal edit\n")

    def test_prune_no_terminals_skips_terminal_kill_and_failed_close_defers_git_gc(self) -> None:
        wt_no_term = self.worktree("hf-dead-noterm")
        self.make_run("run-dead-noterm", "running", wt_no_term, "hf-dead-noterm")
        self.ledger.update_attempt("att-run-dead-noterm", terminal_id="t-noterm")
        _write(
            self.runs / "run-dead-noterm" / "coordinator.pid",
            json.dumps({"pid": _unused_pid(), "run_id": "run-dead-noterm"}).encode("utf-8"),
        )
        closed: list[str] = []
        policy_no_term = self.policy()
        policy_no_term.include_terminals = False
        applied_no_term = run_prune(
            policy_no_term,
            apply=True,
            list_terminals_fn=lambda: [_term("t-noterm", state="live", command="HFLOW_RUN_ID=run-dead-noterm grok")],
            close_terminal_fn=lambda tid: closed.append(tid) or True,
        )
        self.assertTrue(applied_no_term.ok, applied_no_term.errors)
        self.assertEqual(closed, [])
        self.assertEqual(self.ledger.get_run("run-dead-noterm")["status"], "cancelled")

        # When closing an orphan terminal fails, git GC for that run must be deferred.
        wt_fail = self.worktree("hf-dead-failclose")
        self.make_run("run-dead-failclose", "running", wt_fail, "hf-dead-failclose")
        self.ledger.update_attempt("att-run-dead-failclose", terminal_id="t-stuck")
        _write(
            self.runs / "run-dead-failclose" / "coordinator.pid",
            json.dumps({"pid": _unused_pid(), "run_id": "run-dead-failclose"}).encode("utf-8"),
        )
        policy_with_term = self.policy()
        policy_with_term.include_terminals = True
        applied_fail = run_prune(
            policy_with_term,
            apply=True,
            list_terminals_fn=lambda: [_term("t-stuck", state="live", command="HFLOW_RUN_ID=run-dead-failclose grok")],
            close_terminal_fn=lambda _tid: False,
        )
        self.assertFalse(applied_fail.ok)
        self.assertTrue(wt_fail.is_dir())
        self.assertIn("hf-dead-failclose", self.branches())


class PruneRuleEvidenceAndAuditTmpTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name).resolve()
        self.runs = self.root / "runs"
        self.runs.mkdir()
        self.evidence = self.root / "rule-evidence"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_prune_rule_evidence_flags(self) -> None:
        from hflow import cli

        parser = cli.build_parser()
        args = parser.parse_args([
            "prune",
            "--rule-evidence-days", "3.5",
            "--rule-evidence-max-mb", "256",
            "--no-rule-evidence",
        ])
        self.assertEqual(args.rule_evidence_days, 3.5)
        self.assertEqual(args.rule_evidence_max_mb, 256.0)
        self.assertTrue(args.no_rule_evidence)

    def test_contains_git_worktree_skips_heavy_dirs_and_respects_depth(self) -> None:
        from hflow.prune import _contains_git_worktree

        d = self.root / "hflow-hydrated"
        _write(d / "node_modules" / "pkg" / ".git" / "HEAD", b"ref: refs/heads/main\n")
        _write(d / "target" / "debug" / ".git" / "HEAD", b"ref: refs/heads/main\n")
        self.assertFalse(_contains_git_worktree(d))

        _write(d / "worktree" / ".git", b"gitdir: /tmp/fake\n")
        self.assertTrue(_contains_git_worktree(d))

    def test_orphaned_audit_tmp_with_git_and_internal_symlinks_is_reclaimed_safely(self) -> None:
        scan = self.root / "scan"
        scan.mkdir()
        outside = self.root / "outside"
        secret = _write(outside / "secret.txt", b"keep-me")

        audit_old = scan / "hflow-audit-old1"
        _write(audit_old / "subject" / ".git" / "HEAD", b"ref: refs/heads/main\n")
        _write(audit_old / "subject" / "target" / "blob.bin", b"x" * 4096)
        (audit_old / "subject" / "node_modules" / ".bin").mkdir(parents=True)
        (audit_old / "subject" / "node_modules" / ".bin" / "ext-link").symlink_to(secret)
        _backdate(audit_old, hours=48)

        audit_fresh = scan / "hflow-audit-fresh1"
        _write(audit_fresh / "subject" / ".git" / "HEAD", b"ref: refs/heads/main\n")

        audit_active = scan / "hflow-audit-active1"
        _write(audit_active / "subject" / ".git" / "HEAD", b"ref: refs/heads/main\n")
        _backdate(audit_active, hours=48)

        audit_link = scan / "hflow-audit-symlink1"
        audit_link.symlink_to(outside, target_is_directory=True)

        preview = cleanup_orphaned_tmp(
            tmp_dirs=[scan],
            max_age_hours=24,
            dry_run=True,
            active_paths={str(audit_active)},
        )
        self.assertTrue(preview["ok"], preview["errors"])
        self.assertEqual([Path(p).name for p in preview["removed"]], ["hflow-audit-old1"])
        self.assertEqual(preview["items"][0]["reason"], "orphaned_audit_tmp")
        skipped = {Path(item["path"]).name: item["reason"] for item in preview["skipped"]}
        self.assertEqual(skipped["hflow-audit-fresh1"], "fresh")
        self.assertEqual(skipped["hflow-audit-active1"], "active_worktree")
        self.assertEqual(skipped["hflow-audit-symlink1"], "symlink")

        applied = cleanup_orphaned_tmp(
            tmp_dirs=[scan],
            max_age_hours=24,
            dry_run=False,
            active_paths={str(audit_active)},
        )
        self.assertTrue(applied["ok"], applied["errors"])
        self.assertFalse(audit_old.exists())
        self.assertTrue(audit_fresh.is_dir())
        self.assertTrue(audit_active.is_dir())
        self.assertTrue(audit_link.is_symlink())
        self.assertEqual(secret.read_bytes(), b"keep-me")

    def test_rule_evidence_scratch_age_budget_and_active_protection(self) -> None:
        from hflow.ledger import Ledger

        ledger = Ledger(self.root / "ledger.db", self.runs)
        spec = ExecutionSpec("task", "project", str(self.root), "title", "desc", request_id="req-a")
        ledger.create_run(spec, run_id="run-active", base_sha="abc", resolved_mode="decompose")
        ledger.update_run_status("run-active", "running")
        _write(
            self.runs / "run-active" / "coordinator.pid",
            json.dumps({"pid": os.getpid(), "run_id": "run-active"}).encode("utf-8"),
        )

        pack = self.evidence / "ppeng-agent-core"
        # 1. Active run evidence (even with old settings-pinned) must stay untouched.
        active_entry = pack / "run-active"
        _write(active_entry / "settings-pinned" / "runtime.sqlite", b"a" * 2048)
        _backdate(active_entry, hours=240)

        # 2. Expired entry (>7 days) should be evicted as a whole (no duplicate scratch item).
        expired_entry = pack / "deadbeef01"
        _write(expired_entry / "settings-pinned" / "runtime.sqlite", b"b" * 2048)
        _write(expired_entry / "report.json", b"{}")
        _backdate(expired_entry, hours=240)

        # 3. Recent entry with stale (>1h) settings-pinned & baseline-* scratch: scratch reclaimed, report kept.
        recent_entry = pack / "recent02"
        _write(recent_entry / "report.json", b"r" * 200)
        _write(recent_entry / "settings-pinned" / "runtime.sqlite", b"s" * 4096)
        _write(recent_entry / "baseline-1234567890ab" / "dist.js", b"d" * 1024)
        _backdate(recent_entry / "settings-pinned", hours=2)
        _backdate(recent_entry / "baseline-1234567890ab", hours=2)

        # 4. Over-budget older recent entry (exceeds 1 KB budget once newest entry is kept).
        older_recent = pack / "older03"
        _write(older_recent / "report.json", b"o" * 1500)
        _backdate(older_recent, hours=12)

        policy = PrunePolicy(
            runs_dir=self.runs,
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=True,
            rule_evidence_max_age_days=7.0,
            rule_evidence_max_total_mb=1024.0 / (1024 * 1024),  # 1024 bytes budget
        )
        plan = plan_prune(policy, ledger=ledger)
        self.assertTrue(plan.ok, plan.errors)
        by_path = {Path(i.path): i for i in plan.items}
        self.assertIn(expired_entry, by_path)
        self.assertEqual(by_path[expired_entry].reason, "rule_evidence_expired")
        self.assertNotIn(expired_entry / "settings-pinned", by_path)
        self.assertIn(older_recent, by_path)
        self.assertEqual(by_path[older_recent].reason, "rule_evidence_over_budget")
        self.assertIn(recent_entry / "settings-pinned", by_path)
        self.assertEqual(by_path[recent_entry / "settings-pinned"].kind, "rule_evidence_scratch")
        self.assertIn(recent_entry / "baseline-1234567890ab", by_path)
        self.assertNotIn(active_entry, by_path)
        self.assertNotIn(active_entry / "settings-pinned", by_path)

        # Disabled flag skips all rule_evidence items.
        disabled = PrunePolicy(
            runs_dir=self.runs,
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=False,
        )
        self.assertEqual(plan_prune(disabled, ledger=ledger).items, [])

        applied = run_prune(policy, ledger=ledger, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertFalse(expired_entry.exists())
        self.assertFalse(older_recent.exists())
        self.assertFalse((recent_entry / "settings-pinned").exists())
        self.assertFalse((recent_entry / "baseline-1234567890ab").exists())
        self.assertTrue((recent_entry / "report.json").is_file())
        self.assertTrue((active_entry / "settings-pinned" / "runtime.sqlite").is_file())


class PruneImageMediaAwaitingTtlAndUntrackedWorktreeTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name).resolve()
        self.runs = self.root / "runs"
        self.runs.mkdir()
        self.tmp_scan = self.root / "tmp"
        self.tmp_scan.mkdir()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self._git("init", "-b", "main")
        self._git("config", "user.name", "Test")
        self._git("config", "user.email", "test@example.com")
        (self.repo / "README.md").write_text("hello\n", encoding="utf-8")
        self._git("add", "README.md")
        self._git("commit", "-qm", "init")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _git(self, *args: str, cwd: Path | None = None) -> str:
        res = subprocess.run(
            ["git", "-C", str(cwd or self.repo), *args],
            capture_output=True, text=True, check=True,
        )
        return res.stdout.strip()

    def _make_linked_worktree(self, parent_name: str, branch: str, *, nested: bool = True) -> Path:
        parent = self.tmp_scan / parent_name
        parent.mkdir(parents=True, exist_ok=True)
        wt = parent / "worktree" if nested else parent
        self._git("worktree", "add", "-b", branch, str(wt), "HEAD")
        return wt

    def _set_run_updated_at(self, db_path: Path, run_id: str, iso_ts: str) -> None:
        import sqlite3

        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (iso_ts, run_id))
            conn.commit()
        finally:
            conn.close()

    def test_image_frames_are_pruned_by_age_and_budget_while_preserving_json(self) -> None:
        art_root = self.runs / "run-planned" / "artifacts" / "art-1"
        old_png = _write(art_root / "frame-0000.png", b"p" * 80)
        old_nested = _write(art_root / "frames" / "kf-01.png", b"k" * 80)
        fresh_webp = _write(art_root / "frame-fresh.webp", b"w" * 80)
        review = _write(art_root / "review.json", b'{"passed": true}\n')
        result = _write(art_root / "result.json", b'{"ok": true}\n')
        _backdate(old_png, days=10)
        _backdate(old_nested, days=10)
        _backdate(fresh_webp, days=1)

        policy = PrunePolicy(
            runs_dir=self.runs,
            tmp_dirs=[self.tmp_scan],
            include_tmp=False,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=False,
            include_evolve=False,
            max_age_days=7.0,
            max_total_mb=40 / (1024 * 1024),  # forces fresh_webp over budget
        )
        applied = run_prune(policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        pruned_names = {Path(i.path).name: i.reason for i in applied.items if i.kind == "media"}
        self.assertEqual(pruned_names.get("frame-0000.png"), "age_expired")
        self.assertEqual(pruned_names.get("kf-01.png"), "age_expired")
        self.assertEqual(pruned_names.get("frame-fresh.webp"), "size_budget")
        self.assertFalse(old_png.exists())
        self.assertFalse(old_nested.exists())
        self.assertFalse(fresh_webp.exists())
        self.assertTrue(review.is_file())
        self.assertTrue(result.is_file())
        note = json.loads((art_root / "pruned.json").read_text(encoding="utf-8"))
        self.assertIn("frame-0000.png", note["pruned"])
        self.assertIn("kf-01.png", note["pruned"])
        self.assertIn("frame-fresh.webp", note["pruned"])

    def test_image_frames_and_evolve_queue_compact_in_one_pass(self) -> None:
        art_root = self.runs / "run-planned" / "artifacts" / "art-1"
        old_png = _write(art_root / "frame-0000.png", b"p" * 80)
        _backdate(old_png, days=10)
        queue = self.root / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True, exist_ok=True)
        now = time.time()
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-pending": {"id": "prp-pending", "status": "pending", "created_at": now - 400 * 86400},
                "prp-old": {"id": "prp-old", "status": "rejected", "updated_at": now - 400 * 86400},
            },
        }), encoding="utf-8")
        policy = PrunePolicy(
            runs_dir=self.runs,
            tmp_dirs=[self.tmp_scan],
            include_tmp=False,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=False,
            max_age_days=7.0,
        )
        applied = run_prune(policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        kinds = {item.kind for item in applied.items}
        self.assertIn("media", kinds)
        self.assertIn("evolve_queue", kinds)
        self.assertFalse(old_png.exists())
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(set(stored["proposals"]), {"prp-pending"})

    def test_stale_awaiting_closeout_expires_while_fresh_and_unmerged_stay_protected(self) -> None:
        db_path = self.root / "ledger.db"
        ledger = Ledger(db_path, self.runs)

        # 1. Fresh awaiting_closeout (< 14 days): stays protected.
        wt_fresh = self._make_linked_worktree("hflow-await-fresh", "hf-await-fresh")
        spec_fresh = ExecutionSpec("t1", "p", str(self.repo), "t1", "d", request_id="r-fresh")
        ledger.create_run(spec_fresh, run_id="run-await-fresh", base_sha="abc", resolved_mode="decompose")
        ledger.register_attempt("run-await-fresh", "t1", "att-fresh", runner="mock", work_dir=str(wt_fresh), branch="hf-await-fresh", status="completed")
        ledger.update_run_status("run-await-fresh", "awaiting_closeout")
        fresh_png = _write(self.runs / "run-await-fresh" / "artifacts" / "art" / "frame-0000.png", b"f" * 64)
        _backdate(fresh_png, days=30)

        # 2. Stale awaiting_closeout (> 14 days) with clean merged worktree: reclaimed.
        wt_stale_clean = self._make_linked_worktree("hflow-await-stale", "hf-await-stale")
        spec_stale = ExecutionSpec("t2", "p", str(self.repo), "t2", "d", request_id="r-stale")
        ledger.create_run(spec_stale, run_id="run-await-stale", base_sha="abc", resolved_mode="decompose")
        ledger.register_attempt("run-await-stale", "t2", "att-stale", runner="mock", work_dir=str(wt_stale_clean), branch="hf-await-stale", status="completed")
        ledger.update_run_status("run-await-stale", "awaiting_closeout")
        self._set_run_updated_at(db_path, "run-await-stale", "2020-01-01T00:00:00Z")
        stale_png = _write(self.runs / "run-await-stale" / "artifacts" / "art" / "frame-0000.png", b"s" * 64)
        _backdate(stale_png, days=30)

        # 3. Stale awaiting_closeout (> 14 days) WITH unique unmerged commit: worktree still kept!
        wt_stale_unmerged = self._make_linked_worktree("hflow-await-unmerged", "hf-await-unmerged")
        self._git("commit", "--allow-empty", "-qm", "keep me", cwd=wt_stale_unmerged)
        spec_unmerged = ExecutionSpec("t3", "p", str(self.repo), "t3", "d", request_id="r-unmerged")
        ledger.create_run(spec_unmerged, run_id="run-await-unmerged", base_sha="abc", resolved_mode="decompose")
        ledger.register_attempt("run-await-unmerged", "t3", "att-unmerged", runner="mock", work_dir=str(wt_stale_unmerged), branch="hf-await-unmerged", status="completed")
        ledger.update_run_status("run-await-unmerged", "awaiting_closeout")
        self._set_run_updated_at(db_path, "run-await-unmerged", "2020-01-01T00:00:00Z")

        policy = PrunePolicy(
            runs_dir=self.runs,
            tmp_dirs=[self.tmp_scan],
            include_tmp=True,
            include_media=True,
            include_scratch=True,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=False,
            include_evolve=False,
            max_age_days=7.0,
            tmp_max_age_hours=24.0,
            awaiting_closeout_max_age_days=14.0,
        )
        applied = run_prune(policy, ledger=ledger, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertIn("run-await-fresh", applied.skipped_active_runs)
        self.assertNotIn("run-await-stale", applied.skipped_active_runs)
        self.assertNotIn("run-await-unmerged", applied.skipped_active_runs)

        self.assertTrue(wt_fresh.is_dir())
        self.assertTrue(fresh_png.is_file())
        self.assertFalse(wt_stale_clean.exists())
        self.assertFalse(stale_png.exists())
        self.assertTrue(wt_stale_unmerged.is_dir())

        # Negative TTL disables awaiting_closeout expiration (infinite protection).
        disabled_ttl = PrunePolicy(
            runs_dir=self.runs,
            tmp_dirs=[self.tmp_scan],
            include_tmp=False,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=False,
            include_evolve=False,
            awaiting_closeout_max_age_days=-1.0,
        )
        kept_report = plan_prune(disabled_ttl, ledger=ledger)
        self.assertIn("run-await-unmerged", kept_report.skipped_active_runs)

    def test_untracked_aged_tmp_worktrees_are_safely_gced_and_fresh_or_unmerged_stay(self) -> None:
        db_path = self.root / "ledger.db"
        ledger = Ledger(db_path, self.runs)

        # 1. Aged untracked hf-verified-* worktree with no unmerged commits: removed cleanly.
        wt_aged_clean = self._make_linked_worktree("hflow-verified-old", "hf-verified-111111111111")
        _backdate(wt_aged_clean.parent, hours=48)

        # 2. Fresh untracked hf-verified-* worktree (< 24h): stays protected (in-flight).
        wt_fresh = self._make_linked_worktree("hflow-verified-new", "hf-verified-222222222222")

        # 3. Aged untracked worktree WITH unmerged commit: stays protected.
        wt_aged_unmerged = self._make_linked_worktree("hflow-integ-unmerged", "hf-integration-333333333333")
        self._git("commit", "--allow-empty", "-qm", "unmerged work", cwd=wt_aged_unmerged)
        _backdate(wt_aged_unmerged.parent, hours=48)

        # 4. Aged untracked worktree on unmanaged branch: stays protected.
        wt_unmanaged = self._make_linked_worktree("hflow-unmanaged", "feature/keep-branch")
        _backdate(wt_unmanaged.parent, hours=48)

        policy = PrunePolicy(
            runs_dir=self.runs,
            tmp_dirs=[self.tmp_scan],
            include_tmp=True,
            include_media=False,
            include_scratch=False,
            include_terminals=False,
            include_finished_terminals=False,
            include_rule_evidence=False,
            include_evolve=False,
            tmp_max_age_hours=24.0,
        )
        planned = plan_prune(policy, ledger=ledger)
        self.assertTrue(planned.ok, planned.errors)
        wt_items = [i for i in planned.items if i.kind == "git_worktree"]
        self.assertEqual([i.path for i in wt_items], [str(wt_aged_clean)])
        self.assertEqual(wt_items[0].run_id, "")
        self.assertIn("(untracked,", format_prune_report(planned))

        applied = run_prune(policy, ledger=ledger, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertFalse(wt_aged_clean.exists())
        self.assertFalse(wt_aged_clean.parent.exists())
        self.assertTrue(wt_fresh.is_dir())
        self.assertTrue(wt_aged_unmerged.is_dir())
        self.assertTrue(wt_unmanaged.is_dir())
        branches = self._git("for-each-ref", "--format=%(refname:short)", "refs/heads/").splitlines()
        self.assertNotIn("hf-verified-111111111111", branches)
        self.assertIn("hf-verified-222222222222", branches)
        self.assertIn("hf-integration-333333333333", branches)
        self.assertIn("feature/keep-branch", branches)

    def test_cli_prune_awaiting_closeout_days_flag(self) -> None:
        from hflow import cli

        parser = cli.build_parser()
        args = parser.parse_args(["prune", "--awaiting-closeout-days", "5.5"])
        self.assertEqual(args.awaiting_closeout_days, 5.5)
        policy = cli._prune_policy_from_args(args)
        self.assertEqual(policy.awaiting_closeout_max_age_days, 5.5)


_REAL_SUBPROCESS_RUN = subprocess.run


def _forbid_hc_subprocess(args, **kwargs):
    command = [str(part) for part in (args or [])]
    if command[:2] == ["getconf", "DARWIN_USER_TEMP_DIR"]:
        return _REAL_SUBPROCESS_RUN(args, **kwargs)
    raise AssertionError("hc must not run")


def _getconf_completed(stdout: str, *, returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(
        args=["getconf", "DARWIN_USER_TEMP_DIR"],
        returncode=returncode,
        stdout=stdout,
        stderr="",
    )


class DarwinUserTempDirTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_darwin_user_temp_dir_returns_absolute_getconf_path(self) -> None:
        target = self.root / "darwin-tmp"
        target.mkdir()
        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed(f"  {target}\n"),
        ) as run:
            result = _darwin_user_temp_dir()
        self.assertEqual(result, Path(str(target)))
        run.assert_called_once()
        args, kwargs = run.call_args
        self.assertEqual(args[0], ["getconf", "DARWIN_USER_TEMP_DIR"])
        self.assertEqual(kwargs.get("stdin"), subprocess.DEVNULL)
        self.assertTrue(kwargs.get("capture_output"))
        self.assertTrue(kwargs.get("text"))
        self.assertEqual(kwargs.get("timeout"), 2.0)
        self.assertFalse(kwargs.get("check"))

    def test_non_darwin_skips_getconf(self) -> None:
        with patch("hflow.prune.sys.platform", "linux"), patch(
            "hflow.prune.subprocess.run",
        ) as run:
            self.assertIsNone(_darwin_user_temp_dir())
            run.assert_not_called()

    def test_empty_protection_skips_getconf(self) -> None:
        ledger = Ledger(self.root / "ledger.db", self.root / "runs")
        worktree = self.root / "worktree"
        worktree.mkdir()
        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed(f"{self.root}\n"),
        ) as run:
            with guarded_worktree_remove_lock(worktree, ledger=ledger) as result:
                self.assertEqual(result, (True, ""))
            self.assertEqual(_build_protected_index([]), (set(), set()))
            self.assertEqual(_collect_protected_inodes([]), (set(), set()))
            run.assert_not_called()

    def test_getconf_timeout_returns_none(self) -> None:
        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.subprocess.run",
            side_effect=subprocess.TimeoutExpired(cmd=["getconf", "DARWIN_USER_TEMP_DIR"], timeout=2.0),
        ):
            self.assertIsNone(_darwin_user_temp_dir())

    def test_getconf_missing_returns_none(self) -> None:
        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.subprocess.run",
            side_effect=FileNotFoundError("getconf"),
        ):
            self.assertIsNone(_darwin_user_temp_dir())

    def test_getconf_nonzero_returns_none(self) -> None:
        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed("/var/folders/xx/T/\n", returncode=1),
        ):
            self.assertIsNone(_darwin_user_temp_dir())

    def test_getconf_blank_or_relative_output_returns_none(self) -> None:
        cases = ("", "   \n", "relative/tmp", "tmp/foo")
        for stdout in cases:
            with self.subTest(stdout=stdout), patch("hflow.prune.sys.platform", "darwin"), patch(
                "hflow.prune.subprocess.run",
                return_value=_getconf_completed(stdout),
            ):
                self.assertIsNone(_darwin_user_temp_dir())

    @unittest.skipUnless(sys.platform == "darwin", "requires macOS DARWIN_USER_TEMP_DIR")
    def test_overridden_tmpdir_still_includes_darwin_user_temp_dir(self) -> None:
        raw = subprocess.check_output(["getconf", "DARWIN_USER_TEMP_DIR"], text=True).strip()
        darwin = Path(raw).resolve()
        override = self.root / "override-tmp"
        override.mkdir()
        with patch("hflow.prune.tempfile.gettempdir", return_value=str(override)):
            roots = _default_tmp_dirs()
            broad = _broad_temp_roots()
        self.assertIn(override.resolve(), roots)
        self.assertIn(Path("/tmp").resolve(), roots)
        self.assertIn(darwin, roots)
        self.assertIn(darwin, broad)
        self.assertEqual(len(roots), len(set(roots)))

    def test_dedupes_when_darwin_dir_matches_tmpdir_or_tmp(self) -> None:
        override = self.root / "override-tmp"
        override.mkdir()
        resolved_override = override.resolve()
        tmp_resolved = Path("/tmp").resolve()

        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.tempfile.gettempdir", return_value=str(override),
        ), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed(f"{resolved_override}\n"),
        ):
            roots = _default_tmp_dirs()
        self.assertEqual(roots.count(resolved_override), 1)
        self.assertIn(tmp_resolved, roots)

        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.tempfile.gettempdir", return_value=str(override),
        ), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed("/tmp\n"),
        ):
            roots = _default_tmp_dirs()
            broad = _broad_temp_roots()
        self.assertEqual(roots.count(tmp_resolved), 1)
        self.assertIn(tmp_resolved, broad)

    @unittest.skipUnless(sys.platform == "darwin", "requires macOS /var -> /private/var")
    def test_dedupes_symlinked_var_and_private_var(self) -> None:
        raw = subprocess.check_output(["getconf", "DARWIN_USER_TEMP_DIR"], text=True).strip()
        via_var = Path(raw)
        via_private = via_var.resolve()
        self.assertNotEqual(str(via_var), str(via_private))
        with patch("hflow.prune.tempfile.gettempdir", return_value=str(via_private)), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed(f"{via_var}\n"),
        ):
            roots = _default_tmp_dirs()
            broad = _broad_temp_roots()
        self.assertEqual(roots.count(via_private), 1)
        self.assertIn(via_private, broad)

    def test_cleanup_scans_darwin_dir_when_tmpdir_overridden(self) -> None:
        darwin_root = self.root / "darwin-user-tmp"
        override = self.root / "override-tmp"
        darwin_root.mkdir()
        override.mkdir()
        aged = darwin_root / "hflow-orphan-aged"
        aged.mkdir()
        (aged / "pad.txt").write_text("aged", encoding="utf-8")
        _backdate(aged, hours=48)
        keep = override / "hflow-fresh"
        keep.mkdir()
        (keep / "pad.txt").write_text("fresh", encoding="utf-8")

        allowed = {darwin_root.resolve(), override.resolve()}

        def isolated_default_tmp_dirs() -> list[Path]:
            return [path for path in _default_tmp_dirs() if path in allowed]

        with patch("hflow.prune.sys.platform", "darwin"), patch(
            "hflow.prune.tempfile.gettempdir", return_value=str(override),
        ), patch(
            "hflow.prune.subprocess.run",
            return_value=_getconf_completed(f"{darwin_root}\n"),
        ):
            roots = _default_tmp_dirs()
            self.assertIn(darwin_root.resolve(), roots)
            self.assertIn(override.resolve(), roots)
            with patch("hflow.prune._default_tmp_dirs", side_effect=isolated_default_tmp_dirs):
                preview = cleanup_orphaned_tmp(max_age_hours=24, dry_run=True)
                self.assertIn("hflow-orphan-aged", {Path(path).name for path in preview["removed"]})
                self.assertTrue(aged.exists())
                applied = cleanup_orphaned_tmp(max_age_hours=24, dry_run=False)

        self.assertFalse(aged.exists())
        self.assertTrue(keep.is_dir())
        self.assertIn("hflow-orphan-aged", {Path(path).name for path in applied["removed"]})
        self.assertTrue(applied["ok"])


if __name__ == "__main__":
    unittest.main()
