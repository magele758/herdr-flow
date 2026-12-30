"""Retention and deletion safeguards for retro bundles and evolve backups."""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from hflow import evolve_loop
from hflow.prune import PruneItem, PrunePolicy, plan_prune, run_prune


def _tree(path: Path, days: int = 40, *, child: str = "payload", link: Path | None = None) -> Path:
    payload = path / child
    payload.parent.mkdir(parents=True, exist_ok=True)
    payload.write_bytes(b"x" * 1024)
    if link is not None:
        (payload.parent / "link").symlink_to(link)
    stamp = time.time() - days * 86400
    for entry in (path, *path.rglob("*")):
        if not entry.is_symlink():
            os.utime(entry, (stamp, stamp))
    return path


class PruneEvolveTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name).resolve()
        self.retros = self.home / "retros"
        self.backups = self.home / "evolve" / "backups"
        runs = self.home / "runs"
        runs.mkdir()
        self.policy = PrunePolicy(
            runs_dir=runs, include_tmp=False, include_media=False, include_scratch=False,
            include_terminals=False, include_finished_terminals=False, include_rule_evidence=False,
        )
        active = patch.object(evolve_loop, "active_backup_op_ids", return_value=set())
        mark = patch.object(evolve_loop, "mark_backup_pruned", return_value=True)
        self._active_patch = active
        self._mark_patch = mark
        self.active = active.start()
        self.addCleanup(active.stop)
        self.mark = mark.start()
        self.addCleanup(mark.stop)

    def retro(self, day: int) -> Path:
        return self.retros / f"retro-202501{day:02d}-120000-abc123"

    def test_default_dry_run_and_apply_keep_latest_five_even_when_expired(self) -> None:
        bundles = [_tree(self.retro(day), 50 - day) for day in range(1, 8)]
        dry = run_prune(self.policy)
        self.assertTrue(dry.ok, dry.errors)
        self.assertTrue(dry.dry_run)
        self.assertEqual([(item.kind, Path(item.path)) for item in dry.items],
                         [("retro_bundle", path) for path in bundles[:2]])
        self.assertTrue(all(path.is_dir() for path in bundles))

        applied = run_prune(self.policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertEqual(applied.deleted_count, 2)
        self.assertEqual(applied.reclaimed_bytes, 2048)
        self.assertEqual([path for path in bundles if path.exists()], bundles[2:])

    def test_budget_cannot_evict_latest_five_or_cross_ledger_homes(self) -> None:
        self.policy.runs_dir = None
        self.policy.retro_max_total_mb = 0
        other = self.home / "other"
        bundles = [_tree(self.retro(day), 10 - day) for day in range(1, 7)]
        protected = _tree(other / "retros" / self.retro(1).name)
        active = _tree(other / "evolve" / "backups" / "op-one")
        expired = _tree(self.backups / active.name)
        self.active.side_effect = lambda home: {active.name} if home == other else set()
        with patch.dict(os.environ, {"HFLOW_HOME": str(self.home), "HFLOW_LEDGER_DB": str(other / "db")}):
            result = run_prune(self.policy, apply=True)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.deleted_count, 2)
        self.assertEqual([p for p in bundles if p.exists()], bundles[1:])
        self.assertTrue(protected.is_dir())
        self.assertTrue(active.is_dir())
        self.assertFalse(expired.exists())
        self.mark.assert_called_once_with(self.home, expired.name)

    def test_custom_age_then_budget_evicts_oldest_survivor(self) -> None:
        self.policy.retro_keep_last = 0
        self.policy.retro_max_age_days = 10
        bundles = [_tree(self.retro(day), age) for day, age in enumerate((12, 8, 5, 1), 1)]
        self.assertEqual([Path(i.path) for i in plan_prune(self.policy).items], bundles[:1])
        self.policy.retro_max_total_mb = 2048 / (1024 * 1024)
        self.assertEqual([Path(i.path) for i in plan_prune(self.policy).items], bundles[:2])

    def test_invalid_names_and_worktree_directories_are_not_bundles(self) -> None:
        self.policy.retro_keep_last = 0
        protected = [
            _tree(self.retros / "retro-not-a-bundle"),
            _tree(self.retros / "retro-20250101-120000-xyz123"),
            _tree(self.retros / (self.retro(1).name + ".old")),
            _tree(self.retro(2), child="worktree/file"),
            _tree(self.retro(3), child="worktree-audit/file"),
            _tree(self.retro(5), child="review-snapshot-abc123/file"),
            _tree(self.retro(6), child="nested/worktree-fix/file"),
        ]
        valid = _tree(self.retro(4))
        result = run_prune(self.policy, apply=True)
        self.assertEqual([Path(i.path) for i in result.items], [valid])
        self.assertFalse(valid.exists())
        self.assertTrue(all(path.is_dir() for path in protected))

    def test_worktree_created_after_scan_blocks_deletion(self) -> None:
        self.policy.retro_keep_last = 0
        self.policy.include_terminals = True
        bundle = _tree(self.retro(1))

        def list_terminals() -> list[dict]:
            (bundle / "worktree-late").mkdir()
            return []

        result = run_prune(self.policy, apply=True, list_terminals_fn=list_terminals)
        self.assertEqual([Path(i.path) for i in result.items], [bundle])
        self.assertEqual(result.deleted_count, 0)
        self.assertTrue((bundle / "worktree-late").is_dir())
        self.assertTrue((bundle / "payload").is_file())

    def test_symlink_entries_and_nested_links_are_refused(self) -> None:
        self.policy.retro_keep_last = 0
        outside = _tree(self.home / "outside")
        linked = [self.retro(1), self.backups / "op-link"]
        nested = [self.retro(2), self.backups / "op-nested"]
        for entry, root in zip(linked, nested):
            _tree(root, child="sub/payload", link=outside)
            entry.symlink_to(outside, target_is_directory=True)
        result = run_prune(self.policy, apply=True)
        self.assertEqual(result.items, [])
        self.assertTrue(all(path.is_symlink() for path in linked))
        self.assertTrue(all((path / "sub/link").is_symlink() for path in nested))
        self.assertTrue((outside / "payload").is_file())
        self.mark.assert_not_called()

    def test_symlinked_retros_evolve_and_backups_parents_are_refused(self) -> None:
        self.policy.retro_keep_last = 0
        bundle = _tree(self.retro(1))
        backup = _tree(self.backups / "op-old")
        self.retros.rename(self.home / "outside-retros")
        self.retros.symlink_to(self.home / "outside-retros", target_is_directory=True)
        for parent in (self.backups, self.backups.parent):
            with self.subTest(parent=parent):
                outside = parent.rename(self.home / ("outside-" + parent.name))
                parent.symlink_to(outside, target_is_directory=True)
                self.assertEqual(run_prune(self.policy, apply=True).items, [])
                self.assertTrue((bundle / "payload").is_file())
                self.assertTrue((backup / "payload").is_file())
                self.mark.assert_not_called()
                parent.unlink()
                outside.rename(parent)

    def test_only_old_inactive_backup_is_deleted_then_recorded(self) -> None:
        expired = _tree(self.backups / "op-expired", 31)
        active = _tree(self.backups / "op-active", 45)
        recent = _tree(self.backups / "op-recent", 29)
        self.active.return_value = {active.name}
        queue = self.backups.parent / "queue.json"
        queue.write_bytes(b'{"proposals":[]}')
        dry = run_prune(self.policy)
        self.assertEqual([(i.kind, Path(i.path)) for i in dry.items], [("evolve_backup", expired)])
        self.assertTrue(expired.is_dir())
        self.mark.assert_not_called()

        def record(home: Path, op_id: str) -> bool:
            self.assertFalse(expired.exists())
            return True

        self.mark.side_effect = record
        applied = run_prune(self.policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertEqual(applied.deleted_count, 1)
        self.mark.assert_called_once_with(self.home, expired.name)
        self.assertTrue(active.is_dir())
        self.assertTrue(recent.is_dir())
        self.assertEqual(queue.read_bytes(), b'{"proposals":[]}')

    def test_apply_rejects_paths_outside_the_configured_storage_roots(self) -> None:
        foreign = _tree(self.home / "other" / "retros" / self.retro(1).name)
        misplaced = _tree(self.home / "other" / "backups" / "op-old")
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir()
        queue.write_bytes(b'{"dismissed":["keep"]}')
        items = [
            PruneItem("retro_bundle", str(foreign), 1024, 0, "retro_expired"),
            PruneItem("evolve_backup", str(misplaced), 1024, 0, "evolve_backup_expired"),
            PruneItem("evolve_backup", str(queue), 0, 0, "evolve_backup_expired"),
        ]
        with patch("hflow.prune._scan_evolve", return_value=items):
            result = run_prune(self.policy, apply=True)
        self.assertFalse(result.ok)
        self.assertEqual(result.deleted_count, 0)
        self.assertTrue(foreign.is_dir())
        self.assertTrue(misplaced.is_dir())
        self.assertEqual(queue.read_bytes(), b'{"dismissed":["keep"]}')
        self.mark.assert_not_called()

    def test_backup_becoming_active_after_scan_is_preserved(self) -> None:
        backup = _tree(self.backups / "op-old")
        self.active.side_effect = [set(), {backup.name}]
        result = run_prune(self.policy, apply=True)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.deleted_count, 0)
        self.assertTrue((backup / "payload").is_file())
        self.mark.assert_not_called()

    def test_symlinked_queue_blocks_backup_cleanup(self) -> None:
        backup = _tree(self.backups / "op-old")
        (self.backups.parent / "queue.json").symlink_to(self.home / "outside.json")
        result = run_prune(self.policy, apply=True)
        self.assertEqual(result.items, [])
        self.assertTrue(backup.is_dir())
        self.active.assert_not_called()
        self.mark.assert_not_called()

    def test_history_update_failure_reports_actual_reclaimed_space(self) -> None:
        backup = _tree(self.backups / "op-old")
        self.mark.side_effect = OSError("history read-only")
        result = run_prune(self.policy, apply=True)
        self.assertFalse(result.ok)
        self.assertFalse(backup.exists())
        self.assertEqual((result.deleted_count, result.reclaimed_bytes), (1, 1024))
        self.assertIn("history read-only", " ".join(result.errors))

    def test_failed_deletion_does_not_mark_backup_pruned(self) -> None:
        backup = _tree(self.backups / "op-old")
        with patch.object(Path, "rmdir", side_effect=OSError("busy")):
            result = run_prune(self.policy, apply=True)
        self.assertFalse(result.ok)
        self.assertEqual(result.deleted_count, 0)
        self.assertTrue(backup.is_dir())
        self.mark.assert_not_called()

    def test_unreadable_active_ids_fail_closed(self) -> None:
        backup = _tree(self.backups / "op-old")
        self.active.side_effect = OSError("unreadable queue")
        result = run_prune(self.policy, apply=True)
        self.assertFalse(result.ok)
        self.assertEqual(result.items, [])
        self.assertTrue((backup / "payload").is_file())
        self.mark.assert_not_called()

    def test_disable_switch_preserves_both_stores(self) -> None:
        self.policy.include_evolve = False
        self.policy.retro_keep_last = 0
        bundle = _tree(self.retro(1))
        backup = _tree(self.backups / "op-old")
        result = run_prune(self.policy, apply=True)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.items, [])
        self.assertTrue(bundle.is_dir())
        self.assertTrue(backup.is_dir())
        self.mark.assert_not_called()

    def test_real_queue_backup_prune_protects_active_and_records_pruned_history(self) -> None:
        import json

        self._active_patch.stop()
        self._mark_patch.stop()
        queue_path = self.home / "evolve" / "queue.json"
        queue_path.parent.mkdir(parents=True, exist_ok=True)
        queue_path.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-active": {"id": "prp-active", "status": "applied", "backup_op_id": "op-keep"},
                "prp-reverted": {"id": "prp-reverted", "status": "reverted", "backup_op_id": "op-drop"},
            },
            "backups": {
                "op-keep": {"op_id": "op-keep", "pruned": False},
                "op-drop": {"op_id": "op-drop", "pruned": False},
            },
        }), encoding="utf-8")
        keep_dir = _tree(self.backups / "op-keep")
        drop_dir = _tree(self.backups / "op-drop")
        result = run_prune(self.policy, apply=True)
        self.assertTrue(result.ok, result.errors)
        self.assertTrue(keep_dir.is_dir())
        self.assertFalse(drop_dir.exists())
        stored = json.loads(queue_path.read_text(encoding="utf-8"))
        self.assertFalse(stored["backups"]["op-keep"]["pruned"])
        self.assertTrue(stored["backups"]["op-drop"]["pruned"])
        self.assertTrue(stored["proposals"]["prp-reverted"]["undo_unavailable"])

    def _queue_file(self, payload: dict) -> Path:
        path = self.backups.parent / "queue.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    def test_evolve_queue_compaction_drops_expired_terminal_and_keeps_pending(self) -> None:
        now = time.time()
        queue = self._queue_file({
            "schema_version": 1,
            "proposals": {
                "prp-pending": {"id": "prp-pending", "status": "pending", "created_at": now - 400 * 86400},
                "prp-snoozed": {"id": "prp-snoozed", "status": "snoozed", "created_at": now - 400 * 86400},
                "prp-applying": {"id": "prp-applying", "status": "applying", "created_at": now - 400 * 86400},
                "prp-expired": {"id": "prp-expired", "status": "dismissed", "dismissed_at": now - 90 * 86400},
                "prp-fresh": {"id": "prp-fresh", "status": "applied", "applied_at": now - 86400},
            },
        })
        original = queue.read_bytes()

        dry = plan_prune(self.policy)
        self.assertEqual(
            [(item.kind, item.reason) for item in dry.items],
            [("evolve_queue", "evolve_queue_compacted")],
        )
        self.assertEqual(queue.read_bytes(), original)

        applied = run_prune(self.policy, apply=True)
        self.assertTrue(applied.ok, applied.errors)
        self.assertEqual(applied.deleted_count, 1)
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(
            set(stored["proposals"]),
            {"prp-pending", "prp-snoozed", "prp-applying", "prp-fresh"},
        )
        self.assertEqual(applied.reclaimed_bytes, applied.items[0].size_bytes)

    def test_evolve_queue_cap_keeps_newest_and_proposals_owning_live_backups(self) -> None:
        now = time.time()
        proposals = {
            f"prp-{index}": {
                "id": f"prp-{index}", "status": "dismissed",
                "dismissed_at": now - 60 * (index + 1),
            }
            for index in range(12)
        }
        proposals["prp-backed"] = {
            "id": "prp-backed", "status": "applied", "applied_at": now - 60 * 4_000,
            "backup_op_id": "op-live",
        }
        proposals["prp-pending"] = {"id": "prp-pending", "status": "pending"}
        self._queue_file({"schema_version": 1, "proposals": proposals})
        _tree(self.backups / "op-live", 1)
        self.policy.evolve_queue_keep_last = 3
        self.policy.evolve_queue_max_age_days = 1_000.0

        result = run_prune(self.policy, apply=True)
        self.assertTrue(result.ok, result.errors)
        stored = json.loads((self.backups.parent / "queue.json").read_text(encoding="utf-8"))
        self.assertEqual(
            set(stored["proposals"]),
            {"prp-0", "prp-1", "prp-2", "prp-backed", "prp-pending"},
        )

    def test_disable_switch_skips_evolve_queue_compaction(self) -> None:
        queue = self._queue_file({
            "schema_version": 1,
            "proposals": {"prp-old": {"id": "prp-old", "status": "applied", "applied_at": 1.0}},
        })
        original = queue.read_bytes()
        self.policy.include_evolve = False
        result = run_prune(self.policy, apply=True)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.items, [])
        self.assertEqual(queue.read_bytes(), original)
