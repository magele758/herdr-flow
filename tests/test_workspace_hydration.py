"""Tests for CoW workspace hydration (APFS clonefile / Linux reflink / safe fallbacks)."""

from __future__ import annotations

import unittest

from hflow.workspace_hydration import (
    HYDRATION_MODES,
    HydrationPolicy,
    HydrationResult,
    is_forbidden_hydration_path,
    resolve_hydration_policy,
)


class WorkspaceHydrationContractTests(unittest.TestCase):
    def test_contract_defaults_and_forbidden_paths(self) -> None:
        self.assertIn("auto", HYDRATION_MODES)
        self.assertIn("cow", HYDRATION_MODES)
        self.assertIn("off", HYDRATION_MODES)
        policy = resolve_hydration_policy(".", mode="auto")
        self.assertIsInstance(policy, HydrationPolicy)
        self.assertEqual(policy.mode, "auto")
        self.assertTrue(is_forbidden_hydration_path(".env"))
        self.assertTrue(is_forbidden_hydration_path(".git/config"))
        self.assertFalse(is_forbidden_hydration_path("node_modules"))
        res = HydrationResult(mode="auto")
        self.assertEqual(res.cow_count, 0)
        self.assertEqual(res.hydrated_paths, [])


if __name__ == "__main__":
    unittest.main()
