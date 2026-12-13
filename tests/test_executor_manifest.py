"""Unit tests for declarative ExecutorManifest registry and safety guards."""

from __future__ import annotations

import unittest

from hflow import executor_manifest


class ExecutorManifestStubTests(unittest.TestCase):
    def test_builtin_six_clis_loaded(self) -> None:
        manifests = executor_manifest.load_executor_manifests()
        for cli in ("codex", "grok", "cursor-agent", "agy", "claude", "omp"):
            self.assertIn(cli, manifests)
            self.assertEqual(manifests[cli].source, "builtin")


if __name__ == "__main__":
    unittest.main()
