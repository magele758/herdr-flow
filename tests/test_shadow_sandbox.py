"""Unit tests for macOS shadow sandbox probe runner."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from hflow import shadow_sandbox


class ShadowSandboxStubTests(unittest.TestCase):
    def test_build_shadow_env_isolates_home(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            env = shadow_sandbox.build_shadow_env("codex", root, base_env={"PATH": "/usr/bin"})
            self.assertEqual(env["HOME"], str(root))
            self.assertEqual(env["TMPDIR"], str(root / "tmp"))


if __name__ == "__main__":
    unittest.main()
