"""Repository-wide generalization, privacy, stdlib-only, and bundle completeness guards."""

from __future__ import annotations

import ast
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import unittest

from hflow import selftest

ROOT = Path(__file__).resolve().parent.parent
SRC_HFLOW = ROOT / "src" / "hflow"
FIXTURES_DIR = ROOT / "tests" / "fixtures" / "incidents"
BUILD_SCRIPT = ROOT / "scripts" / "build.py"

_BINARY_EXTS = frozenset({
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".pdf",
    ".db", ".db-wal", ".db-shm", ".sqlite", ".pyc", ".pyo", ".so", ".dylib",
})


def _repo_text_files() -> list[Path]:
    """List all tracked + non-ignored untracked repo text files."""
    proc = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "--cached", "--others", "--exclude-standard"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        rel_paths = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    else:
        rel_paths = [str(p.relative_to(ROOT)) for p in ROOT.rglob("*") if p.is_file() and ".git" not in p.parts]
    files: list[Path] = []
    for rel in sorted(set(rel_paths)):
        path = ROOT / rel
        if not path.is_file():
            continue
        if path.suffix.lower() in _BINARY_EXTS:
            continue
        if rel.startswith("dist/"):
            continue
        files.append(path)
    return files


def _load_build_module():
    spec = importlib.util.spec_from_file_location("hflow_build_script", BUILD_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class GeneralizationGuardTests(unittest.TestCase):
    def test_tracked_files_have_no_privacy_or_generalization_leaks(self) -> None:
        failures: list[str] = []
        for path in _repo_text_files():
            rel = path.relative_to(ROOT).as_posix()
            text = path.read_text(encoding="utf-8", errors="replace")
            allow_placeholders = rel.startswith("tests/") and not rel.startswith("tests/fixtures/incidents/")
            violations = selftest.assert_privacy_clean(
                text, strict=True, allow_test_placeholders=allow_placeholders,
            )
            if violations:
                failures.append(f"{rel}: {', '.join(violations[:5])}")
        self.assertEqual(failures, [], "Privacy/generalization leaks found:\n" + "\n".join(failures))

    def test_incident_fixtures_are_strictly_redacted(self) -> None:
        fixtures = sorted(FIXTURES_DIR.glob("*.json"))
        self.assertGreaterEqual(len(fixtures), 3, "Expected at least 3 seeded incident fixtures")
        for path in fixtures:
            with self.subTest(fixture=path.name):
                raw = path.read_text(encoding="utf-8")
                violations = selftest.assert_privacy_clean(raw, strict=True, allow_test_placeholders=False)
                self.assertEqual(violations, [], f"Fixture {path.name} failed privacy check: {violations}")
                data = json.loads(raw)
                for req_key in ("schema_version", "category", "fingerprint", "excerpt_redacted", "expected_detector"):
                    self.assertIn(req_key, data, f"Fixture {path.name} missing key {req_key}")

    def test_src_modules_are_stdlib_only(self) -> None:
        src_files = sorted(SRC_HFLOW.glob("*.py"))
        self.assertTrue(src_files)
        local_stems = {p.stem for p in src_files}
        allowed_top = set(sys.stdlib_module_names) | {"tomllib", "hflow"} | local_stems
        third_party: list[str] = []
        for path in src_files:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".", 1)[0]
                        if top not in allowed_top:
                            third_party.append(f"{path.name}:{node.lineno} imports {alias.name}")
                elif isinstance(node, ast.ImportFrom):
                    if node.level > 0:
                        continue
                    if node.module:
                        top = node.module.split(".", 1)[0]
                        if top not in allowed_top:
                            third_party.append(f"{path.name}:{node.lineno} imports from {node.module}")
        self.assertEqual(third_party, [], "Non-stdlib imports in src/hflow:\n" + "\n".join(third_party))

    def test_bundle_modules_complete(self) -> None:
        build = _load_build_module()
        modules = tuple(build.MODULES)
        src_stems = {p.stem for p in SRC_HFLOW.glob("*.py")}
        self.assertEqual(len(modules), len(set(modules)), "Duplicate entries in scripts/build.py:MODULES")
        self.assertEqual(modules[0], "__init__", "scripts/build.py:MODULES must start with '__init__'")
        self.assertEqual(modules[-1], "cli", "scripts/build.py:MODULES must end with 'cli'")
        self.assertEqual(
            set(modules),
            src_stems,
            f"scripts/build.py:MODULES mismatch: missing={sorted(src_stems - set(modules))}, "
            f"extra={sorted(set(modules) - src_stems)}",
        )

    def test_no_shell_timeout_binary_in_src(self) -> None:
        offenders: list[str] = []
        for path in sorted(SRC_HFLOW.glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("run", "Popen", "check_output", "check_call"):
                    if node.args and isinstance(node.args[0], (ast.List, ast.Tuple)) and node.args[0].elts:
                        first = node.args[0].elts[0]
                        if isinstance(first, ast.Constant) and first.value == "timeout":
                            offenders.append(f"{path.name}:{node.lineno}")
        self.assertEqual(offenders, [], f"Shell `timeout` binary invoked in: {offenders}")

    def test_privacy_scanner_catches_synthetic_leaks_and_allows_safe_patterns(self) -> None:
        # Dynamically assembled dirty inputs so this file contains no raw forbidden literals.
        dirty_samples = {
            "macos_home": "path=" + "/Users/" + "jdoe/repo",
            "linux_home": "path=" + "/home/" + "jdoe/repo",
            "win_home": "path=" + "C:\\Users\\" + "jdoe\\repo",
            "rfc1918_10": "ssh " + "10.0." + "1.25",
            "rfc1918_192": "host=" + "192.168." + "1.10",
            "tailscale_ip": "node=" + "100.64." + "5.9",
            "ts_domain": "host=box." + "ts." + "net",
            "internal_domain": "api.dev." + "corp",
            "host_alias": "jump=" + "cq" + "jump",
            "ssh_ip": "admin@" + "203.0." + "113.7",
            "webhook": "https://" + "open." + "feishu.cn/open-apis/bot/v2/hook/" + "abc12345",
            "secret_sk": "key=" + "sk" + "-1234567890abcdefghij",
            "secret_ghp": "tok=" + "ghp" + "_1234567890abcdefghij1234",
            "gateway": "model=" + "corpgw" + "/" + "anthropic/claude-opus-5",
            "gateway_family_seg": "model=" + "corpgw" + "/" + "grok/grok-4.7-build-fast@500k",
            "personal_email": "alice@" + "company-real" + ".io",
        }
        for label, sample in dirty_samples.items():
            with self.subTest(dirty=label):
                found = selftest.assert_privacy_clean(sample, strict=True, allow_test_placeholders=False)
                self.assertTrue(found, f"Scanner failed to catch {label}: {sample!r}")

        safe_samples = [
            'home() { return "/test/home/.herdr"; }',
            "http://127.0.0.1:8080/api/snapshot",
            "omp:openrouter/deepseek/deepseek-v4",
            "huggingface/zai-org/GLM-5.3",
            "test@example.com",
            "<HOME>/<PATH> <REDACTED_SECRET> <GATEWAY>/anthropic/claude-opus-5",
        ]
        for sample in safe_samples:
            with self.subTest(safe=sample):
                found = selftest.assert_privacy_clean(sample, strict=True, allow_test_placeholders=False)
                self.assertEqual(found, [], f"False positive on safe sample {sample!r}: {found}")

        # Test placeholders allowed ONLY when allow_test_placeholders=True
        placeholder_home = 'path = "' + "/home/" + 'worker/.hflow-worktrees/project"'
        placeholder_gw = "gateway/vendor/claude-opus-5"
        self.assertEqual(selftest.assert_privacy_clean(placeholder_home, allow_test_placeholders=True), [])
        self.assertTrue(selftest.assert_privacy_clean(placeholder_home, allow_test_placeholders=False))
        self.assertEqual(selftest.assert_privacy_clean(placeholder_gw, allow_test_placeholders=True), [])
        self.assertTrue(selftest.assert_privacy_clean(placeholder_gw, allow_test_placeholders=False))

    def test_all_headless_subprocess_calls_bind_stdin_or_input(self) -> None:
        """Prevent headless subprocesses from hanging indefinitely on inherited stdin."""
        unguarded: list[str] = []
        for path in sorted(SRC_HFLOW.glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                fn = node.func
                is_subproc = (
                    isinstance(fn, ast.Attribute)
                    and fn.attr in ("run", "Popen")
                    and isinstance(fn.value, ast.Name)
                    and fn.value.id == "subprocess"
                )
                if not is_subproc:
                    continue
                kw_names = {kw.arg for kw in node.keywords}
                if not (kw_names & {"stdin", "input"}) and None not in kw_names:
                    unguarded.append(f"{path.name}:{node.lineno}: subprocess.{fn.attr}")
        self.assertEqual(
            unguarded,
            [],
            f"Headless subprocess calls must set stdin=subprocess.DEVNULL or input=...: {unguarded}",
        )


if __name__ == "__main__":
    unittest.main()
