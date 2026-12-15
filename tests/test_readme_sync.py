"""Keep the English and Simplified Chinese READMEs in sync with shipped code."""

import argparse
import ast
from pathlib import Path
import re
import sys
import unittest


ROOT = Path(__file__).resolve().parents[1]

try:
    from hflow import cli, contracts
except ModuleNotFoundError as exc:
    if exc.name != "hflow":
        raise
    # Plain unittest can also run from a checkout without PYTHONPATH.
    sys.path.insert(0, str(ROOT / "src"))
    try:
        from hflow import cli, contracts
    finally:
        sys.path.pop(0)


class ReadmeSyncTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.readmes = {
            name: (ROOT / name).read_text(encoding="utf-8")
            for name in ("README.md", "README.zh-CN.md")
        }

    def _section(self, filename, heading):
        readme = self.readmes[filename]
        start = re.search(rf"^{re.escape(heading)}[ \t]*$", readme, re.MULTILINE)
        self.assertIsNotNone(start, f"{filename} is missing the heading {heading!r}")
        level = len(heading.split()[0])
        next_heading = rf"^#{{1,{level}}}[ \t]"
        return re.split(next_heading, readme[start.end():], maxsplit=1, flags=re.MULTILINE)[0]

    def _assert_documented(self, where, items, text):
        missing = sorted(item for item in items if item not in text)
        if missing:
            self.fail(f"{where} is missing {', '.join(missing)}")

    def _assert_inventory_count(self, filename, pattern, expected, inventory):
        counts = sorted({int(count) for count in re.findall(pattern, self.readmes[filename])})
        self.assertEqual(
            counts, [expected],
            f"{filename} must document {expected} {inventory} (found counts {counts})",
        )

    def test_all_cli_subcommands_documented_in_both_readmes(self):
        parser = cli.build_parser()
        subparsers = next(
            action for action in parser._actions if isinstance(action, argparse._SubParsersAction)
        )
        top_cmds = subparsers.choices
        for filename, heading, label in (
            ("README.md", "## Reference", r"All ([0-9]+) CLI commands"),
            ("README.zh-CN.md", "## 参考手册", r"全部 ([0-9]+) 个 CLI 命令"),
        ):
            with self.subTest(readme=filename):
                reference = self._section(filename, heading)
                summary = rf"<summary>\s*(?:<strong>\s*)?{label}\s*(?:</strong>\s*)?</summary>"
                counts = [int(count) for count in re.findall(summary, reference)]
                self.assertEqual(
                    counts, [len(top_cmds)],
                    f"{filename} needs one Reference summary reporting {len(top_cmds)} CLI commands "
                    f"(found counts {counts})",
                )
                self._assert_documented(
                    filename, (f"`hflow {cmd}`" for cmd in top_cmds), self.readmes[filename],
                )

    def test_worker_airlock_control_plane_commands_documented(self):
        for filename, heading in (
            ("README.md", "### The Worker CLI Airlock (`HFLOW_WORKER=1`)"),
            ("README.zh-CN.md", "### Worker CLI 气闸（`HFLOW_WORKER=1`）"),
        ):
            with self.subTest(readme=filename):
                airlock = self._section(filename, heading)
                self._assert_documented(
                    f"The Worker CLI airlock section of {filename}",
                    (f"`{cmd}`" for cmd in contracts.CONTROL_PLANE_COMMANDS), airlock,
                )

    def test_ledger_tables_and_count_documented(self):
        ledger = (ROOT / "src/hflow/ledger.py").read_text(encoding="utf-8")
        tables = set(re.findall(
            r"^[ \t]*CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([a-z_][a-z_0-9]*)\s*\(",
            ledger, flags=re.IGNORECASE | re.MULTILINE,
        ))
        self.assertTrue(tables, "No CREATE TABLE IF NOT EXISTS statements found in src/hflow/ledger.py")
        for filename, pattern in (
            ("README.md", r"([0-9]+) tables\b"),
            ("README.zh-CN.md", r"([0-9]+) 张表"),
        ):
            with self.subTest(readme=filename):
                self._assert_inventory_count(filename, pattern, len(tables), "ledger tables")
                self._assert_documented(
                    filename, (f"`{table}`" for table in tables), self.readmes[filename],
                )

    def test_bundled_modules_and_mods_documented(self):
        build_script = ROOT / "scripts/build.py"
        tree = ast.parse(build_script.read_text(encoding="utf-8"), filename="scripts/build.py")
        modules = next((
            ast.literal_eval(node.value)
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "MODULES" for target in node.targets)
        ), ())
        self.assertTrue(modules, "Expected a nonempty literal MODULES inventory in scripts/build.py")
        mod_paths = [f"mods/{path.name}/" for path in (ROOT / "mods").iterdir() if path.is_dir()]
        for filename, pattern in (
            ("README.md", r"([0-9]+) pure-stdlib modules\b"),
            ("README.zh-CN.md", r"([0-9]+) 个纯标准库模块"),
        ):
            with self.subTest(readme=filename):
                self._assert_inventory_count(filename, pattern, len(modules), "bundled modules")
                readme = self.readmes[filename]
                filenames = set(re.findall(r"(?<![\w.-])[\w-]+\.py(?![\w.-])", readme, re.ASCII))
                self._assert_documented(filename, (f"{name}.py" for name in modules), filenames)
                self._assert_documented(filename, mod_paths, readme)

    def test_key_recent_capabilities_documented_in_both_readmes(self):
        capabilities = (
            "hflow deliver", "Release Judge", "hflow executors", "hflow models diff",
            "--sandbox", "FIRST_COMPLETED", "HFlow Workers", "hflow config set-delivery",
            "hflow rules init-delivery", "hflow config set-view",
            "hflow config set-profile", "--turbo",
        )
        for filename, readme in self.readmes.items():
            for capability in capabilities:
                with self.subTest(readme=filename, capability=capability):
                    pattern = rf"(?<![\w-]){re.escape(capability)}(?![\w-])"
                    self.assertIsNotNone(
                        re.search(pattern, readme, re.ASCII), f"{filename} is missing {capability!r}",
                    )
