"""Keep the English and Simplified Chinese READMEs in sync with shipped code."""

import argparse
import ast
import json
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

    def _details(self, filename, summary):
        sections = re.findall(
            rf"<summary><strong>{re.escape(summary)}</strong></summary>(.*?)</details>",
            self.readmes[filename], re.DOTALL,
        )
        self.assertEqual(len(sections), 1, f"{filename} needs one details section for {summary!r}")
        return sections[0]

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

    def _cli_choices(self, parser):
        return next(
            action.choices for action in parser._actions
            if isinstance(action, argparse._SubParsersAction)
        )

    def test_all_cli_subcommands_documented_in_both_readmes(self):
        top_cmds = self._cli_choices(cli.build_parser())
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

    def test_config_cli_inventory_and_settings_card(self):
        commands = self._cli_choices(self._cli_choices(cli.build_parser())["config"])
        for filename, reference, platform, count_pattern, card in (
            (
                "README.md", "## Reference", "### Adaptive model stack & visual Config Center",
                r"([0-9]+) config CLI subcommands", "Execution Profile (Balanced / Turbo)",
            ),
            (
                "README.zh-CN.md", "## 参考手册", "### 自适应模型栈与可视化配置中心",
                r"([0-9]+) 个 CLI 子命令", "执行性能档位（Balanced / Turbo）",
            ),
        ):
            with self.subTest(readme=filename):
                rows = re.findall(
                    r"^\|[^|\n]*\|\s*`hflow config`\s*\|([^|\n]+)\|$",
                    self._section(filename, reference), re.MULTILINE,
                )
                self.assertEqual(len(rows), 1, f"{filename} needs one Reference row for hflow config")
                documented = re.findall(r"`([a-z][a-z-]*)`", rows[0])
                self.assertCountEqual(documented, commands, f"{filename} Reference hflow config subcommands")
                self._assert_inventory_count(filename, count_pattern, len(commands), "config CLI subcommands")
                config_center = self._section(filename, platform)
                self.assertRegex(config_center, count_pattern, f"{filename} Config Center count")
                self._assert_documented(f"{filename} Config Center", (card,), config_center)

    def test_turbo_profile_flags_and_environment(self):
        flags = ("--turbo", "--profile", "--max-concurrent")
        env_vars = (contracts.ENV_HFLOW_PROFILE, contracts.ENV_HFLOW_TURBO)
        for filename, reference, turbo, env_summary, audit_depth in (
            (
                "README.md", "## Reference", "### Turbo Execution Profile",
                "Environment variables", "all audit depths",
            ),
            (
                "README.zh-CN.md", "## 参考手册", "### Turbo Execution Profile（本地全速执行档）",
                "环境变量", "全深度审计",
            ),
        ):
            with self.subTest(readme=filename):
                for heading, tokens in ((reference, flags), (turbo, (*flags, *env_vars, "hflow config set-profile turbo"))):
                    section = self._section(filename, heading)
                    for token in tokens:
                        pattern = rf"(?<![\w-]){re.escape(token)}(?![\w-])"
                        self.assertIsNotNone(
                            re.search(pattern, section, re.ASCII), f"{filename} {heading} is missing {token!r}",
                        )
                env_section = self._details(filename, env_summary)
                for variable in (*env_vars, "HFLOW_INTERNAL_MULTI_AGENT"):
                    self.assertRegex(env_section, rf"(?m)^\| `{variable}` \|", f"{filename} environment row")
                multi_agent = re.search(r"(?m)^\| `HFLOW_INTERNAL_MULTI_AGENT` \|[^\n]+", env_section)
                self._assert_documented(
                    f"{filename} HFLOW_INTERNAL_MULTI_AGENT row", ("Turbo", "`simple`", audit_depth),
                    multi_agent.group(),
                )

    def test_research_and_formal_verification_documented_in_both_readmes(self):
        set_research_parser = self._cli_choices(
            self._cli_choices(cli.build_parser())["config"]
        )["set-research"]
        implemented_flags = sorted(
            opt
            for action in set_research_parser._actions
            for opt in action.option_strings
            if opt.startswith("--") and opt != "--help"
        )
        self.assertTrue(implemented_flags, "Expected CLI flags on hflow config set-research")
        for filename, reference, env_summary, context_marker, research_dir_prohibition, paren_re in (
            (
                "README.md",
                "## Reference",
                "Environment variables",
                "frontmatter/metadata",
                "foreign `--repo` and `--research-dir` rejected exit `3`",
                r"`set-research`\s*\(([^)]+)\)",
            ),
            (
                "README.zh-CN.md",
                "## 参考手册",
                "环境变量",
                "frontmatter/元数据",
                "跨仓 `--repo` 与 `--research-dir` 返回退出码 `3`",
                r"`set-research`（([^）]+)）",
            ),
        ):
            with self.subTest(readme=filename):
                ref_section = self._section(filename, reference)
                self._assert_documented(
                    f"{filename} {reference}",
                    ("`hflow research`", research_dir_prohibition),
                    ref_section,
                )
                flag_match = re.search(paren_re, ref_section)
                self.assertIsNotNone(flag_match, f"{filename} is missing set-research flag list")
                documented_flags = re.findall(r"`(--[a-z][a-z0-9-]*)`", flag_match.group(1))
                self.assertCountEqual(
                    documented_flags,
                    implemented_flags,
                    f"{filename} set-research flags must match parser exactly",
                )
                research_rows = re.findall(
                    r"^\|[^|\n]*\|\s*`hflow research`\s*\|([^|\n]+)\|$",
                    ref_section,
                    re.MULTILINE,
                )
                self.assertEqual(len(research_rows), 1, f"{filename} needs one Reference row for hflow research")
                research_cell = research_rows[0]
                research_subparsers = self._cli_choices(self._cli_choices(cli.build_parser())["research"])
                shared_flags = {"--repo", "--research-dir", "--json"}
                shared_clause_re = (
                    r"coordinator supports\s+([^)]+)\)"
                    if filename == "README.md"
                    else r"主控支持([^）]+)）"
                )
                shared_match = re.search(shared_clause_re, research_cell)
                self.assertIsNotNone(shared_match, f"{filename} is missing hflow research shared flags clause")
                documented_shared = re.findall(r"`(--[a-z][a-z0-9-]*)`", shared_match.group(1))
                self.assertCountEqual(
                    documented_shared,
                    sorted(shared_flags),
                    f"{filename} hflow research shared flags must match {sorted(shared_flags)}",
                )
                sub_pattern = (
                    r"`([a-z][a-z-]*(?:\s+<[^>]+>)?)`\s*\(([^)]+)\)"
                    if filename == "README.md"
                    else r"`([a-z][a-z-]*(?:\s+<[^>]+>)?)`（([^）]+)）"
                )
                sub_matches = re.findall(sub_pattern, research_cell)
                sub_headers = [header for header, _ in sub_matches]
                sub_names = [header.split()[0] for header in sub_headers]
                self.assertEqual(
                    len(sub_names),
                    len(set(sub_names)),
                    f"{filename} hflow research must not repeat subcommands: {sub_names}",
                )
                self.assertCountEqual(
                    sub_names,
                    list(research_subparsers.keys()),
                    f"{filename} hflow research subcommands must match parser exactly",
                )
                sub_header_by_name = {header.split()[0]: header for header in sub_headers}
                sub_blocks = {header.split()[0]: body for header, body in sub_matches}
                all_expected_flags = sorted({
                    opt
                    for subp in research_subparsers.values()
                    for action in subp._actions
                    for opt in action.option_strings
                    if opt.startswith("--") and opt != "--help"
                })
                all_documented_row_flags = sorted(set(re.findall(r"`(--[a-z][a-z0-9-]*)`", research_cell)))
                self.assertCountEqual(
                    all_documented_row_flags,
                    all_expected_flags,
                    f"{filename} hflow research full-row flags must match parser exactly",
                )
                for sub_name, sub_parser in research_subparsers.items():
                    expected_positionals = [
                        f"<{action.dest}>"
                        for action in sub_parser._actions
                        if not action.option_strings and action.dest != "help"
                    ]
                    expected_header = " ".join([sub_name, *expected_positionals])
                    self.assertEqual(
                        sub_header_by_name[sub_name],
                        expected_header,
                        f"{filename} hflow research {sub_name} positional args must match parser",
                    )
                    expected_sub_flags = sorted({
                        opt
                        for action in sub_parser._actions
                        for opt in action.option_strings
                        if opt.startswith("--") and opt != "--help"
                    })
                    self.assertTrue(
                        shared_flags.issubset(expected_sub_flags),
                        f"Parser for hflow research {sub_name} must actually support all shared flags {sorted(shared_flags)}",
                    )
                    documented_specific = re.findall(r"`(--[a-z][a-z0-9-]*)`", sub_blocks[sub_name])
                    self.assertCountEqual(
                        sorted(set(documented_specific) | shared_flags),
                        expected_sub_flags,
                        f"{filename} hflow research {sub_name} full flag set must match parser exactly",
                    )
                    self.assertCountEqual(
                        documented_specific,
                        sorted(set(expected_sub_flags) - shared_flags),
                        f"{filename} hflow research {sub_name} specific flags must match parser exactly",
                    )
                promote_topic_action = next(
                    (a for a in research_subparsers["promote"]._actions if "--topic" in a.option_strings),
                    None,
                )
                self.assertIsNotNone(promote_topic_action)
                self.assertTrue(
                    bool(promote_topic_action.required),
                    "hflow research promote --topic must be required in parser",
                )
                req_topic_token = "required `--topic`" if filename == "README.md" else "必填 `--topic`"
                self.assertIn(req_topic_token, sub_blocks["promote"])
                self._assert_documented(
                    filename, ("`research.topic_slug`", "`topicSlug`"), self.readmes[filename],
                )
                env_section = self._details(filename, env_summary)
                for variable in (contracts.ENV_HFLOW_RESEARCH_DIR, contracts.ENV_HFLOW_RESEARCH_CONTEXT):
                    self.assertRegex(
                        env_section, rf"(?m)^\| `{variable}` \|", f"{filename} is missing the {variable} row",
                    )
                ctx_row = re.search(rf"(?m)^\| `{contracts.ENV_HFLOW_RESEARCH_CONTEXT}` \|[^\n]+", env_section)
                self.assertIsNotNone(ctx_row)
                self.assertIn(context_marker, ctx_row.group())
                self.assertNotIn("INDEX.md", ctx_row.group())
                self._assert_documented(filename, ("`make test-formal`",), self.readmes[filename])

    def test_decompose_local_ceiling_and_parallel_defaults(self):
        balanced_default = contracts.DEFAULT_MAX_CONCURRENT_JOBS
        turbo_default = contracts.TURBO_DEFAULT_MAX_CONCURRENT_JOBS
        concurrency_range = f"{contracts.MIN_CONCURRENT_JOBS}–{contracts.MAX_CONCURRENT_JOBS}"
        for filename, summary_pattern, parallel_label in (
            (
                "README.md", r"up to ([0-9]+) concurrent jobs per host", "Parallel implementation",
            ),
            (
                "README.zh-CN.md", r"单机最高\s*([0-9]+)\s*路", "并行施工",
            ),
        ):
            with self.subTest(readme=filename):
                self._assert_inventory_count(filename, summary_pattern, contracts.MAX_CONCURRENT_JOBS, "jobs per host")
                self.assertRegex(
                    self.readmes[filename], rf"(?m)^<summary><strong>decompose[^\n]+{summary_pattern}",
                    f"{filename} decompose summary must document the per-host ceiling",
                )
                parallel = re.search(rf"(?m)^\| \*\*{parallel_label}\*\* \|[^\n]+", self.readmes[filename])
                self.assertIsNotNone(parallel, f"{filename} is missing its parallel implementation row")
                self._assert_documented(
                    f"{filename} parallel implementation row",
                    (f"**{balanced_default}**", f"**{turbo_default}**", f"**{concurrency_range}**"),
                    parallel.group(),
                )

    def test_machine_local_execution_profile_schema(self):
        turbo_defaults = contracts.execution_profile_config(config={})
        # The profile selector and immutable guards are not editable Turbo fields.
        for key in ("profile", "local_only", "allow_fast_models"):
            del turbo_defaults[key]
        for filename, summary in (
            ("README.md", "Machine-local <code>$HFLOW_HOME/config.json</code> schema"),
            ("README.zh-CN.md", "本机 <code>$HFLOW_HOME/config.json</code> 配置结构"),
        ):
            with self.subTest(readme=filename):
                blocks = re.findall(r"```json\n(.*?)\n```", self._details(filename, summary), re.DOTALL)
                self.assertEqual(len(blocks), 1, f"{filename} needs one machine-local configuration example")
                config = json.loads(blocks[0])
                self.assertEqual(
                    config.get("execution_profile"), contracts.DEFAULT_EXECUTION_PROFILE,
                    f"{filename} config.json execution_profile default",
                )
                self.assertEqual(config.get("turbo"), turbo_defaults, f"{filename} config.json turbo defaults")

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
        )
        for filename, readme in self.readmes.items():
            for capability in capabilities:
                with self.subTest(readme=filename, capability=capability):
                    pattern = rf"(?<![\w-]){re.escape(capability)}(?![\w-])"
                    self.assertIsNotNone(
                        re.search(pattern, readme, re.ASCII), f"{filename} is missing {capability!r}",
                    )

    def test_quality_first_gates_documented_in_both_readmes(self):
        tokens = (
            "quality_gated",
            "best_of_all",
            "--speculative-repair-mode",
            "--speculative-repair-min-score",
            "--min-race-quality-score",
            "--min-quality-reliability",
            "speculative.audited",
            "speculative.rejected",
        )
        for filename, readme in self.readmes.items():
            for token in tokens:
                with self.subTest(readme=filename, token=token):
                    pattern = rf"(?<![\w-]){re.escape(token)}(?![\w-])"
                    self.assertIsNotNone(
                        re.search(pattern, readme, re.ASCII),
                        f"{filename} is missing {token!r}",
                    )

    def test_sre_webhook_notify_on_doctor_key_is_synced(self):
        wrong = "compute_pool.notify_on_doctor"
        right = "sre_webhook.notify_on_doctor"
        for filename, readme in self.readmes.items():
            with self.subTest(readme=filename):
                self.assertNotIn(wrong, readme, f"{filename} must not document {wrong}")
                self.assertIn(right, readme, f"{filename} must document {right}")
