"""Check the published operating rules against the frozen v3 contract."""

import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
try:
    from hflow.contracts import (
        CONTROL_PLANE_COMMANDS,
        EXIT_FORBIDDEN,
        FORMATION_MODES,
        SHORTCUT_MODES,
        WORKER_DATA_PLANE_COMMANDS,
    )
except ModuleNotFoundError as exc:
    if exc.name != "hflow":
        raise
    # Plain unittest can also run from a checkout without PYTHONPATH.
    sys.path.insert(0, str(ROOT / "src"))
    try:
        from hflow.contracts import (
            CONTROL_PLANE_COMMANDS,
            EXIT_FORBIDDEN,
            FORMATION_MODES,
            SHORTCUT_MODES,
            WORKER_DATA_PLANE_COMMANDS,
        )
    finally:
        sys.path.pop(0)


DOC_PATHS = ("skill/SKILL.md", "rules/AGENTS.md")
# contracts.py defines top-level command names. The briefing policy also
# restricts which subcommands and forms of those commands a Worker may use.
WORKER_FORMS = {
    "mention", "note add", "note next", "wait --for ...", "artifact add",
    "artifact list", "verdict submit", "verdict show", "board show", "status",
    "research list", "research show",
}


class SkillRulesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docs = {path: (ROOT / path).read_text(encoding="utf-8") for path in DOC_PATHS}

    def policy_entries(self, doc, label, *, suffix=""):
        lines = re.findall(rf"^- \*\*{label}\*\*：([^。]+){suffix}", doc, re.MULTILINE)
        self.assertEqual(len(lines), 1, f"Expected exactly one {label} list")
        entries = re.findall(r"`([^`]+)`", lines[0])
        self.assertEqual(len(entries), len(set(entries)), f"Duplicate {label} entry")
        return set(entries)

    def test_formation_definitions(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                rows = re.findall(r"^\| `([a-z]+)` \|", doc, re.MULTILINE)
                if path == "rules/AGENTS.md":
                    self.assertRegex(doc, r"`auto` 让主控按下表自动选模")
                    rows.append("auto")
                self.assertCountEqual(rows, FORMATION_MODES)

    def test_only_five_shortcuts(self):
        shortcuts = re.findall(
            r"^\| `([a-z]+)` \|[^|]+\| `hflow \1` \|",
            self.docs["skill/SKILL.md"],
            re.MULTILINE,
        )
        self.assertCountEqual(shortcuts, SHORTCUT_MODES)

    def test_worker_data_plane_is_exact(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                entries = self.policy_entries(doc, "受控数据面")
                self.assertTrue(all(entry.startswith("hflow ") for entry in entries))
                forms = {entry.removeprefix("hflow ") for entry in entries}
                self.assertEqual(forms, WORKER_FORMS)
                self.assertEqual({form.split()[0] for form in forms}, WORKER_DATA_PLANE_COMMANDS)

    def test_worker_denials_are_exact(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertEqual(self.policy_entries(doc, "禁用控制面"), CONTROL_PLANE_COMMANDS)
                self.assertEqual(
                    self.policy_entries(doc, "禁用数据面子操作", suffix="；"),
                    {"board apply", "verdict compare", "research init", "research index", "research promote"},
                )
                self.assertIn(f"退出码为 `{EXIT_FORBIDDEN}`", doc)

    def test_project_research_persistence_is_documented(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("[项目内研究文档沉淀规范]", doc)
                self.assertIn("`docs/research`", doc)
                self.assertIn("`HFLOW_RESEARCH_CONTEXT`", doc)

    def test_worker_identity_and_no_blanket_ban(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                for identity in ("HFLOW_WORKER=1", "HFLOW_RUN_ID", "HFLOW_TASK_ID", "HFLOW_ATTEMPT_ID"):
                    self.assertIn(f"`{identity}`", doc)
                self.assertIn("简报要求时", doc)
                self.assertIn("严禁伪造身份或跨 run 操作", doc)
                self.assertNotRegex(
                    doc,
                    r"(?:严禁|禁止|不得)(?:调用|执行|运行|使用)(?:任何)?\s*`?hflow`?(?=\s*[。；！.!]|$)"
                    r"|(?i:workers? (?:must not|may not|cannot) (?:run|use|execute) (?:any )?`?hflow`?(?=\s*[.!]|$))",
                )

    def test_no_obsolete_backup_dependency(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertNotIn("hflow.v1.bak", doc)

    def test_skill_guides_multi_wave_composition(self):
        skill = self.docs["skill/SKILL.md"]
        rules = self.docs["rules/AGENTS.md"]
        self.assertIn("多 Wave 编排剧本", skill)
        self.assertIn("主控波间衔接 4 步检查单", skill)
        self.assertIn("多 Wave 复杂任务由主控按 Skill 灵活串联", rules)
        for anchor in ("SHA", "Next", "Verdict"):
            self.assertIn(anchor, skill)
            self.assertIn(anchor, rules)

    def test_docs_guide_up_to_16_shards_and_slot_reuse(self):
        skill = self.docs["skill/SKILL.md"]
        rules = self.docs["rules/AGENTS.md"]
        self.assertIn("**4–16**", skill)
        self.assertIn("**6–16**", skill)
        self.assertIn("**2–16**", skill)
        self.assertRegex(skill, r"并发复用")
        self.assertIn("事件驱动流水线", skill)
        self.assertIn("hflow note add", skill)
        self.assertRegex(rules, r"最多 16 路分片")
        self.assertIn("**6–16**", rules)
        self.assertIn("事件驱动流水线", rules)
        self.assertRegex(rules, r"`cursor-mid`、`grok`.*复用")

    def test_docs_include_agy_in_mid_and_high_subagent_pools(self):
        skill = self.docs["skill/SKILL.md"]
        rules = self.docs["rules/AGENTS.md"]

        mid_rows = re.findall(r"^\| 中坚主力 \|([^|]+)\|", skill, re.MULTILINE)
        self.assertEqual(len(mid_rows), 1, "Expected exactly one 中坚主力 row in skill/SKILL.md")
        for token in ("`cursor-mid`", "`grok`", "`agy`", "`cursor-sonnet`"):
            self.assertIn(token, mid_rows[0])

        high_rows = re.findall(r"^\| 高难攻坚 \|([^|]+)\|", skill, re.MULTILINE)
        self.assertEqual(len(high_rows), 1, "Expected exactly one 高难攻坚 row in skill/SKILL.md")
        self.assertIn("`agy`", high_rows[0])

        item2_match = re.search(r"^2\.\s+(.+)$", rules, re.MULTILINE)
        self.assertIsNotNone(item2_match, "Expected item 2 under ## 主控 in rules/AGENTS.md")
        item2 = item2_match.group(1)
        for token in ("`agy`", "`high`", "`mid`", "`cursor-mid`", "`grok`", "`cursor-sonnet`"):
            self.assertIn(token, item2)

    def test_hflow_retro_is_documented(self):
        skill = self.docs["skill/SKILL.md"]
        rules = self.docs["rules/AGENTS.md"]
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("`hflow retro`", doc)
        self.assertIn("`hflow retro --review`", skill)
        self.assertIn("`hflow retro --fix [--apply]`", skill)
        self.assertRegex(
            rules,
            r"用 `hflow retro` 一键复盘（`--review` / `--fix` 自动调 `agy` 审查与隔离修复）",
        )

    def test_autonomous_delivery_and_judge_documented(self):
        required = (
            "hflow deliver",
            "hflow config set-delivery",
            "hflow rules init-delivery",
            "Plannotator Inbox escalation",
            "needs_human",
            "`judge`",
            "`strict`",
            "`manual`",
            "--approve",
            "--resume",
            "--plan",
            "pr_auto_merge",
        )
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                for token in required:
                    self.assertIn(token, doc, f"{path} missing {token}")
                self.assertIn("Release Judge", doc)
                self.assertRegex(doc, r"hflow deliver --run \"\$R\"")

    def test_readme_sync_discipline_is_documented(self):
        # User-facing feature, CLI, or config changes must sync both READMEs
        # before closeout or delivery. Wording may differ between the two docs.
        sync = re.compile(
            r"用户可见功能.{0,200}?CLI.{0,120}?配置.{0,160}?"
            r"(?:closeout|收尾).{0,40}?交付前.{0,80}?"
            r"(?:同步|更新).{0,60}?README.{0,160}?"
            r"`README\.md`.{0,80}?`README\.zh-CN\.md`",
            re.DOTALL,
        )
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertRegex(doc, sync)
        skill = self.docs["skill/SKILL.md"]
        self.assertIn("hflow executors", skill)
        self.assertIn("hflow models diff", skill)
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("SQLite", doc)
                self.assertIn("src/hflow/ledger.py", doc)
                self.assertIn("MODULES", doc)
                self.assertIn("scripts/build.py", doc)
                self.assertIn("Herdr Mod", doc)
                self.assertIn("mods/", doc)

    def test_turbo_profile_and_guardrails_documented(self):
        # Turbo stays local and never turns on fast models. Wording differs
        # between the skill manual and the shorter AGENTS rule.
        local_only = re.compile(
            r"Turbo 严格本地执行，(?:不会自动把任务溢出到远端|不自动跨机)"
        )
        fast_guard = re.compile(
            r"`allow_fast_models` 恒(?:为)?假.{0,80}?绝不启用 `?\*-fast.{0,40}?build-fast"
            r".{0,40}?non-fast 硬护栏"
        )
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("--turbo", doc)
                self.assertIn("hflow config set-profile", doc)
                self.assertIn("`local_only`", doc)
                self.assertRegex(doc, local_only)
                self.assertRegex(doc, fast_guard)

    def test_quality_first_gates_documented(self):
        # Both the skill manual and the shorter AGENTS rule must name the
        # quality-first modes, the default score thresholds, and the events.
        tokens = (
            "quality_gated",
            "best_of_all",
            "0.85",
            "0.70",
            "0.65",
            "speculative.audited",
            "speculative.rejected",
        )
        for path, doc in self.docs.items():
            for token in tokens:
                with self.subTest(path=path, token=token):
                    self.assertIn(token, doc, f"{path} missing {token}")

    def test_completion_sound_closeout_rule_is_documented(self):
        # Both docs must require coordinators to call `hflow sound play` before
        # final user handoff when a multi-Wave/manual closeout bypasses
        # `hflow deliver` and `hflow closeout --apply`.
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("`hflow sound play`", doc)
                self.assertIn("`HFLOW_SOUND=0`", doc)
                self.assertRegex(
                    doc,
                    r"未走这两条命令.{0,40}?汇报前必须补跑一次 `hflow sound play`",
                )
        self.assertIn("`hflow config set-sound`", self.docs["skill/SKILL.md"])

    def test_skydive_interactive_ui_rule_and_hardening_documented(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("UI + 交互逻辑改动规则", doc)
                self.assertIn("`hflow ui-verify --driver skydive`", doc)
                self.assertIn("CGWindowListCopyWindowInfo", doc)
                self.assertIn("screencapture -x -D <display>", doc)
                self.assertIn("前台应用焦点窗口", doc)
                self.assertIn("最大可见交叠面积", doc)
                self.assertIn("skydive_keyframe_displays", doc)
                self.assertNotIn("跟随 Launcher 所在显示器", doc)
                self.assertNotIn("按 Launcher 所在显示器", doc)
        readmes = {
            name: (ROOT / name).read_text(encoding="utf-8")
            for name in ("README.md", "README.zh-CN.md")
        }
        english = readmes["README.md"]
        chinese = readmes["README.zh-CN.md"]
        self.assertIn("screencapture -x -D <display>", english)
        self.assertIn("frontmost application's focused window", english)
        self.assertIn("largest visible overlap", english)
        self.assertIn("skydive_keyframe_displays", english)
        self.assertNotIn("launcher's display", english)
        self.assertIn("screencapture -x -D <display>", chinese)
        self.assertIn("前台应用的焦点窗口", chinese)
        self.assertIn("最大可见交叠面积", chinese)
        self.assertIn("skydive_keyframe_displays", chinese)
        self.assertNotIn("跟随 Launcher 所在显示器", chinese)

    def test_worker_plannotator_inbox_suppression_documented(self):
        for path, doc in self.docs.items():
            with self.subTest(path=path):
                self.assertIn("禁止直发 Plannotator Inbox", doc)
                self.assertIn("`plannotator-inbox` MCP", doc)
                self.assertIn("`plannotator inbox`", doc)
                self.assertRegex(doc, r"合并(?:为|发送)一条")
        self.assertIn("[禁止直发 Plannotator Inbox]", self.docs["skill/SKILL.md"])


if __name__ == "__main__":
    unittest.main()
