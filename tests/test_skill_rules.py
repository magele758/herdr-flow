"""Check the published operating rules against the frozen v3 contract."""

import re
import unittest
from pathlib import Path

from hflow.contracts import (
    CONTROL_PLANE_COMMANDS,
    EXIT_FORBIDDEN,
    FORMATION_MODES,
    SHORTCUT_MODES,
    WORKER_DATA_PLANE_COMMANDS,
)


ROOT = Path(__file__).resolve().parents[1]
DOC_PATHS = ("skill/SKILL.md", "rules/AGENTS.md")
# contracts.py defines top-level command names. The briefing policy also
# restricts which subcommands and forms of those commands a Worker may use.
WORKER_FORMS = {
    "mention", "note add", "note next", "wait --for ...", "artifact add",
    "artifact list", "verdict submit", "verdict show", "board show", "status",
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
                    {"board apply", "verdict compare"},
                )
                self.assertIn(f"退出码为 `{EXIT_FORBIDDEN}`", doc)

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
        self.assertIn("**2–16**", skill)
        self.assertRegex(skill, r"并发复用")
        self.assertRegex(rules, r"最多 16 路分片")
        self.assertRegex(rules, r"`cursor-mid`、`grok` 等.*复用")


if __name__ == "__main__":
    unittest.main()
