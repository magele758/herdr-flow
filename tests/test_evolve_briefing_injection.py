"""Briefing injection of evolve-loop lessons and acceptance-criteria dedup in _prepare."""

from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
import unittest

# Import the module, not FormationTests, so its tests are not collected again here.
from tests import test_formations

LESSONS = "hflow.formations.evolve_loop.format_briefing_lessons"
CRITERIA = "验收标准与硬检命令"
CONSTRAINTS = "约束"


def section(description, title):
    body = description.partition(f"\n## {title}\n")[2].partition("\n## ")[0]
    return [line[2:] for line in body.splitlines() if line.startswith("- ")]


def standards(description):
    return [line.removeprefix("标准: ") for line in section(description, CRITERIA) if line.startswith("标准: ")]


class BriefingInjectionTests(unittest.TestCase):
    setUp = test_formations.FormationTests.setUp
    spec = test_formations.FormationTests.spec
    orchestrator = test_formations.FormationTests.orchestrator

    def prepare(self, spec=None, **kwargs):
        orch = self.orchestrator(spec or self.spec())
        orch.run_id = self.ledger.create_run(orch.spec, base_sha=self.base)["run_id"]
        attempt = orch._prepare(
            "w1", "codex", mode="solo", base_sha=self.base, work_dir=str(self.repo), **kwargs,
        )
        return attempt.task.description

    def test_worker_receives_scoped_lessons(self):
        with patch(LESSONS, return_value=["Lesson A"]) as lessons:
            description = self.prepare(self.spec(paths=["src/a.py"]))
        lessons.assert_called_once_with(
            repo_path=str(self.repo), role="worker", formation="solo", paths=["src/a.py"], readonly=False,
            home=Path(self.ledger.db_path).resolve().parent,
        )
        self.assertEqual(section(description, CONSTRAINTS), ["Lesson A"])

    def test_readonly_neither_calls_nor_contains_lessons(self):
        with patch(LESSONS, return_value=["Lesson A"]) as lessons:
            description = self.prepare(role="auditor", readonly=True)
        lessons.assert_not_called()
        self.assertNotIn("Lesson A", description)

    def test_lesson_failure_keeps_other_constraints(self):
        with patch(LESSONS, side_effect=RuntimeError("boom")) as lessons:
            description = self.prepare(extra_constraints=["Keep me"], hypothesis="H")
        lessons.assert_called_once()
        self.assertEqual(section(description, CONSTRAINTS), ["Keep me", "探索假设：H"])

    def test_lessons_are_deduplicated(self):
        with patch(LESSONS, return_value=["Keep me", "Lesson A", "Lesson A"]):
            description = self.prepare(extra_constraints=["Keep me"])
        self.assertEqual(section(description, CONSTRAINTS), ["Keep me", "Lesson A"])

    def test_rule_pack_text_appears_once_in_the_right_section(self):
        test_formations.install_rule_pack(
            self, self.root / "rule-home",
            constraints=["Only constraint", "Shared text"],
            acceptance_criteria=["Only criterion", "Shared text"],
        )
        spec = replace(self.spec(), criteria=["Spec criterion"])
        with patch(LESSONS, return_value=["Only constraint"]):
            description = self.prepare(spec)
        self.assertCountEqual(standards(description), ["Spec criterion", "Only criterion", "Shared text"])
        self.assertCountEqual(section(description, CONSTRAINTS), ["Only constraint", "Shared text"])
        self.assertEqual(description.count("Only constraint"), 1)
        self.assertEqual(description.count("Only criterion"), 1)

    def test_duplicate_spec_criteria_appear_once_without_rules(self):
        with patch(LESSONS, return_value=[]):
            description = self.prepare(self.spec(criteria=["Same", "Other", "Same"]))
        self.assertEqual(standards(description), ["Same", "Other"])


if __name__ == "__main__":
    unittest.main()
