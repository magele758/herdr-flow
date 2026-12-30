import json
import os
import stat
import subprocess
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from hflow import repo_rules
from hflow.contracts import DeliveryPolicy, ExecutionSpec, QaPolicy


class RepoRulesTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.home = self.root / "hflow"
        self.rules = self.home / "rules"
        self.repo = self.root / "demo-repo"
        self.repo.mkdir()
        for key in (repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT, repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT):
            previous = os.environ.pop(key, None)
            if previous is not None:
                self.addCleanup(os.environ.__setitem__, key, previous)

    def git(self, repo, *args, stdin=None):
        env = dict(
            os.environ, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
            GIT_AUTHOR_NAME="Test", GIT_AUTHOR_EMAIL="test@example.com",
            GIT_COMMITTER_NAME="Test", GIT_COMMITTER_EMAIL="test@example.com",
        )
        result = subprocess.run(
            ["git", "-C", str(repo), *args], input=stdin, capture_output=True,
            text=True, check=True, timeout=10, env=env,
        )
        return result.stdout.strip()

    def init_repo(self):
        self.git(self.repo, "init", "--template=")
        tree = self.git(self.repo, "hash-object", "-w", "-t", "tree", "--stdin", stdin="")
        root_commit = self.git(self.repo, "commit-tree", tree, "-m", "Initial")
        self.git(self.repo, "update-ref", "HEAD", root_commit)
        return root_commit

    def repo_metadata(self):
        root_commit = self.init_repo()
        tree = self.git(self.repo, "rev-parse", "HEAD^{tree}")
        head = self.git(self.repo, "commit-tree", tree, "-p", root_commit, "-m", "Second")
        self.git(self.repo, "update-ref", "HEAD", head)
        self.git(self.repo, "remote", "add", "origin", "git@example.com:acme/demo.git")
        self.git(self.repo, "remote", "add", "backup", "ssh://git@example.org:2222/acme/mirror.git")
        self.git(self.repo, "remote", "set-url", "--add", "backup", "https://example.net/acme/third.git/")
        self.git(self.repo, "remote", "set-url", "--push", "backup", "https://example.net/acme/publish.git")
        (self.repo / "package.json").write_text('{"name": "@acme/demo"}', encoding="utf-8")
        (self.repo / "pyproject.toml").write_text("[project]\nname = 'demo-python' # package\n", encoding="utf-8")
        return root_commit

    def make_pack(self, pack_id, *, flat=False, **data):
        if "match" not in data:
            data["match"] = {"repo_names": ["demo-repo"]}
        path = self.rules / f"{pack_id}.rule.json" if flat else self.rules / pack_id / "rule.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data), encoding="utf-8")
        return path.parent

    def script(self, pack, content, name="check.py", mode=0o700):
        path = pack / name
        path.write_text(content, encoding="utf-8")
        path.chmod(mode)
        return path

    def evaluate(self, **kwargs):
        return repo_rules.evaluate_repo_rules(self.repo, home=self.home, **kwargs)

    def test_rules_dir_respects_explicit_home(self):
        self.assertEqual(repo_rules.rules_dir(self.home), self.rules)
        with patch.dict(os.environ, {"HFLOW_HOME": str(self.home)}):
            self.assertEqual(repo_rules.rules_dir(), self.rules)

    def test_no_enabled_packs_avoids_git_and_artifacts(self):
        self.make_pack("disabled", enabled=False)
        with patch.object(repo_rules, "_git", side_effect=AssertionError("Git was called")):
            report = self.evaluate()
        self.assertEqual(report.repo.canonical_root, str(self.repo))
        self.assertEqual(report.status, "no_rules")
        self.assertTrue(report.passed)
        self.assertFalse(report.blocked)
        self.assertEqual(report.results, [])
        self.assertFalse((self.home / "rule-evidence").exists())

    def test_identity_of_non_git_and_unborn_repos(self):
        path = self.repo / "nested"
        path.mkdir()
        non_git = repo_rules.resolve_repo_identity(path)
        self.assertEqual(non_git, repo_rules.RepoIdentity(str(path), str(path), ("nested",)))
        self.git(self.repo, "init", "--template=")
        (self.repo / "package.json").write_text("invalid JSON", encoding="utf-8")
        (self.repo / "pyproject.toml").write_text('tool = ""', encoding="utf-8")
        unborn = repo_rules.resolve_repo_identity(path)
        self.assertEqual(unborn, repo_rules.RepoIdentity(str(path), str(self.repo), ("demo-repo",)))

    def test_identity_across_subdirectory_worktree_and_two_shared_clone_hops(self):
        root_commit = self.repo_metadata()
        sub = self.repo / "nested"
        sub.mkdir()
        worktree = self.root / "linked"
        self.git(self.repo, "worktree", "add", "--detach", "--no-checkout", str(worktree), "HEAD")
        clone = self.root / "audit-clone"
        clone2 = self.root / "audit-copy"
        self.git(self.root, "clone", "--shared", "--no-checkout", str(self.repo), str(clone))
        self.git(self.root, "clone", "--shared", "--no-checkout", str(clone), str(clone2))
        self.git(clone, "remote", "set-url", "origin", "../demo-repo")
        self.git(clone2, "remote", "set-url", "origin", clone.as_uri())
        for candidate in (self.repo, sub, worktree, clone, clone2):
            with self.subTest(candidate=candidate.name):
                ident = repo_rules.resolve_repo_identity(candidate)
                self.assertEqual(ident.input_path, str(candidate))
                self.assertEqual(ident.canonical_root, str(self.repo))
                self.assertIn("demo-repo", ident.repo_names)
                self.assertEqual(ident.root_commit, root_commit)
                self.assertEqual(ident.package_names, ("@acme/demo", "demo-python"))
                self.assertCountEqual(ident.remotes, (
                    "example.com/acme/demo", "acme/demo", "example.org/acme/mirror", "acme/mirror",
                    "example.net/acme/third", "acme/third", "example.net/acme/publish", "acme/publish",
                ))
        third_clone = self.root / "third-copy"
        self.git(self.root, "clone", "--shared", "--no-checkout", str(clone2), str(third_clone))
        self.assertEqual(repo_rules.resolve_repo_identity(third_clone).canonical_root, str(clone))

    def test_repo_hint_can_supply_identity_for_non_git_work_dir(self):
        root_commit = self.repo_metadata()
        detached = self.root / "snapshot"
        detached.mkdir()
        self.make_pack("shared")
        report = repo_rules.evaluate_repo_rules(detached, home=self.home, repo_hint=self.repo)
        self.assertEqual(report.repo.input_path, str(detached))
        self.assertEqual(report.repo.canonical_root, str(self.repo))
        self.assertEqual(report.repo.root_commit, root_commit)
        self.assertEqual(report.matched_packs, ["shared"])

    def test_python310_package_metadata_fallback(self):
        self.init_repo()
        (self.repo / "pyproject.toml").write_text(
            '[tool.demo]\nname = "ignored"\n[project] # comment\nname = "demo-python"\n'
            '[project.urls]\nname = "ignore-me"\n[tool.poetry]\nname = \'demo-poetry\' # comment\n',
            encoding="utf-8",
        )
        with patch.object(repo_rules, "tomllib", None):
            self.assertEqual(
                repo_rules.resolve_repo_identity(self.repo).package_names, ("demo-python", "demo-poetry"),
            )

    def test_ordering_disabled_flat_and_companion_files(self):
        beta = self.make_pack("beta", priority=10, briefing_markdown="Inline")
        (beta / "RULES.md").write_text(" Rules text \n", encoding="utf-8")
        (beta / "BRIEFING.md").write_text("Briefing text", encoding="utf-8")
        hook = self.script(beta, "pass\n")
        self.make_pack("alpha", flat=True, priority=10, title="Flat rule")
        self.make_pack("later", priority=20)
        self.make_pack("disabled", priority=1, enabled=False)
        packs = repo_rules.load_rule_packs(self.home)
        self.assertEqual([pack.pack_id for pack in packs], ["alpha", "beta", "later"])
        self.assertEqual(packs[0].title, "Flat rule")
        self.assertEqual(packs[1].check_script, str(hook))
        self.assertEqual(packs[1].briefing_markdown, "Inline\n\nRules text\n\nBriefing text")
        self.assertEqual(
            [p.pack_id for p in repo_rules.load_rule_packs(self.home, include_disabled=True)],
            ["disabled", "alpha", "beta", "later"],
        )

    def test_rejects_symlinks_outside_rules_root(self):
        pack = self.make_pack("unsafe")
        outside = self.root / "external"
        outside.mkdir()
        external_file = self.script(outside, "pass\n")
        for filename in ("RULES.md", "BRIEFING.md", "check.py", "check.sh", "rule.json"):
            with self.subTest(filename=filename):
                path = pack / filename
                original = path.read_bytes() if path.exists() else None
                path.unlink(missing_ok=True)
                path.symlink_to(external_file)
                with self.assertRaisesRegex(ValueError, "escapes"):
                    repo_rules.load_rule_packs(self.home)
                path.unlink()
                if original is not None:
                    path.write_bytes(original)
        (self.rules / "elsewhere").symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "escapes"):
            repo_rules.load_rule_packs(self.home)

    def test_rejects_symlinked_rules_directory(self):
        outside = self.root / "external"
        outside.mkdir()
        self.home.mkdir()
        self.rules.symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "symlink"):
            repo_rules.load_rule_packs(self.home)
        with self.assertRaisesRegex(ValueError, "symlink"):
            repo_rules.init_rule_pack("sample", home=self.home)

    def test_internal_symlink_and_read_only_script_are_accepted(self):
        pack = self.make_pack("link")
        target = self.script(self.rules, 'print("inside")\n', name="internal.py", mode=0o600)
        (pack / "check.py").symlink_to(target)
        result = self.evaluate().results[0]
        self.assertEqual(result.summary, "inside")
        self.assertTrue(result.passed)

    def test_rejects_group_or_world_writable_checks_even_if_other_script_exists(self):
        pack = self.make_pack("unsafe")
        self.script(pack, "pass\n")
        for mode in (0o720, 0o702):
            with self.subTest(mode=oct(mode)):
                self.script(pack, "exit 0\n", name="check.sh", mode=mode)
                with self.assertRaisesRegex(ValueError, "writable"):
                    repo_rules.load_rule_packs(self.home)

    def test_invalid_rule_configuration_fails_closed(self):
        for settings, message in (
            ({"enabled": "false"}, "enabled"),
            ({"match": {"mode": "some"}}, "match.mode"),
            ({"match": {"repo_nams": ["demo-repo"]}}, "Unknown match fields"),
            ({"match": {"remotes": "acme/demo"}}, "remotes"),
            ({"stages": {"typo": {}}}, "Unknown rule stage"),
            ({"stages": {"verify": {"commands": [""]}}}, "commands"),
            ({"min_risk_tier": "urgent"}, "min_risk_tier"),
            ({"check_script": "missing.py"}, "Missing check_script"),
        ):
            with self.subTest(settings=settings):
                self.make_pack("invalid", **settings)
                with self.assertRaisesRegex(ValueError, message):
                    self.evaluate()
        self.make_pack("invalid")
        self.make_pack("invalid", flat=True)
        with self.assertRaisesRegex(ValueError, "Duplicate rule pack"):
            repo_rules.load_rule_packs(self.home)

    def test_matching_modes_support_all_five_dimensions(self):
        root_commit = self.repo_metadata()
        selectors = {
            "repo_names": ["demo-repo"], "remotes": ["*acme/demo*"], "package_names": ["demo-python"],
            "root_commits": [root_commit], "path_globs": [str(self.root / "demo-*")],
        }
        self.make_pack("all", match={"mode": "all", **selectors})
        self.make_pack("miss-all", match={"mode": "all", **selectors, "repo_names": ["different"]})
        self.make_pack("any", match={**selectors, "repo_names": ["different"]})
        self.make_pack("empty", match={"mode": "all"})
        self.make_pack("miss", match={"remotes": ["acme/different"]})
        self.make_pack("substring", match={"remotes": ["com/acme/dem"]})
        for dimension, values in selectors.items():
            self.make_pack(dimension, match={dimension: values})
        _, matched = repo_rules.match_rule_packs(self.repo, home=self.home)
        self.assertEqual([pack.pack_id for pack in matched], sorted(["all", "any", "substring", *selectors]))

    def test_nonmatching_packs_do_not_execute_checks(self):
        self.make_pack("miss", match={"repo_names": ["another"]}, stages={"verify": {"commands": ["exit 1"]}})
        self.assertEqual(self.evaluate().status, "no_rules")
        self.assertFalse((self.home / "rule-evidence").exists())

    def test_spec_enrichment_and_report_merge_in_priority_order(self):
        self.make_pack(
            "early", priority=1, constraints=["Keep API", "Existing"], acceptance_criteria=["Tests pass"],
            default_verify_command="python -m unittest", extra_verify_commands=["first"],
            min_risk_tier="critical", title="Review", briefing_markdown="Review notes",
        )
        self.make_pack(
            "late", constraints=["Keep API", "Keep data"], acceptance_criteria=["Tests pass", "Load old data"],
            default_verify_command="other", extra_verify_commands=["first", "second"], min_risk_tier="high",
        )
        spec = ExecutionSpec(
            "task", "demo", str(self.repo), "Demo", "", criteria=["Existing", "Existing"],
            qa_policy=QaPolicy(risk_tier="low", max_fix_rounds=7),
        )
        updated, matched = repo_rules.enrich_execution_spec(spec, home=self.home)
        self.assertEqual([pack.pack_id for pack in matched], ["early", "late"])
        self.assertEqual(updated.verify_command, "python -m unittest")
        self.assertEqual(updated.criteria, ["Existing", "Keep API", "Tests pass", "Keep data", "Load old data"])
        self.assertEqual(updated.qa_policy.risk_tier, "critical")
        self.assertEqual(updated.qa_policy.max_fix_rounds, 7)
        self.assertEqual(spec.qa_policy.risk_tier, "low")
        self.assertEqual(spec.criteria, ["Existing", "Existing"])
        explicit, _ = repo_rules.enrich_execution_spec(replace(spec, verify_command="custom"), home=self.home)
        self.assertEqual(explicit.verify_command, "custom")
        report = self.evaluate(stage="briefing")
        self.assertEqual(report.merged_constraints, ["Keep API", "Existing", "Keep data"])
        self.assertEqual(report.merged_criteria, ["Tests pass", "Load old data"])
        self.assertEqual(report.default_verify_command, "python -m unittest")
        self.assertEqual(report.extra_verify_commands, ["first", "second"])
        self.assertEqual(report.min_risk_tier, "critical")
        self.assertEqual(report.briefing_blocks, ["## Review\n\nReview notes"])
        self.assertEqual(report.results[0].status, "skip")
        self.assertEqual(report.to_dict()["repo"]["repo_names"], ["demo-repo"])

    def test_spec_policy_never_downgrades_and_no_match_keeps_original(self):
        self.make_pack("minimum", min_risk_tier="high")
        spec = ExecutionSpec(
            "task", "demo", str(self.repo), "Demo", "", qa_policy=QaPolicy(risk_tier="critical"),
        )
        updated, _ = repo_rules.enrich_execution_spec(spec, home=self.home)
        self.assertEqual(updated.qa_policy.risk_tier, "critical")
        updated, matches = repo_rules.enrich_execution_spec(spec, home=self.root / "other-home")
        self.assertIs(updated, spec)
        self.assertEqual(matches, [])

    def test_hook_context_env_work_dir_and_result_file_take_precedence(self):
        pack = self.make_pack("context", stages={"qa": {"commands": ['printf "ok" > command-marker']}})
        self.script(pack, """
import json
import os
import sys
from pathlib import Path

context = json.load(sys.stdin)
for field in ("pack_id", "stage", "repo_root", "work_dir", "target_sha", "base_sha",
              "apply", "produce", "artifact_dir", "result_file"):
    value = context[field]
    assert os.environ["HFLOW_RULE_" + field.upper()] == (str(int(value)) if isinstance(value, bool) else value)
assert os.environ["HFLOW_HOME"] == context["home"]
assert Path.cwd() == Path(context["work_dir"])
assert Path("command-marker").read_text() == "ok"
assert sys.executable
artifact = Path(context["artifact_dir"]) / "evidence.json"
artifact.write_text(json.dumps(context))
Path(context["result_file"]).write_text(json.dumps({
    "status": "warn", "passed": True, "summary": "file result wins",
    "warnings": ["Review evidence"], "artifacts": [str(artifact)], "details": {"source": "hook"},
}))
print('{"status":"blocked","passed":false}')
""")
        work = self.root / "work"
        work.mkdir()
        report = self.evaluate(
            stage="qa", work_dir=work, target_sha="target", base_sha="base",
            apply=False, produce=True, run_id="run-demo",
        )
        self.assertEqual(report.status, "warn", report.summary)
        result = report.results[0]
        self.assertEqual(result.summary, "file result wins")
        self.assertEqual(result.warnings, ["Review evidence"])
        self.assertEqual(result.details["source"], "hook")
        artifact = self.home / "rule-evidence" / "context" / "run-demo" / "qa" / "evidence.json"
        self.assertEqual(result.artifacts, [str(artifact)])
        context = json.loads(artifact.read_text(encoding="utf-8"))
        self.assertEqual(context["repo"]["canonical_root"], str(self.repo))
        self.assertEqual(context["target_sha"], "target")
        self.assertEqual(context["base_sha"], "base")
        self.assertFalse(context["apply"])
        self.assertTrue(context["produce"])
        self.assertFalse(Path(context["result_file"]).exists())

    def test_shell_hook_default_all_stages_and_skip_script_override(self):
        pack = self.make_pack(
            "stages", stages={"verify": {"skip_script": True, "commands": ['printf "command"']}},
        )
        self.script(
            pack, """read -r context || exit 1
printf '{"summary":"shell ran"}'
""",
            name="check.sh",
        )
        for stage in repo_rules.VALID_RULE_STAGES:
            with self.subTest(stage=stage):
                report = self.evaluate(stage=stage)
                self.assertTrue(report.passed, report.summary)
                result = report.results[0]
                if stage == "verify":
                    self.assertNotIn("script", result.details)
                    self.assertEqual(result.details["commands"][0]["stdout"], "command")
                else:
                    self.assertEqual(result.summary, "shell ran")
        with self.assertRaisesRegex(ValueError, "Unknown rule stage"):
            self.evaluate(stage="other")

    def test_explicit_hook_in_flat_pack_and_evidence_uses_sha_without_run(self):
        self.make_pack("flat", flat=True, check_script="named.sh")
        self.script(
            self.rules, 'printf "%s" "$HFLOW_RULE_ARTIFACT_DIR" > "$HFLOW_RULE_ARTIFACT_DIR/location"\n',
            name="named.sh",
        )
        report = self.evaluate(target_sha="target")
        expected = self.home / "rule-evidence" / "flat" / "target" / "verify"
        self.assertTrue(report.passed)
        self.assertEqual((expected / "location").read_text(encoding="utf-8"), str(expected))
        with self.assertRaisesRegex(ValueError, "rule evidence key"):
            self.evaluate(run_id="../elsewhere")

    def test_hook_receives_auto_cleaned_scratch_dir(self):
        pack = self.make_pack("scratch")
        self.script(
            pack,
            """
import json, os, sys
from pathlib import Path

ctx = json.loads(sys.stdin.read())
scratch = Path(os.environ["HFLOW_RULE_SCRATCH_DIR"])
assert str(scratch) == ctx["scratch_dir"]
assert scratch.is_dir()
(scratch / "temp.bin").write_bytes(b"ephemeral")
(Path(os.environ["HFLOW_RULE_ARTIFACT_DIR"]) / "scratch_path.txt").write_text(str(scratch), encoding="utf-8")
print(json.dumps({"status": "pass", "passed": True, "summary": "ok"}))
""",
        )
        report = self.evaluate(target_sha="abc123")
        self.assertTrue(report.passed, report.summary)
        evidence_file = self.home / "rule-evidence" / "scratch" / "abc123" / "verify" / "scratch_path.txt"
        scratch_path = Path(evidence_file.read_text(encoding="utf-8").strip())
        self.assertFalse(scratch_path.exists())

    def test_failed_commands_and_hook_exit_status_cannot_be_overridden(self):
        pack = self.make_pack(
            "fail", stages={"verify": {"commands": ['printf "diagnostic" >&2; exit 7', 'printf "ran next"']}},
        )
        self.script(pack, """
import os
from pathlib import Path

Path(os.environ["HFLOW_RULE_RESULT_FILE"]).write_text(
    '{"status":"pass","passed":true,"summary":"declared pass"}'
)
raise SystemExit(9)
""")
        report = self.evaluate()
        self.assertTrue(report.blocked)
        self.assertFalse(report.passed)
        self.assertEqual(report.status, "blocked")
        result = report.results[0]
        self.assertFalse(result.passed)
        self.assertEqual(result.status, "blocked")
        self.assertIn("code 7: diagnostic", result.summary)
        self.assertIn("code 9", result.summary)
        self.assertEqual(result.details["commands"][1]["stdout"], "ran next")

    def test_closeout_plan_pending_and_apply_and_release_block(self):
        approval = self.make_pack("approval")
        self.script(
            approval,
            "print(" + repr(json.dumps({
                "status": "pending_gate", "passed": True, "summary": "Approval is missing",
                "defects": ["Review required"], "warnings": ["Ask maintainers"],
            })) + ")\n",
        )
        self.make_pack("command", stages={"closeout": {"commands": ["exit 4"]}})
        for stage, apply, status in (
            ("closeout", False, "pending_gate"), ("closeout", True, "blocked"),
            ("release", False, "blocked"), ("release", True, "blocked"), ("qa", False, "blocked"),
        ):
            with self.subTest(stage=stage, apply=apply):
                report = self.evaluate(stage=stage, apply=apply)
                self.assertEqual(report.status, status)
                self.assertEqual(report.passed, status == "pending_gate")
                self.assertEqual(report.blocked, status == "blocked")
                self.assertIn("approval", report.summary)
                self.assertIn("Approval is missing", report.summary)
                result = report.results[0]
                self.assertEqual(result.status, status)
                self.assertEqual(result.passed, report.passed)
                self.assertEqual(result.blocked, report.blocked)
                self.assertEqual(result.to_dict()["blocked"], report.blocked)
                self.assertIn("Review required", result.defects)
                if stage == "closeout":
                    self.assertIn("command", report.summary)
                    self.assertIn("code 4", report.summary)
                if status == "pending_gate":
                    self.assertIn("Pending gate: Approval is missing", result.warnings[-1])

    def test_malformed_structured_result_blocks_even_on_zero_exit(self):
        pack = self.make_pack("unsafe")
        for invalid in ("", "[]", '{"passed": "true"}', '{"status": "unknown"}'):
            with self.subTest(invalid=invalid):
                self.script(pack, f'printf "%s" \'{invalid}\' > "$HFLOW_RULE_RESULT_FILE"\n', name="check.sh")
                report = self.evaluate(stage="release", apply=False)
                self.assertFalse(report.results[0].passed)
                self.assertTrue(report.blocked)
                self.assertEqual(report.results[0].details["script"]["returncode"], 0)

    def test_false_passed_blocks_and_defects_are_reported(self):
        pack = self.make_pack("denied")
        self.script(pack, """print('{"passed":false,"defects":["Policy denied"]}')\n""")
        report = self.evaluate()
        self.assertTrue(report.blocked)
        self.assertIn("Policy denied", report.summary)

    def test_check_timeout_blocks(self):
        self.make_pack("timeout", stages={"verify": {"commands": ["sleep 5 & wait"]}})
        with patch.object(repo_rules, "_CHECK_TIMEOUT", 0.05):
            report = self.evaluate()
        self.assertTrue(report.blocked)
        self.assertIn("timed out", report.summary)

    def test_produce_timeout_defaults_to_1800_and_non_produce_stays_300(self):
        pack = self.make_pack("timeouts", stages={"release": {"commands": ["printf ok"]}})
        self.script(pack, 'print(\'{"status":"pass","passed":true,"summary":"ok"}\')\n')
        observed: list[tuple[bool, int | float | None]] = []
        original_communicate = subprocess.Popen.communicate

        def spy_communicate(proc_self, input=None, timeout=None):
            if input is not None:
                observed.append((bool(json.loads(input)["produce"]), timeout))
            return original_communicate(proc_self, input=input, timeout=timeout)

        with patch.object(subprocess.Popen, "communicate", spy_communicate):
            non_produce = self.evaluate(stage="release", produce=False)
            produce = self.evaluate(stage="release", produce=True)

        self.assertTrue(non_produce.passed, non_produce.summary)
        self.assertTrue(produce.passed, produce.summary)
        self.assertEqual(
            observed,
            [(False, 300), (False, 300), (True, 1800), (True, 1800)],
        )

    def test_produce_timeout_uses_produce_limit_independently_of_check_timeout(self):
        pack = self.make_pack("produce-limit")
        self.script(
            pack,
            "import time\ntime.sleep(0.15)\nprint('{\"status\":\"pass\",\"passed\":true,\"summary\":\"done\"}')\n",
        )
        with patch.object(repo_rules, "_CHECK_TIMEOUT", 0.05):
            passed = self.evaluate(stage="release", produce=True)
        self.assertTrue(passed.passed, passed.summary)

        self.make_pack("produce-timeout", stages={"release": {"commands": ["sleep 5 & wait"]}})
        with patch.object(repo_rules, "_PRODUCE_CHECK_TIMEOUT", 0.05):
            blocked = self.evaluate(stage="release", produce=True)
        self.assertTrue(blocked.blocked)
        self.assertIn("timed out", blocked.summary)

    def test_timeout_overrides_from_rule_json_env_clamping_and_fallback(self):
        pack_dir = self.make_pack(
            "configured",
            timeout_secs=450,
            produce_timeout_secs=2400,
            stages={"release": {"commands": ["printf ok"]}},
        )
        self.script(pack_dir, 'print(\'{"status":"pass","passed":true,"summary":"ok"}\')\n')
        pack = repo_rules.load_rule_packs(self.home)[0]
        self.assertEqual((pack.timeout_secs, pack.produce_timeout_secs), (450, 2400))
        self.assertEqual(pack.to_dict()["timeout_secs"], 450)
        self.assertEqual(pack.to_dict()["produce_timeout_secs"], 2400)

        # Pack-level overrides apply per mode without cross-contaminating.
        self.assertEqual(repo_rules._resolve_check_timeout(pack, produce=False), 450)
        self.assertEqual(repo_rules._resolve_check_timeout(pack, produce=True), 2400)

        only_normal = repo_rules.RulePack("n", "N", timeout_secs=600)
        only_produce = repo_rules.RulePack("p", "P", produce_timeout_secs=2100)
        self.assertEqual(repo_rules._resolve_check_timeout(only_normal, produce=False), 600)
        self.assertEqual(repo_rules._resolve_check_timeout(only_normal, produce=True), 1800)
        self.assertEqual(repo_rules._resolve_check_timeout(only_produce, produce=False), 300)
        self.assertEqual(repo_rules._resolve_check_timeout(only_produce, produce=True), 2100)

        # Defense-in-depth clamping and fallback for programmatically constructed packs.
        self.assertEqual(repo_rules._resolve_check_timeout(repo_rules.RulePack("a", "A", timeout_secs=10), produce=False), 30)
        self.assertEqual(repo_rules._resolve_check_timeout(repo_rules.RulePack("b", "B", produce_timeout_secs=99999), produce=True), 7200)
        self.assertEqual(repo_rules._resolve_check_timeout(repo_rules.RulePack("c", "C", produce_timeout_secs=0), produce=True), 1800)
        self.assertEqual(repo_rules._resolve_check_timeout(repo_rules.RulePack("d", "D", timeout_secs=-5), produce=False), 300)

        # Environment overrides win over rule.json and clamp to [30, 7200],
        # including huge decimal strings beyond Python's int conversion limit.
        huge_positive = "1" + "0" * 4305
        huge_negative = "-" + "9" * 4305
        huge_zero = "0" * 4305
        huge_padded_valid = "0" * 4305 + "600"
        env_cases = (
            ({repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: "600"}, False, 600),
            ({repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: "600"}, True, 2400),
            ({repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: "3600"}, True, 3600),
            ({repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: "3600"}, False, 450),
            ({repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: " 10 "}, False, 30),
            ({repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: "10000"}, False, 7200),
            ({repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: "+1"}, True, 30),
            ({repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: "99999"}, True, 7200),
            ({repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: huge_positive}, False, 7200),
            ({repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: "+" + huge_positive}, True, 7200),
            ({repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: huge_padded_valid}, False, 600),
        )
        for env_patch, produce_flag, expected in env_cases:
            with self.subTest(env=list(env_patch.keys()), produce=produce_flag, expected=expected):
                with patch.dict(os.environ, env_patch):
                    self.assertEqual(repo_rules._resolve_check_timeout(pack, produce=produce_flag), expected)

        # Invalid or non-positive env values (including huge negatives/zeros) fall back
        # to rule.json override (or built-in default) without raising ValueError.
        invalid_env = (
            "", "   ", "abc", "12.5", "0", "+0", "-0", "-10",
            "true", "nan", "inf", "1_000", huge_negative, huge_zero,
        )
        for raw in invalid_env:
            with self.subTest(invalid_env=raw[:16], length=len(raw)):
                with patch.dict(
                    os.environ,
                    {
                        repo_rules.ENV_HFLOW_RULE_CHECK_TIMEOUT: raw,
                        repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: raw,
                    },
                ):
                    self.assertEqual(repo_rules._resolve_check_timeout(pack, produce=False), 450)
                    self.assertEqual(repo_rules._resolve_check_timeout(pack, produce=True), 2400)
                    self.assertEqual(repo_rules._resolve_check_timeout(None, produce=False), 300)
                    self.assertEqual(repo_rules._resolve_check_timeout(None, produce=True), 1800)

        # End-to-end verification that env overrides (including huge strings) reach Popen.communicate timeout.
        original_communicate = subprocess.Popen.communicate
        for env_val, expected_timeout in (("3000", 3000), (huge_positive, 7200), (huge_negative, 2400)):
            observed: list[int | float | None] = []

            def spy_communicate(proc_self, input=None, timeout=None):
                if input is not None:
                    observed.append(timeout)
                return original_communicate(proc_self, input=input, timeout=timeout)

            with (
                patch.dict(os.environ, {repo_rules.ENV_HFLOW_RULE_PRODUCE_TIMEOUT: env_val}),
                patch.object(subprocess.Popen, "communicate", spy_communicate),
            ):
                report = self.evaluate(stage="release", produce=True)
            self.assertTrue(report.passed, report.summary)
            self.assertEqual(observed, [expected_timeout, expected_timeout])

    def test_rule_json_timeout_validation_fails_closed(self):
        self.make_pack("timeout-case")
        omitted = repo_rules.load_rule_packs(self.home)[0]
        self.assertIsNone(omitted.timeout_secs)
        self.assertIsNone(omitted.produce_timeout_secs)
        self.assertNotIn("timeout_secs", omitted.to_dict())
        self.assertNotIn("produce_timeout_secs", omitted.to_dict())

        # Serialized pack JSON (as emitted by `hflow rules show`) round-trips cleanly
        # whether neither, either, or both timeout fields are configured.
        for cfg, expected_present, expected_absent in (
            ({}, (), ("timeout_secs", "produce_timeout_secs")),
            ({"timeout_secs": 450}, ("timeout_secs",), ("produce_timeout_secs",)),
            ({"produce_timeout_secs": 2400}, ("produce_timeout_secs",), ("timeout_secs",)),
            ({"timeout_secs": 450, "produce_timeout_secs": 2400}, ("timeout_secs", "produce_timeout_secs"), ()),
        ):
            with self.subTest(roundtrip=cfg):
                pack_dir = self.make_pack("timeout-case", **cfg)
                serialized = repo_rules.load_rule_packs(self.home)[0].to_dict()
                for key in expected_present:
                    self.assertEqual(serialized[key], cfg[key])
                for key in expected_absent:
                    self.assertNotIn(key, serialized)
                (pack_dir / "rule.json").write_text(json.dumps(serialized), encoding="utf-8")
                reloaded = repo_rules.load_rule_packs(self.home)[0]
                self.assertEqual(reloaded.timeout_secs, cfg.get("timeout_secs"))
                self.assertEqual(reloaded.produce_timeout_secs, cfg.get("produce_timeout_secs"))

        for key in ("timeout_secs", "produce_timeout_secs"):
            for bad in (None, "300", True, False, 120.5, 0, -10, 29, 7201):
                with self.subTest(key=key, bad=bad):
                    self.make_pack("timeout-case", **{key: bad})
                    with self.assertRaisesRegex(ValueError, key):
                        repo_rules.load_rule_packs(self.home)

        # Updating delivery policy on an existing pack preserves timeout settings.
        self.make_pack("timeout-case", timeout_secs=420, produce_timeout_secs=2400)
        info = repo_rules.init_delivery_rule("timeout-case", target="open_pr", home=self.home)
        self.assertTrue(info["updated"])
        reloaded = repo_rules.load_rule_packs(self.home)[0]
        self.assertEqual((reloaded.timeout_secs, reloaded.produce_timeout_secs), (420, 2400))

    def test_init_pack_permissions_match_template_and_force(self):
        info = repo_rules.init_rule_pack("sample", repo_path=self.repo, title="Demo rules", home=self.home)
        pack = self.rules / "sample"
        self.assertEqual(info, {"ok": True, "pack_id": "sample", "path": str(pack)})
        for path, mode in ((pack, 0o700), (pack / "rule.json", 0o600),
                           (pack / "RULES.md", 0o600), (pack / "check.py", 0o700)):
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), mode)
        report = self.evaluate()
        self.assertEqual(report.matched_packs, ["sample"])
        self.assertTrue(report.passed)
        self.assertIn("Example check completed", report.results[0].summary)
        with self.assertRaises(FileExistsError):
            repo_rules.init_rule_pack("sample", home=self.home)
        self.assertIn("Demo rules", (pack / "RULES.md").read_text(encoding="utf-8"))
        repo_rules.init_rule_pack("sample", title="Updated", home=self.home, force=True)
        self.assertIn("Updated", (pack / "RULES.md").read_text(encoding="utf-8"))
        with self.assertRaisesRegex(ValueError, "Invalid pack ID"):
            repo_rules.init_rule_pack("../external", home=self.home)

    def _make_briefing_pack(self):
        pack = self.make_pack(
            "closeout", constraints=["stdlib only", "no live overwrite"],
            acceptance_criteria=["full unit suite passes", "full evals pass"],
            extra_verify_commands=["python3 scripts/check.py --tier all"],
            title="Repo closeout", briefing_markdown="Run the full-repo verification checklist.",
        )
        (pack / "RULES.md").write_text("Full verification: build, unit, evals.", encoding="utf-8")
        return pack

    def test_briefing_shard_scoped_false_keeps_repo_closeout_payload(self):
        self._make_briefing_pack()
        default = self.evaluate(stage="briefing")
        explicit = self.evaluate(stage="briefing", shard_scoped=False)
        for report in (default, explicit):
            self.assertEqual(report.merged_constraints, ["stdlib only", "no live overwrite"])
            self.assertEqual(report.merged_criteria, ["full unit suite passes", "full evals pass"])
            self.assertEqual(report.extra_verify_commands, ["python3 scripts/check.py --tier all"])
            self.assertEqual(
                report.briefing_blocks,
                ["## Repo closeout\n\nRun the full-repo verification checklist.\n\nFull verification: build, unit, evals."],
            )
            self.assertNotIn(repo_rules.SHARD_SCOPE_TEST_CONSTRAINT, report.merged_constraints)

    def test_briefing_shard_scoped_strips_closeout_payload_and_keeps_constraints(self):
        self._make_briefing_pack()
        report = self.evaluate(stage="briefing", shard_scoped=True)
        self.assertEqual(
            report.merged_constraints,
            ["stdlib only", "no live overwrite", repo_rules.SHARD_SCOPE_TEST_CONSTRAINT],
        )
        self.assertEqual(report.merged_criteria, [])
        self.assertEqual(report.extra_verify_commands, [])
        self.assertEqual(report.briefing_blocks, [])
        self.assertIn("required_checks", repo_rules.SHARD_SCOPE_TEST_CONSTRAINT)
        self.assertIn("NEVER", repo_rules.SHARD_SCOPE_TEST_CONSTRAINT)

    def test_shard_scoped_does_not_strip_non_briefing_stages(self):
        self._make_briefing_pack()
        report = self.evaluate(stage="verify", shard_scoped=True)
        self.assertEqual(report.merged_constraints, ["stdlib only", "no live overwrite"])
        self.assertEqual(report.merged_criteria, ["full unit suite passes", "full evals pass"])
        self.assertEqual(report.extra_verify_commands, ["python3 scripts/check.py --tier all"])
        self.assertEqual(
            report.briefing_blocks,
            ["## Repo closeout\n\nRun the full-repo verification checklist.\n\nFull verification: build, unit, evals."],
        )
        self.assertNotIn(repo_rules.SHARD_SCOPE_TEST_CONSTRAINT, report.merged_constraints)

    def test_briefing_shard_scoped_without_matched_packs_still_adds_guardrail(self):
        report = self.evaluate(stage="briefing", shard_scoped=True)
        self.assertEqual(report.status, "no_rules")
        self.assertEqual(report.merged_constraints, [repo_rules.SHARD_SCOPE_TEST_CONSTRAINT])
        self.assertEqual(report.merged_criteria, [])
        self.assertEqual(report.extra_verify_commands, [])
        self.assertEqual(report.briefing_blocks, [])

    def test_repo_rule_criteria_set_unions_constraints_and_acceptance_criteria(self):
        self.make_pack(
            "early", priority=1, constraints=["Keep API", "Existing"], acceptance_criteria=["Tests pass"],
        )
        self.make_pack(
            "late", constraints=["Keep API", "Keep data"], acceptance_criteria=["Tests pass", "Load old data"],
        )
        packs = repo_rules.load_rule_packs(self.home)
        self.assertEqual(
            repo_rules.repo_rule_criteria_set(packs),
            {"Keep API", "Existing", "Tests pass", "Keep data", "Load old data"},
        )
        self.assertEqual(repo_rules.repo_rule_criteria_set(()), set())

    def spec(self, **kwargs):
        return ExecutionSpec(
            task_id="t1", project="demo", repo_path=str(self.repo), title="T", description="D", **kwargs,
        )

    def test_delivery_parse_valid_and_roundtrip(self):
        self.make_pack("ship", delivery={
            "autonomy": "strict", "target": "open_pr", "ship_mode": "agent", "min_confidence": 0.9,
            "max_fix_rounds": 3, "ci_timeout_secs": 60, "dual_for_high_risk": True, "notify_inbox": False,
            "required_gates": ["verify"], "ship_steps": ["make ship"], "forbid_patterns": ["secret"],
            "judge": {"slot": "high", "min_confidence": 0.5}, "target_branch": "main",
        })
        pack = repo_rules.load_rule_packs(self.home)[0]
        self.assertEqual(pack.delivery["autonomy"], "strict")
        self.assertEqual(pack.delivery["judge_slot"], "high")
        self.assertEqual(pack.delivery["min_confidence"], 0.9)
        self.assertEqual(DeliveryPolicy.from_dict(pack.delivery).to_dict(), pack.delivery)
        self.assertEqual(pack.to_dict()["delivery"], pack.delivery)

    def test_delivery_parse_empty_and_aliases(self):
        for value in (None, {}):
            with self.subTest(value=value):
                self.make_pack("empty", delivery=value)
                self.assertEqual(repo_rules.load_rule_packs(self.home)[0].delivery, {})
        self.make_pack("empty", deliveryPolicy={"shipMode": "agent", "target": "local_commit"})
        pack = repo_rules.load_rule_packs(self.home)[0]
        self.assertEqual((pack.delivery["ship_mode"], pack.delivery["target"]), ("agent", "local_commit"))

    def test_delivery_parse_rejects_invalid(self):
        invalid = (
            "judge", {"autonomy": "yolo"}, {"autonomy": 1}, {"target": "nowhere"}, {"ship_mode": "ssh"},
            {"min_confidence": 1.5}, {"min_confidence": True}, {"min_confidence": "0.5"},
            {"max_fix_rounds": 11}, {"max_fix_rounds": 1.5}, {"max_fix_rounds": True},
            {"ci_timeout_secs": 29}, {"ci_timeout_secs": 7201}, {"ci_timeout_secs": False},
            {"notify_inbox": "yes"}, {"dual_for_high_risk": 1}, {"notify_on_delivered": "x"},
            {"reuse_qa_verdict": "false"}, {"reuse_qa_verdict": "true"}, {"reuse_qa_verdict": 0},
            {"reuse_qa_verdict": 1}, {"reuse_qa_verdict": None}, {"reuseQaVerdict": "false"},
            {"ship_steps": "make"}, {"ship_steps": [""]}, {"forbid_patterns": [1]},
            {"human_escalation_triggers": ["ok", " "]}, {"judge": []}, {"judge": {"slot": 1}},
            {"judge": {"bogus": 1}}, {"target_branch": 3},
        )
        for delivery in invalid:
            with self.subTest(delivery=delivery):
                self.make_pack("bad", delivery=delivery)
                with self.assertRaises(ValueError):
                    repo_rules.load_rule_packs(self.home)

    def test_delivery_reuse_qa_verdict_parse_roundtrip_and_enrichment(self):
        for key, value in (
            ("reuse_qa_verdict", False),
            ("reuse_qa_verdict", True),
            ("reuseQaVerdict", False),
            ("reuseQaVerdict", True),
        ):
            with self.subTest(key=key, value=value):
                self.make_pack("ship", delivery={
                    "autonomy": "judge",
                    "ship_mode": "shell",
                    "required_gates": ["verify", "qa", "closeout"],
                    key: value,
                })
                pack = repo_rules.load_rule_packs(self.home)[0]
                self.assertIs(pack.delivery["reuse_qa_verdict"], value)
                self.assertIn("reuse_qa_verdict", pack.delivery["_explicit_fields"])
                roundtripped = DeliveryPolicy.from_dict(pack.delivery)
                self.assertIs(roundtripped.reuse_qa_verdict, value)
                self.assertEqual(roundtripped.to_dict(), pack.delivery)

        # Pack False inherited when spec omits reuse_qa_verdict; explicit spec True wins on top.
        self.make_pack("ship", delivery={"autonomy": "judge", "reuse_qa_verdict": False})
        inherited, _ = repo_rules.enrich_execution_spec(self.spec(), home=self.home)
        self.assertIs(inherited.delivery.reuse_qa_verdict, False)

        override_true, _ = repo_rules.enrich_execution_spec(
            self.spec(delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "reuse_qa_verdict": True})),
            home=self.home,
        )
        self.assertIs(override_true.delivery.reuse_qa_verdict, True)

        self.make_pack("ship", delivery={"autonomy": "judge", "reuse_qa_verdict": True})
        override_false, _ = repo_rules.enrich_execution_spec(
            self.spec(delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "reuse_qa_verdict": False})),
            home=self.home,
        )
        self.assertIs(override_false.delivery.reuse_qa_verdict, False)

    def test_enrich_delivery_from_pack_and_target_branch(self):
        self.make_pack("ship", delivery={"autonomy": "judge", "target": "open_pr", "target_branch": "release"})
        spec, matched = repo_rules.enrich_execution_spec(self.spec(), home=self.home)
        self.assertEqual([pack.pack_id for pack in matched], ["ship"])
        self.assertEqual((spec.delivery.autonomy, spec.delivery.target), ("judge", "open_pr"))
        self.assertEqual(spec.delivery.source_pack, "ship")
        self.assertEqual(spec.target_branch, "release")
        kept, _ = repo_rules.enrich_execution_spec(self.spec(target_branch="dev"), home=self.home)
        self.assertEqual(kept.target_branch, "dev")

    def test_enrich_delivery_preserves_explicit_spec_fields(self):
        self.make_pack("ship", delivery={
            "autonomy": "strict", "target": "open_pr", "ship_steps": ["make ship"], "max_fix_rounds": 4,
        })
        cli = DeliveryPolicy.from_dict("judge")
        spec, _ = repo_rules.enrich_execution_spec(self.spec(delivery=cli), home=self.home)
        self.assertEqual(spec.delivery.autonomy, "judge")
        self.assertEqual(spec.delivery.target, "open_pr")
        self.assertEqual(spec.delivery.ship_steps, ["make ship"])
        self.assertEqual(spec.delivery.max_fix_rounds, 4)
        self.assertEqual(spec.delivery.source_pack, "ship")
        self.assertIn("ship_steps", spec.delivery.explicit_fields())
        spec, _ = repo_rules.enrich_execution_spec(
            self.spec(delivery=DeliveryPolicy.from_dict({"target": "local_commit", "ship_steps": ["x"]})),
            home=self.home,
        )
        self.assertEqual((spec.delivery.target, spec.delivery.ship_steps), ("local_commit", ["x"]))
        self.assertEqual(spec.delivery.autonomy, "strict")

    def test_enrich_without_pack_delivery_keeps_spec(self):
        self.make_pack("plain")
        spec, _ = repo_rules.enrich_execution_spec(self.spec(), home=self.home)
        self.assertTrue(spec.delivery.is_default())
        self.assertIsNone(spec.target_branch)

    def test_resolve_repo_delivery_uses_highest_priority_pack(self):
        self.assertEqual(repo_rules.resolve_repo_delivery(self.repo, home=self.home), ("", {}))
        self.make_pack("plain", priority=1)
        self.make_pack("low", priority=50, delivery={"target": "local_merge"})
        self.make_pack("high", priority=10, delivery={"target": "push_branch"})
        pack_id, delivery = repo_rules.resolve_repo_delivery(self.repo, home=self.home)
        self.assertEqual((pack_id, delivery["target"]), ("high", "push_branch"))

    def test_init_delivery_rule_creates_and_updates_non_destructively(self):
        info = repo_rules.init_delivery_rule(
            "ship", repo_path=self.repo, target="open_pr", ship_steps=["make ship"], home=self.home,
        )
        pack = self.rules / "ship"
        self.assertEqual((info["ok"], info["updated"], info["path"]), (True, False, str(pack)))
        self.assertEqual(stat.S_IMODE((pack / "rule.json").stat().st_mode), 0o600)
        self.assertEqual(info["delivery"]["autonomy"], "judge")
        self.assertEqual(repo_rules.resolve_repo_delivery(self.repo, home=self.home)[0], "ship")

        path = pack / "rule.json"
        raw = json.loads(path.read_text(encoding="utf-8"))
        raw.update(constraints=["keep"], acceptance_criteria=["ok"], default_verify_command="true")
        raw["delivery"]["min_confidence"] = 0.7
        path.write_text(json.dumps(raw), encoding="utf-8")
        info = repo_rules.init_delivery_rule(
            "ship", target="local_merge", autonomy="strict", target_branch="main", forbid_patterns=["token"],
            home=self.home,
        )
        self.assertTrue(info["updated"])
        after = json.loads(path.read_text(encoding="utf-8"))
        for key in ("match", "constraints", "acceptance_criteria", "default_verify_command", "ui_verify", "stages"):
            self.assertEqual(after[key], raw[key])
        self.assertEqual(after["delivery"], {
            "autonomy": "strict", "target": "local_merge", "ship_mode": "shell", "min_confidence": 0.7,
            "ship_steps": ["make ship"], "target_branch": "main", "forbid_patterns": ["token"],
        })
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(repo_rules.load_rule_packs(self.home)[0].delivery, info["delivery"])

    def test_init_delivery_rule_validates_inputs(self):
        for kwargs in ({"target": "x"}, {"autonomy": "x"}, {"ship_mode": "x"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                repo_rules.init_delivery_rule("ship", home=self.home, **kwargs)
        self.assertFalse((self.rules / "ship").exists())


if __name__ == "__main__":
    unittest.main()
