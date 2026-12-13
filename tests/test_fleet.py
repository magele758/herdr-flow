import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from hflow.contracts import FleetNode
from hflow.fleet import GitBranchHub, RemoteTmuxExecutor, sync_hflow_to_nodes


BASE_SHA = "a" * 40
WORKER_SHA = "b" * 40
ENDPOINT = "ssh://git-hub/~/hflow-git-hub/project.git"
ATTEMPT_REF = "refs/hflow/attempts/task-worker-1234"


def proc(code=0, stdout="", stderr=""):
    return subprocess.CompletedProcess([], code, stdout, stderr)


def shell(script, home, timeout=10, extra_env=None):
    env = {**os.environ, "HOME": str(home), **(extra_env or {})}
    return subprocess.run(
        ["sh", "-c", script], env=env, capture_output=True, text=True, timeout=timeout,
    )


class GitBranchHubTests(unittest.TestCase):
    def test_prepare_reports_remote_path_aliases_and_baseline(self):
        path = "/home/worker/.hflow-worktrees/project/task-worker"
        with patch("hflow.fleet.subprocess.run", return_value=proc(stdout=f"{BASE_SHA}\n{path}\n")) as run:
            result = GitBranchHub().prepare_remote_worktree(
                "worker", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
            )
        self.assertTrue(result["ok"])
        self.assertEqual(result["base_sha"], BASE_SHA)
        self.assertEqual(result["branch"], "opc/task/worker")
        for key in ("work_dir", "worktree", "path"):
            self.assertEqual(result[key], path)
        self.assertEqual(result["error"], "")
        script = run.call_args.args[0][-1]
        self.assertIn("set -eu", script)
        self.assertIn("refs/heads/opc/task/base", script)
        self.assertIn(BASE_SHA, script)

    def test_prepare_rejects_failed_commands_missing_output_and_wrong_baseline(self):
        for response in (
            proc(1, stdout=f"{BASE_SHA}\n/home/worker\n", stderr="fetch failed"),
            None,
            subprocess.TimeoutExpired("ssh", 180),
            proc(stdout="/home/worker\n"),
            proc(stdout=f"{WORKER_SHA}\n/home/worker\n"),
        ):
            with self.subTest(response=response):
                run = Mock(side_effect=[response])
                result = GitBranchHub(run_cmd=run).prepare_remote_worktree(
                    "worker", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
                )
                self.assertFalse(result["ok"])
                self.assertTrue(result["error"])
                self.assertEqual(result["base_sha"], "")
                self.assertEqual(result["work_dir"], result["path"])
                self.assertEqual(result["work_dir"], result["worktree"])

    def test_push_specified_sha_uses_hub_without_resolving_head(self):
        run = Mock(side_effect=[proc(stdout="hub-ok\n"), proc(), proc()])
        result = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run).push_base_branch(
            "/repo", "project", "task", base_sha=BASE_SHA, allow_origin_fallback=False,
        )
        self.assertTrue(result["ok"])
        self.assertEqual(result["endpoint"], ENDPOINT)
        self.assertEqual(result["base_sha"], BASE_SHA)
        self.assertEqual(result["branch"], "opc/task/base")
        self.assertEqual(result["error"], "")
        argv = run.call_args.args[0]
        self.assertEqual(argv[:4], ["git", "-C", "/repo", "push"])
        self.assertEqual(argv[-2:], [ENDPOINT, f"{BASE_SHA}:refs/heads/opc/task/base"])
        self.assertEqual(run.call_count, 3)

    def test_push_legacy_base_ref_is_resolved_and_origin_is_reported(self):
        run = Mock(side_effect=[proc(stdout=BASE_SHA), proc(255), proc()])
        result = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run).push_base_branch("/repo", "project", "task", "main")
        self.assertTrue(result["ok"])
        self.assertEqual(result["endpoint"], "origin")
        self.assertEqual(result["remote"], "origin")
        self.assertTrue(result["fallback_origin"])
        self.assertEqual(run.call_args_list[0].args[0][-1], "main^{commit}")
        self.assertEqual(run.call_args.args[0][-2:], ["origin", f"{BASE_SHA}:refs/heads/opc/task/base"])

    def test_push_origin_disabled_for_unreachable_hub_and_failed_push(self):
        for responses in (
            [proc(255)],
            [proc(stdout="hub-ok"), proc(), None],
            [proc(stdout="hub-ok"), proc(), proc(1, stderr="rejected")],
        ):
            with self.subTest(responses=responses):
                run = Mock(side_effect=responses)
                result = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run).push_base_branch(
                    "/repo", "project", "task", base_sha=BASE_SHA, allow_origin_fallback=False,
                )
                self.assertFalse(result["ok"])
                self.assertEqual(result["endpoint"], ENDPOINT)
                self.assertTrue(result["error"])
                self.assertFalse(result["fallback_origin"])
                self.assertTrue(all("origin" not in call.args[0] for call in run.call_args_list))

    def test_fetch_creates_distinct_explicit_attempt_refs_and_resolves_each(self):
        run = Mock(side_effect=[proc(), proc(stdout=WORKER_SHA), proc(), proc(stdout=BASE_SHA)])
        hub = GitBranchHub(run_cmd=run)
        first = hub.fetch_worker_branch("/repo", ENDPOINT, "opc/task/worker", attempt_id="try / one")
        second = hub.fetch_worker_branch("/repo", ENDPOINT, "refs/heads/opc/task/worker", attempt_id="try / one")
        for index, result in enumerate((first, second)):
            self.assertTrue(result["ok"])
            self.assertEqual(result["endpoint"], ENDPOINT)
            ref = result["ref"]
            self.assertRegex(ref, r"^refs/hflow/attempts/try-one-[0-9a-f]+$")
            fetch = run.call_args_list[2 * index].args[0]
            self.assertIn("--no-write-fetch-head", fetch)
            self.assertEqual(fetch[-2:], [ENDPOINT, f"refs/heads/opc/task/worker:{ref}"])
            self.assertEqual(run.call_args_list[2 * index + 1].args[0][-1], f"{ref}^{{commit}}")
        self.assertEqual(first["sha"], WORKER_SHA)
        self.assertEqual(second["sha"], BASE_SHA)
        self.assertNotEqual(first["ref"], second["ref"])

    def test_fetch_failure_never_reports_a_ref_or_sha(self):
        for responses in ([proc(1, stderr="branch missing")], [proc(), proc(stdout="not a SHA")]):
            with self.subTest(responses=responses):
                run = Mock(side_effect=responses)
                result = GitBranchHub(run_cmd=run).fetch_worker_branch("/repo", ENDPOINT, "opc/task/worker")
                self.assertFalse(result["ok"])
                self.assertEqual(result["ref"], "")
                self.assertEqual(result["sha"], "")
                self.assertTrue(result["error"])
                self.assertEqual(run.call_count, len(responses))

    def test_import_switches_to_fetched_sha_and_rechecks_head(self):
        for branch, switch in (
            (None, ["switch", "--detach", WORKER_SHA]),
            ("refs/heads/qa/result", ["switch", "-C", "qa/result", WORKER_SHA]),
        ):
            with self.subTest(branch=branch):
                responses = [proc(), proc(stdout=WORKER_SHA), proc()]
                if branch:
                    responses.append(proc())
                run = Mock(side_effect=[*responses, proc(), proc(stdout=WORKER_SHA)])
                result = GitBranchHub(run_cmd=run).import_fetched_ref("/qa", ATTEMPT_REF, branch)
                self.assertTrue(result["ok"])
                self.assertEqual(result["sha"], WORKER_SHA)
                self.assertEqual(run.call_args_list[-2].args[0], ["git", "-C", "/qa", *switch])
                self.assertEqual(run.call_args.args[0][-1], "HEAD^{commit}")

    def test_import_refuses_dirty_worktree_and_detects_wrong_head(self):
        for responses, expected in (
            ([proc(), proc(stdout=WORKER_SHA), proc(stdout=" M code.py\n")], "uncommitted"),
            ([proc(), proc(stdout=WORKER_SHA), proc(), proc(), proc(stdout=BASE_SHA)], "does not match"),
        ):
            with self.subTest(expected=expected):
                run = Mock(side_effect=responses)
                result = GitBranchHub(run_cmd=run).import_fetched_ref("/qa", ATTEMPT_REF)
                self.assertFalse(result["ok"])
                self.assertIn(expected, result["error"])
                self.assertEqual(run.call_count, len(responses))

    @unittest.skipUnless(shutil.which("git"), "Git required for local repository test")
    def test_git_roundtrip_imports_files_from_hub_into_qa_worktree(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            local, remote = root / "local", root / "hub.git"
            env = {
                **os.environ,
                "GIT_AUTHOR_NAME": "Fleet Test", "GIT_COMMITTER_NAME": "Fleet Test",
                "GIT_AUTHOR_EMAIL": "fleet@example.test", "GIT_COMMITTER_EMAIL": "fleet@example.test",
            }

            def git(*args, input=None):
                return subprocess.run(
                    ["git", *map(str, args)], input=input, env=env, capture_output=True,
                    text=True, check=True, timeout=10,
                ).stdout.strip()

            git("init", "--bare", remote)
            git("init", local)
            base_tree = git("-C", local, "mktree", input="")
            base = git("-C", local, "commit-tree", base_tree, "-m", "baseline")
            blob = git("-C", local, "hash-object", "-w", "--stdin", input="worker code\n")
            tree = git("-C", local, "mktree", input=f"100644 blob {blob}\tcode.py\n")
            worker = git("-C", local, "commit-tree", tree, "-p", base, "-m", "worker change")
            git("-C", local, "switch", "--detach", base)
            git("-C", local, "push", remote, f"{worker}:refs/heads/opc/task/worker")

            def run(argv, timeout):
                if argv[0] == "ssh":
                    return shell(argv[-1], root, timeout)
                return subprocess.run(argv, env=env, capture_output=True, text=True, timeout=timeout)

            hub = GitBranchHub(run_cmd=run)
            with patch.object(hub, "ensure_bare_repo", return_value=(True, str(remote))):
                pushed = hub.push_base_branch(str(local), "project", "task", base_sha=base)
            self.assertTrue(pushed["ok"], pushed)
            prepared = hub.prepare_remote_worktree(
                "worker", str(remote), "project", "task", "worker", pushed["branch"], base,
            )
            self.assertTrue(prepared["ok"], prepared)
            self.assertEqual(git("-C", prepared["path"], "rev-parse", "HEAD"), base)
            fetched = hub.fetch_worker_branch(str(local), str(remote), "opc/task/worker")
            self.assertTrue(fetched["ok"], fetched)
            self.assertEqual(fetched["sha"], worker)
            self.assertFalse((local / ".git" / "FETCH_HEAD").exists())
            qa_worktree = root / "qa"
            git("-C", local, "worktree", "add", "--detach", qa_worktree, base)
            imported = hub.import_fetched_ref(str(qa_worktree), fetched["ref"], "qa/result")
            self.assertTrue(imported["ok"], imported)
            self.assertEqual(git("-C", qa_worktree, "rev-parse", "HEAD"), worker)
            self.assertEqual(git("-C", local, "rev-parse", "HEAD"), base)
            self.assertEqual((qa_worktree / "code.py").read_text(), "worker code\n")

    def test_prepare_script_includes_best_effort_reflink_hydration(self):
        with patch("hflow.fleet.subprocess.run", return_value=proc(stdout=f"{BASE_SHA}\n/home/worker/tree\n")) as run:
            result = GitBranchHub().prepare_remote_worktree(
                "worker", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
            )
        self.assertTrue(result["ok"], result)
        script = run.call_args.args[0][-1]
        self.assertIn("set -eu", script)
        self.assertIn('case "$HFLOW_WORKSPACE_HYDRATION" in', script)
        self.assertIn("off)", script)
        self.assertIn(".hflow-worktrees/project/.warm-cache", script)
        self.assertIn("cp -a --reflink=always", script)
        self.assertIn('git -C "$dest" check-ignore -q -- "$rel"', script)
        self.assertIn('git -C "$dest" ls-files -- "$rel"', script)
        self.assertIn('ln -s "$src" "$dst"', script)
        self.assertIn(">/dev/null 2>&1 || true", script)
        self.assertLess(script.index('switch -C'), script.index("cp -a --reflink=always"))
        self.assertLess(script.index("cp -a --reflink=always"), script.index("printf '%s\\n%s\\n'"))
        tail = [line for line in script.splitlines() if line.strip()][-1]
        self.assertIn("printf '%s\\n%s\\n'", tail)
        checked = subprocess.run(["sh", "-n", "-c", script], capture_output=True, text=True, timeout=10)
        self.assertEqual(checked.returncode, 0, checked.stderr)

    def test_prepare_script_pins_workspace_hydration_off(self):
        with patch.dict(os.environ, {"HFLOW_WORKSPACE_HYDRATION": "off"}):
            with patch("hflow.fleet.subprocess.run", return_value=proc(stdout=f"{BASE_SHA}\n/home/worker/tree\n")) as run:
                GitBranchHub().prepare_remote_worktree(
                    "worker", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
                )
        script = run.call_args.args[0][-1]
        self.assertIn("HFLOW_WORKSPACE_HYDRATION=off", script)
        self.assertIn("cp -a --reflink=always", script)

    @unittest.skipUnless(shutil.which("git") and shutil.which("sh"), "Git and sh required")
    def test_prepare_remote_warm_cache_hydration_keeps_stdout_to_two_lines(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            local, remote = root / "local", root / "hub.git"
            env = {
                **os.environ,
                "GIT_AUTHOR_NAME": "Fleet Test", "GIT_COMMITTER_NAME": "Fleet Test",
                "GIT_AUTHOR_EMAIL": "fleet@example.test", "GIT_COMMITTER_EMAIL": "fleet@example.test",
            }

            def git(*args, input=None):
                return subprocess.run(
                    ["git", *map(str, args)], input=input, env=env, capture_output=True,
                    text=True, check=True, timeout=15,
                ).stdout.strip()

            git("init", "--bare", remote)
            git("init", local)
            (local / ".gitignore").write_text("node_modules/\ndist/\nbuild/\n", encoding="utf-8")
            (local / "keep.txt").write_text("tracked\n", encoding="utf-8")
            pinned = local / "vendor" / "build"
            pinned.mkdir(parents=True)
            (pinned / "pinned.txt").write_text("pinned\n", encoding="utf-8")
            git("-C", local, "add", ".gitignore", "keep.txt")
            git("-C", local, "add", "-f", "vendor/build/pinned.txt")
            git("-C", local, "commit", "-m", "baseline")
            base = git("-C", local, "rev-parse", "HEAD")
            git("-C", local, "push", remote, f"{base}:refs/heads/opc/task/base")

            warm = root / ".hflow-worktrees" / "project" / ".warm-cache"
            (warm / "node_modules" / "pkg").mkdir(parents=True)
            (warm / "node_modules" / "pkg" / "index.js").write_text("module\n", encoding="utf-8")
            (warm / "dist").mkdir()
            (warm / "dist" / "app.js").write_text("bundle\n", encoding="utf-8")
            (warm / "pkg" / "build").mkdir(parents=True)
            (warm / "pkg" / "build" / "out.txt").write_text("built\n", encoding="utf-8")
            (warm / "pkg" / "node_modules").mkdir(parents=True)
            (warm / "pkg" / "node_modules" / "leaf.txt").write_text("leaf\n", encoding="utf-8")
            (warm / "pkg" / "out").mkdir(parents=True)
            (warm / "pkg" / "out" / "nope.txt").write_text("no\n", encoding="utf-8")
            (warm / "out").mkdir()
            (warm / "out" / "nope.txt").write_text("no\n", encoding="utf-8")
            (warm / "vendor" / "build").mkdir(parents=True)
            (warm / "vendor" / "build" / "extra.txt").write_text("extra\n", encoding="utf-8")

            mode = {"value": "auto"}
            captured: list[subprocess.CompletedProcess[str]] = []

            def run(argv, timeout):
                if argv[0] == "ssh":
                    result = shell(argv[-1], root, timeout, {"HFLOW_WORKSPACE_HYDRATION": mode["value"]})
                    captured.append(result)
                    return result
                return subprocess.run(argv, env=env, capture_output=True, text=True, timeout=timeout)

            hub = GitBranchHub(run_cmd=run)
            prepared = hub.prepare_remote_worktree(
                "worker", str(remote), "project", "task", "worker", "opc/task/base", base,
            )
            self.assertTrue(prepared["ok"], prepared)
            stdout_lines = captured[-1].stdout.splitlines()
            self.assertEqual(stdout_lines, [base, prepared["path"]])
            self.assertNotIn("reflink", captured[-1].stdout)
            dest = Path(prepared["path"])
            self.assertEqual((dest / "node_modules" / "pkg" / "index.js").read_text(encoding="utf-8"), "module\n")
            self.assertEqual((dest / "dist" / "app.js").read_text(encoding="utf-8"), "bundle\n")
            self.assertFalse((dest / "dist").is_symlink())
            self.assertEqual((dest / "pkg" / "build" / "out.txt").read_text(encoding="utf-8"), "built\n")
            self.assertEqual((dest / "pkg" / "node_modules" / "leaf.txt").read_text(encoding="utf-8"), "leaf\n")
            self.assertFalse((dest / "pkg" / "out").exists())
            self.assertFalse((dest / "out").exists())
            self.assertEqual((dest / "vendor" / "build" / "pinned.txt").read_text(encoding="utf-8"), "pinned\n")
            self.assertFalse((dest / "vendor" / "build" / "extra.txt").exists())
            status = subprocess.run(
                ["git", "-C", str(dest), "status", "--porcelain"],
                capture_output=True, text=True, timeout=10, check=True,
            )
            self.assertEqual(status.stdout, "")

            modules = dest / "node_modules"
            if modules.is_symlink():
                modules.unlink()
            else:
                shutil.rmtree(modules)
            modules.mkdir()
            (modules / "sentinel").write_text("keep", encoding="utf-8")
            again = hub.prepare_remote_worktree(
                "worker", str(remote), "project", "task", "worker", "opc/task/base", base,
            )
            self.assertTrue(again["ok"], again)
            self.assertEqual(captured[-1].stdout.splitlines(), [base, again["path"]])
            self.assertEqual((modules / "sentinel").read_text(encoding="utf-8"), "keep")
            self.assertFalse((modules / "pkg").exists())

            mode["value"] = "off"
            skipped = hub.prepare_remote_worktree(
                "worker", str(remote), "project", "task", "off", "opc/task/base", base,
            )
            self.assertTrue(skipped["ok"], skipped)
            self.assertEqual(captured[-1].stdout.splitlines(), [base, skipped["path"]])
            quiet = Path(skipped["path"])
            self.assertFalse((quiet / "node_modules").exists())
            self.assertFalse((quiet / "dist").exists())
            self.assertFalse((quiet / "pkg" / "build").exists())


class RemoteTmuxExecutorTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet ' ")
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.work = self.home / "work dir"
        self.work.mkdir()
        self.ready = self.work / "ready"
        fake_tmux = self.home / "tmux"
        fake_tmux.write_text(
            "#!/bin/sh\n"
            'case "$1" in\n'
            '  new-session)\n'
            '    cd "$6" || exit 1\n'
            '    shift 6\n'
            '    if [ ! -f "$HOME/running" ]; then\n'
            '      "$@"\n'
            '      echo "$?" > "$HOME/runner-rc"\n'
            '    fi\n'
            '    exit 0;;\n'
            '  has-session) [ "$3" = "=hf-test" ] && [ -f "$HOME/running" ];;\n'
            'esac\n',
        )
        fake_tmux.chmod(0o755)
        self.run = Mock(side_effect=self.run_ssh)
        self.executor = RemoteTmuxExecutor(run_cmd=self.run)

    def run_ssh(self, argv, timeout):
        self.assertEqual(argv[-2], "worker")
        return shell(argv[-1], self.home, timeout, {"PATH": f"{self.home}{os.pathsep}{os.environ['PATH']}"})

    def spawn(self, command, **options):
        result = self.executor.spawn("worker", "hf-test", "~/work dir", str(command), str(self.ready), **options)
        self.assertTrue(result["ok"], result)
        return result

    def test_runner_exit_code_is_preserved_and_push_is_skipped(self):
        attempt = 'task/"1'
        launch = self.spawn("exit 23", attempt_id=attempt, push_command="touch push-ran")
        marker = json.loads(Path(launch["done_file"]).read_text())
        self.assertEqual(marker, {"exit_code": 23, "ok": False, "push_ok": False, "attempt_id": attempt})
        self.assertEqual((self.home / "runner-rc").read_text().strip(), "23")
        self.assertFalse((self.work / "push-ran").exists())
        self.assertFalse(self.ready.exists())
        poll = self.executor.poll("worker", "hf-test", launch["ready_file"], attempt)
        self.assertEqual(poll["status"], "failed")
        self.assertFalse(poll["ok"])
        self.assertEqual(poll["exit_code"], 23)

    def test_push_failure_is_not_ready_even_if_followed_by_successful_command(self):
        launch = self.spawn("touch runner-ran", push_command="sh -c 'exit 19'; touch should-not-run")
        self.assertTrue((self.work / "runner-ran").exists())
        self.assertFalse((self.work / "should-not-run").exists())
        poll = self.executor.poll("worker", "hf-test", launch["done_file"])
        self.assertEqual((poll["status"], poll["exit_code"], poll["push_ok"]), ("failed", 19, False))
        self.assertEqual(self.executor.status("worker", "hf-test", str(self.ready)), "EXITED")

    def test_successful_runner_and_push_publish_completed(self):
        launch = self.spawn("touch runner-ran", push_command="touch push-ran")
        self.assertTrue((self.work / "push-ran").exists())
        other_executor = RemoteTmuxExecutor(run_cmd=self.run)
        poll = other_executor.poll("worker", "hf-test", launch["done_file"], launch["attempt_id"])
        self.assertEqual((poll["status"], poll["ok"], poll["push_ok"], poll["exit_code"]), ("completed", True, True, 0))
        self.assertEqual(self.executor.status("worker", "hf-test", str(self.ready)), "READY")

    def test_retry_and_new_attempt_ignore_old_ready_and_result_files(self):
        self.ready.write_text("READY\n")
        first = self.spawn("true", attempt_id="same-id")
        (self.home / "running").touch()
        retry = self.spawn("true", attempt_id="same-id")
        new = self.spawn("true")
        self.assertNotEqual(first["done_file"], retry["done_file"])
        self.assertNotEqual(retry["done_file"], new["done_file"])
        for launch in (retry, new):
            self.assertEqual(self.executor.poll("worker", "hf-test", launch["done_file"])["status"], "running")
        self.assertEqual(self.executor.status("worker", "hf-test", str(self.ready)), "WORKING")
        wrong_attempt = self.executor.poll("worker", "hf-test", first["done_file"], new["attempt_id"])
        self.assertEqual(wrong_attempt["status"], "failed")
        self.assertEqual(self.ready.read_text(), "READY\n")
        (self.home / "running").unlink()
        no_marker = self.executor.poll("worker", "hf-test", new["done_file"])
        self.assertEqual(no_marker["status"], "failed")
        self.assertIsNone(no_marker["exit_code"])

    def test_ssh_disconnect_does_not_consume_even_valid_json(self):
        old = json.dumps({"exit_code": 0, "ok": True, "push_ok": True, "attempt_id": "old"})
        for response in (proc(255, stdout=old, stderr="connection reset"), None, subprocess.TimeoutExpired("ssh", 12)):
            with self.subTest(response=response):
                executor = RemoteTmuxExecutor(run_cmd=Mock(side_effect=[response, response]))
                outcome = executor.poll("worker", "hf-test", "done-old.json")
                self.assertEqual(outcome["status"], "ssh_unreachable")
                self.assertIsNone(outcome["ok"])
                self.assertIsNone(outcome["exit_code"])
                self.assertEqual(executor.status("worker", "hf-test", "done-old.json"), "SSH_UNREACHABLE")

    def test_failed_command_log_is_persisted_and_readable_after_exit(self):
        launch = self.spawn(
            "printf 'RESOURCE_EXHAUSTED: daily quota exhausted\\n' >&2; exit 1",
            attempt_id="att-quota",
            push_command="touch should-not-run",
        )
        poll = self.executor.poll("worker", "hf-test", launch["ready_file"], "att-quota")
        self.assertEqual(poll["status"], "failed")
        self.assertFalse(poll["ok"])
        self.assertEqual(poll["error"], "remote command or push failed")
        log_text = self.executor.read_log("worker", "hf-test", launch["ready_file"], lines=40)
        self.assertIn("RESOURCE_EXHAUSTED: daily quota exhausted", log_text)
        # Fresh executor instance can also read the persisted log from done_file path.
        other = RemoteTmuxExecutor(run_cmd=self.run)
        self.assertIn(
            "RESOURCE_EXHAUSTED: daily quota exhausted",
            other.read_log("worker", "hf-test", launch["done_file"], lines=40),
        )

    def test_salvage_git_work_pushes_partial_edits_excluding_done_markers(self):
        def run_git(*args):
            res = subprocess.run(["git", *map(str, args)], check=True, capture_output=True, text=True)
            return res.stdout.strip()

        bare = self.home / "bare.git"
        run_git("init", "--bare", bare)
        run_git("-C", self.work, "init", "-b", "main")
        run_git("-C", self.work, "config", "user.name", "Tester")
        run_git("-C", self.work, "config", "user.email", "tester@example.com")
        (self.work / "app.txt").write_text("base\n", encoding="utf-8")
        run_git("-C", self.work, "add", "app.txt")
        run_git("-C", self.work, "commit", "-qm", "base")
        base_sha = run_git("-C", self.work, "rev-parse", "HEAD")

        # Worker writes partial progress, prints quota error, and exits non-zero (creating done-*.json + .log).
        self.spawn(
            "printf 'partial progress\\n' > partial.txt; printf 'credit balance is too low\\n' >&2; exit 1",
            attempt_id="att-salvage",
        )
        salvaged = self.executor.salvage_git_work(
            "worker", "~/work dir", str(bare), "opc/task/worker", base_sha=base_sha,
        )
        self.assertTrue(salvaged["ok"], salvaged)
        self.assertTrue(salvaged["salvaged"], salvaged)
        pushed_tree = run_git("--git-dir", bare, "ls-tree", "-r", "--name-only", "refs/heads/opc/task/worker")
        self.assertIn("partial.txt", pushed_tree.splitlines())
        self.assertFalse(any(name.startswith("done-") for name in pushed_tree.splitlines()))

    def test_kill_distinguishes_absent_session_from_socket_permission_error(self):
        # Absent session ("can't find session") -> True; socket permission error -> False.
        fake_tmux = self.home / "tmux"
        fake_tmux.write_text(
            "#!/bin/sh\n"
            'if [ -f "$HOME/perm_denied" ]; then\n'
            '  echo "error connecting to /tmp/tmux-1000/default (Permission denied)" >&2\n'
            '  exit 1\n'
            'fi\n'
            'echo "can\'t find session: hf-test" >&2\n'
            'exit 1\n',
            encoding="utf-8",
        )
        fake_tmux.chmod(0o755)
        self.assertTrue(self.executor.kill("worker", "hf-test"))
        (self.home / "perm_denied").touch()
        self.assertFalse(self.executor.kill("worker", "hf-test"))


class SyncFleetTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet-sync-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "build artifact"
        self.source.write_bytes(b'#!/bin/sh\n[ "$1" = "--version" ] || exit 5\nprintf "hflow 3.0.0\\n"\n')
        self.remote_home = self.root / "remote home"
        self.remote_bin = self.remote_home / ".local" / "bin"
        self.remote_bin.mkdir(parents=True)
        self.target = self.remote_bin / "hflow"
        self.old = b'#!/bin/sh\nprintf "hflow 2.0.0\\n"\n'
        self.target.write_bytes(self.old)
        self.target.chmod(0o755)
        self.online = FleetNode("worker", "worker", online=True)
        self.corrupt = False
        self.run = Mock(side_effect=self.remote_run)

    def remote_run(self, argv, timeout):
        if argv[0] == "ssh":
            if argv[-2] == "went-offline":
                return proc(255, stderr="connection refused")
            return shell(argv[-1], self.remote_home, timeout)
        self.assertEqual(argv[0], "scp")
        self.assertTrue(argv[-1].startswith("worker:~/.local/bin/.hflow-"))
        _, _, filename = argv[-1].rpartition("/")
        shutil.copyfile(argv[-2], self.remote_bin / filename)
        if self.corrupt:
            (self.remote_bin / filename).write_text("corrupt upload")
        return proc()

    def test_atomic_install_verified_with_backup_and_offline_nodes(self):
        nodes = [
            self.online,
            FleetNode("offline", "offline"),
            FleetNode("went-offline", "went-offline", online=True),
            FleetNode("local", "local", is_local=True, online=True),
        ]
        results = sync_hflow_to_nodes(str(self.source), nodes, run_cmd=self.run)
        expected = hashlib.sha256(self.source.read_bytes()).hexdigest()
        synced = results["worker"]
        self.assertEqual(synced["status"], "synced")
        self.assertTrue(synced["ok"])
        self.assertEqual(synced["sha256"], expected)
        self.assertEqual(synced["remote_sha256"], expected)
        self.assertEqual(synced["remote_version"], "hflow 3.0.0")
        self.assertEqual(synced["error"], "")
        self.assertEqual(Path(synced["rollback_path"]).read_bytes(), self.old)
        self.assertEqual(self.target.read_bytes(), self.source.read_bytes())
        for alias in ("offline", "went-offline"):
            self.assertEqual(results[alias]["status"], "offline")
            self.assertFalse(results[alias]["ok"])
            self.assertEqual(results[alias]["sha256"], expected)
        self.assertNotIn("local", results)
        self.assertTrue(all("offline" not in call.args[0] for call in self.run.call_args_list))
        self.assertEqual(set(p.name for p in self.remote_bin.iterdir()), {"hflow", "hflow.prev"})

    def test_corrupt_upload_is_reported_without_replacing_live_binary(self):
        self.corrupt = True
        result = sync_hflow_to_nodes(str(self.source), [self.online], run_cmd=self.run)["worker"]
        self.assertEqual(result["status"], "checksum_mismatch")
        self.assertFalse(result["ok"])
        self.assertNotEqual(result["remote_sha256"], result["sha256"])
        self.assertEqual(self.target.read_bytes(), self.old)
        self.assertEqual(set(self.remote_bin.iterdir()), {self.target})

    def test_failed_version_check_restores_previous_install(self):
        self.source.write_bytes(b"#!/bin/sh\nprintf 'version failed\\n' >&2\nexit 33\n")
        result = sync_hflow_to_nodes(str(self.source), [self.online], run_cmd=self.run)["worker"]
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["ok"])
        self.assertIn("version failed", result["error"])
        self.assertEqual(result["remote_sha256"], result["sha256"])
        self.assertEqual(self.target.read_bytes(), self.old)
        self.assertEqual(Path(result["rollback_path"]).read_bytes(), self.old)


class PerMachineConcurrencyTests(unittest.TestCase):
    def test_select_node_enforces_machine_concurrency_and_planned_jobs(self):
        from hflow.contracts import FleetConfig, resolve_machine_concurrency_limit
        from hflow.fleet import _probe_script_for, select_node

        local = FleetNode("local", "local", is_local=True, online=True, available_clis=["claude"], active_jobs=1, load1=0.2, ncpu=8)
        worker1 = FleetNode("worker1", "worker1", is_local=False, online=True, available_clis=["claude"], active_jobs=0, load1=0.5, ncpu=8)
        limits = {"local": 2, "worker1": 1}

        self.assertEqual(resolve_machine_concurrency_limit("local", limits, 6), 2)
        self.assertEqual(resolve_machine_concurrency_limit("WORKER1", limits, 6), 1)
        self.assertEqual(resolve_machine_concurrency_limit("gpu-node", limits, 6), 6)

        # worker1 has 0 active (< 1), local has 1 active (< 2)
        pick1 = select_node([local, worker1], required_cli="claude", machine_limits=limits, default_limit=6)
        self.assertEqual(pick1.host_alias, "worker1")

        # Once worker1 has 1 planned job, it hits its limit of 1 and selection falls back to local
        pick2 = select_node(
            [local, worker1], required_cli="claude",
            machine_limits=limits, default_limit=6, planned_jobs={"worker1": 1},
        )
        self.assertEqual(pick2.host_alias, "local")

        # Once both hit capacity (local active=1 + planned=1 == 2, worker1 planned=1 == 1), no node eligible
        pick3 = select_node(
            [local, worker1], required_cli="claude",
            machine_limits=limits, default_limit=6, planned_jobs={"worker1": 1, "local": 1},
        )
        self.assertIsNone(pick3)

        # Probe script honors configured git_hub_base
        custom_probe = _probe_script_for("~/custom-git-hub")
        self.assertIn('"$HOME"/custom-git-hub', custom_probe)

        cfg = FleetConfig.from_dict({"defaultMaxConcurrent": 6, "machineConcurrency": {"local": 6, "GPU-NODE": 4}})
        self.assertEqual(cfg.default_max_concurrent, 6)
        self.assertEqual(cfg.machine_concurrency.get("local"), 6)
        self.assertEqual(cfg.machine_concurrency.get("GPU-NODE"), 4)

    def test_default_max_concurrent_jobs_is_sixteen(self):
        from hflow.contracts import DEFAULT_MAX_CONCURRENT_JOBS, FleetConfig

        self.assertEqual(DEFAULT_MAX_CONCURRENT_JOBS, 16)
        env = {key: value for key, value in os.environ.items() if key != "HFLOW_MAX_CONCURRENT_JOBS"}
        with tempfile.TemporaryDirectory() as home:
            env["HFLOW_HOME"] = home
            with patch.dict(os.environ, env, clear=True):
                cfg = FleetConfig.from_dict({})
        self.assertEqual(cfg.default_max_concurrent, 16)


if __name__ == "__main__":
    unittest.main()
