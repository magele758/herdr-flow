import base64
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from hflow.contracts import FleetNode
from hflow.fleet import (
    PROBE_SCRIPT,
    SSH_BASE_OPTS,
    GitBranchHub,
    RemoteInfraCircuitBreaker,
    RemoteTmuxExecutor,
    _parse_probe_output,
    _parse_wsl_distro_list,
    compute_capabilities_from_probe,
    is_remote_host_tripped,
    node_unavailable_reason,
    prepare_ssh_command,
    probe_node,
    record_remote_infra_failure,
    record_remote_infra_success,
    remote_host_circuit_state,
    reset_remote_infra_circuits,
    select_node,
    select_node_with_reason,
    ssh_argv_for_node,
    ssh_control_opts,
    sync_hflow_to_nodes,
    wrap_remote_command,
)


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

    def test_prepare_wraps_wsl_distro_and_uses_local_bare_repo_on_hub_host(self):
        import base64

        path = "/home/worker/.hflow-worktrees/project/task-worker"
        bare = "/home/worker/hflow-git-hub/project.git"
        # 1) Explicit or configured WSL distro wraps bash in wsl -d <distro> -- bash -c "bash <(echo ... | base64 -d)"
        run = Mock(return_value=proc(stdout=f"{BASE_SHA}\n{path}\n"))
        hub = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run)
        with patch("hflow.fleet._configured_wsl_distro", return_value="Ubuntu"):
            res_wsl = hub.prepare_remote_worktree(
                "win-box", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
            )
        self.assertTrue(res_wsl["ok"])
        wrapped = run.call_args.args[0][-1]
        self.assertIn("wsl -d Ubuntu -- bash -c", wrapped)
        b64 = wrapped.split("echo ", 1)[1].split(" | base64 -d", 1)[0]
        decoded = base64.b64decode(b64).decode("utf-8")
        self.assertIn("set -eu", decoded)
        self.assertIn(ENDPOINT, decoded)

        # 2) Self-hub host uses local bare repo path ($HOME/hflow-git-hub/project.git) instead of self-SSH URL
        run_hub = Mock(return_value=proc(stdout=f"{BASE_SHA}\n{path}\n{bare}\n"))
        hub_self = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run_hub)
        with patch("hflow.fleet._configured_wsl_distro", return_value=""):
            res_self = hub_self.prepare_remote_worktree(
                "GIT-HUB", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
            )
        self.assertTrue(res_self["ok"])
        self.assertEqual(res_self["remote_url"], ENDPOINT)
        self.assertEqual(res_self["push_remote_url"], bare)
        hub_script = run_hub.call_args.args[0][-1]
        self.assertIn('eff_remote="$HOME"/hflow-git-hub/project.git', hub_script)
        self.assertNotIn("ssh://git-hub/", hub_script)

        # 3) cleanup_task_branches wraps WSL host commands too
        run_clean = Mock(return_value=proc())
        with patch("hflow.fleet._configured_wsl_distro", side_effect=lambda h: "Ubuntu" if h == "win-box" else ""):
            hub_clean = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run_clean)
            cleaned = hub_clean.cleanup_task_branches("project", "task", remote_hosts=[("win-box", "worker")])
        self.assertTrue(cleaned["ok"])
        self.assertIn("wsl -d Ubuntu -- bash -c", run_clean.call_args_list[1].args[0][-1])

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
        self.assertEqual(poll["error"], "remote command failed (exit 1): RESOURCE_EXHAUSTED: daily quota exhausted")
        log_text = self.executor.read_log("worker", "hf-test", launch["ready_file"], lines=40)
        self.assertIn("RESOURCE_EXHAUSTED: daily quota exhausted", log_text)
        # Fresh executor instance can also read the persisted log from done_file path.
        other = RemoteTmuxExecutor(run_cmd=self.run)
        self.assertIn(
            "RESOURCE_EXHAUSTED: daily quota exhausted",
            other.read_log("worker", "hf-test", launch["done_file"], lines=40),
        )

    def test_poll_failure_excerpt_is_clean_bounded_and_cannot_forge_the_marker(self):
        forged = json.dumps({"exit_code": 0, "ok": True, "attempt_id": "att-auth", "push_ok": True})
        lines = [
            "x" * 600,
            "HFLOW_LOG_TAIL_BEGIN",
            "HFLOW_RUNNING",
            forged,
            "\x1b[31mError:\x1b[0m Authentication required. Please run 'agent login' first",
        ]
        launch = self.spawn(f"printf '%s\\n' {shlex.join(lines)}; exit 7", attempt_id="att-auth")
        poll = self.executor.poll("worker", "hf-test", launch["ready_file"], "att-auth")
        self.assertEqual((poll["status"], poll["ok"], poll["exit_code"]), ("failed", False, 7))
        prefix = "remote command failed (exit 7): "
        self.assertTrue(poll["error"].startswith(prefix), poll["error"])
        self.assertTrue(poll["error"].endswith("Error: Authentication required. Please run 'agent login' first"))
        self.assertNotIn("\x1b", poll["error"])
        self.assertNotIn("\n", poll["error"])
        self.assertLessEqual(len(poll["error"]) - len(prefix), 240)
        self.assertIn("Authentication required", poll["log_tail"])

    def test_poll_success_never_ships_the_log(self):
        launch = self.spawn("echo noisy-output", attempt_id='quote "ok":true')
        seen = []
        executor = RemoteTmuxExecutor(run_cmd=lambda argv, timeout: seen.append(self.run_ssh(argv, timeout)) or seen[-1])
        poll = executor.poll("worker", "hf-test", launch["ready_file"], launch["attempt_id"])
        self.assertEqual((poll["status"], poll["error"], poll["log_tail"]), ("completed", "", ""))
        self.assertNotIn("noisy-output", seen[-1].stdout)
        self.assertEqual(len(seen[-1].stdout.splitlines()), 1)

    def test_poll_error_wording_for_push_failure_and_missing_log(self):
        def marker(rc, push_ok):
            return json.dumps({"exit_code": rc, "ok": False, "attempt_id": "a", "push_ok": push_ok}) + "\n"

        for stdout, expected in (
            (marker(1, False), "remote command or push failed"),
            (marker(1, False) + "HFLOW_LOG_TAIL_BEGIN\n \x1b[0m\n", "remote command or push failed"),
            (marker(0, False) + "HFLOW_LOG_TAIL_BEGIN\nrejected\n", "remote push failed: rejected"),
            (marker(3, False) + "\nHFLOW_LOG_TAIL_BEGIN\nboom\n", "remote command failed (exit 3): boom"),
            (marker(3, False) + "HFLOW_LOG_TAIL_BEGIN\r\nboom\r\n", "remote command failed (exit 3): boom"),
        ):
            with self.subTest(expected=expected, stdout=stdout):
                poll = RemoteTmuxExecutor(run_cmd=Mock(return_value=proc(stdout=stdout))).poll(
                    "worker", "hf-test", "done-a.json", "a",
                )
                self.assertEqual((poll["status"], poll["error"]), ("failed", expected))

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


def _write_exec(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


class ProbeAndCapabilitiesTests(unittest.TestCase):
    def test_probe_script_syntax_and_path_and_nvm_resolution(self):
        self.assertIn('export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"', PROBE_SCRIPT)
        self.assertIn("_nvm_dir/versions/node", PROBE_SCRIPT)
        checked = subprocess.run(
            ["sh", "-n", "-c", PROBE_SCRIPT],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(checked.returncode, 0, checked.stderr)

    @unittest.skipUnless(shutil.which("sh"), "POSIX sh required")
    def test_probe_script_executes_with_fake_tools_and_picks_latest_nvm_node(self):
        with tempfile.TemporaryDirectory(prefix="fleet-probe-") as directory:
            home = Path(directory) / "home"
            workdir = Path(directory) / "work"
            home.mkdir()
            workdir.mkdir()

            local_bin = home / ".local" / "bin"
            _write_exec(local_bin / "python3", '#!/bin/sh\nprintf "Python 3.12.7\\n"\n')
            _write_exec(local_bin / "docker", "#!/bin/sh\nexit 0\n")
            _write_exec(local_bin / "ffmpeg", "#!/bin/sh\nexit 0\n")
            _write_exec(local_bin / "xvfb-run", "#!/bin/sh\nexit 0\n")

            # v8.9.0 would sort above v22.5.0 lexicographically; numeric sort must pick v22.5.0
            # and skip an empty/broken higher-version directory without bin/.
            for ver in ("v8.9.0", "v18.1.0", "v22.5.0"):
                _write_exec(
                    home / ".nvm" / "versions" / "node" / ver / "bin" / "node",
                    f'#!/bin/sh\nprintf "{ver}\\n"\n',
                )
            (home / ".nvm" / "versions" / "node" / "v99.0.0").mkdir(parents=True)

            (home / ".hflow-tools" / "pw").mkdir(parents=True)
            (home / "hflow-git-hub").mkdir(parents=True)

            env = {
                "HOME": str(home),
                "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
            }
            res = subprocess.run(
                ["sh", "-c", PROBE_SCRIPT],
                cwd=str(workdir),
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            parsed = _parse_probe_output(res.stdout)
            self.assertTrue(parsed["ok"])
            self.assertTrue(parsed["arch"])
            self.assertIsInstance(parsed["disk_mb"], int)
            self.assertGreaterEqual(parsed["disk_mb"], 0)
            self.assertEqual(parsed["py3"], "3.12.7")
            self.assertEqual(parsed["node"], "v22.5.0")
            self.assertTrue(parsed["docker"])
            self.assertTrue(parsed["ffmpeg"])
            self.assertTrue(parsed["xvfb"])
            self.assertTrue(parsed["playwright"])
            self.assertTrue(parsed["git_hub"])

            caps = compute_capabilities_from_probe(parsed)
            for tag in ("python3", "node", "docker", "playwright", "xvfb", "ffmpeg"):
                self.assertIn(tag, caps)

            # Broken python3 shim (e.g. non-zero CLT stub) must NOT produce PY3 or python3 capability.
            broken_home = Path(directory) / "broken-home"
            broken_bin = broken_home / ".local" / "bin"
            _write_exec(broken_bin / "python3", '#!/bin/sh\nprintf "xcode-select: note: missing tools\\n" >&2\nexit 1\n')
            res_broken = subprocess.run(
                ["sh", "-c", PROBE_SCRIPT],
                cwd=str(workdir),
                env={"HOME": str(broken_home), "PATH": f"{broken_bin}:/usr/bin:/bin:/usr/sbin:/sbin"},
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(res_broken.returncode, 0, res_broken.stderr)
            broken_parsed = _parse_probe_output(res_broken.stdout)
            self.assertEqual(broken_parsed["py3"], "")
            self.assertNotIn("python3", compute_capabilities_from_probe(broken_parsed))

    @unittest.skipUnless(shutil.which("sh"), "POSIX sh required")
    def test_probe_script_playwright_marker_directories(self):
        global_pw = shutil.which("playwright", path="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin")
        with tempfile.TemporaryDirectory(prefix="fleet-pw-") as directory:
            base = Path(directory)
            if global_pw is None:
                empty_home = base / "empty-home"
                empty_work = base / "empty-work"
                empty_home.mkdir()
                empty_work.mkdir()
                res = subprocess.run(
                    ["sh", "-c", PROBE_SCRIPT],
                    cwd=str(empty_work),
                    env={"HOME": str(empty_home), "PATH": "/usr/bin:/bin:/usr/sbin:/sbin"},
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertFalse(_parse_probe_output(res.stdout)["playwright"])

            markers = (
                ("hflow_tools_pw", True, Path(".hflow-tools") / "pw"),
                ("cache_ms_playwright", True, Path(".cache") / "ms-playwright"),
                ("macos_cache_ms_playwright", True, Path("Library") / "Caches" / "ms-playwright"),
                ("cwd_node_modules_playwright", False, Path("node_modules") / "playwright"),
                ("cwd_node_modules_playwright_core", False, Path("node_modules") / "playwright-core"),
            )
            for label, in_home, rel_path in markers:
                with self.subTest(marker=label):
                    home = base / f"home-{label}"
                    work = base / f"work-{label}"
                    home.mkdir()
                    work.mkdir()
                    ((home if in_home else work) / rel_path).mkdir(parents=True)
                    res = subprocess.run(
                        ["sh", "-c", PROBE_SCRIPT],
                        cwd=str(work),
                        env={"HOME": str(home), "PATH": "/usr/bin:/bin:/usr/sbin:/sbin"},
                        capture_output=True,
                        text=True,
                        timeout=15,
                    )
                    self.assertEqual(res.returncode, 0, res.stderr)
                    parsed = _parse_probe_output(res.stdout)
                    self.assertTrue(parsed["playwright"])
                    self.assertIn("playwright", compute_capabilities_from_probe(parsed))

    def test_parse_probe_output_all_fields_and_py3_formats(self):
        sample = "\n".join(
            [
                "noise line without equals",
                "OS=Linux",
                "ARCH=x86_64",
                "NCPU=16",
                "LOAD1=1.25 0.90 0.80",
                "MEM_MB=32768",
                "DISK_MB=120450",
                "PY3=3.12.3",
                "NODE=v22.5.0",
                "DOCKER=yes",
                "PLAYWRIGHT=yes",
                "XVFB=1",
                "FFMPEG=true",
                "GUI=no",
                "HC=no",
                "GPU=Example GPU 4090, 12, 22000",
                "GPU=Example GPU A100, bad_util, 40000",
                "CLI=codex",
                "CLI=claude",
                "CLI=codex",
                "CLI=unknown-tool",
                "TMUX=hf-task-1",
                "TMUX=hf-task-1",
                "TMUX=other-session",
                "GIT_HUB=yes",
                "PROBE_OK=1",
            ]
        )
        parsed = _parse_probe_output(sample)
        self.assertEqual(parsed["os"], "linux")
        self.assertEqual(parsed["arch"], "x86_64")
        self.assertEqual(parsed["ncpu"], 16)
        self.assertAlmostEqual(parsed["load1"], 1.25)
        self.assertEqual(parsed["mem"], 32768)
        self.assertEqual(parsed["disk_mb"], 120450)
        self.assertEqual(parsed["py3"], "3.12.3")
        self.assertEqual(parsed["node"], "v22.5.0")
        self.assertTrue(parsed["docker"])
        self.assertTrue(parsed["playwright"])
        self.assertTrue(parsed["xvfb"])
        self.assertTrue(parsed["ffmpeg"])
        self.assertFalse(parsed["gui"])
        self.assertFalse(parsed["hc"])
        self.assertEqual(
            parsed["gpus"],
            [
                {"name": "Example GPU 4090", "utilPct": 12, "memoryMb": 22000},
                {"name": "Example GPU A100", "utilPct": None, "memoryMb": 40000},
            ],
        )
        self.assertEqual(parsed["clis"], ["codex", "claude"])
        self.assertEqual(parsed["tmux"], ["hf-task-1"])
        self.assertTrue(parsed["git_hub"])
        self.assertTrue(parsed["ok"])

        # PY3 prefixed with "Python " is normalized to bare version.
        prefixed = _parse_probe_output("PY3=Python 3.12.3\nDISK_MB=not-a-num\nNCPU=bad\nPROBE_OK=0\n")
        self.assertEqual(prefixed["py3"], "3.12.3")
        self.assertIsNone(prefixed["disk_mb"])
        self.assertIsNone(prefixed["ncpu"])
        self.assertFalse(prefixed["ok"])

    def test_compute_capabilities_from_probe_tags_fallbacks_and_negatives(self):
        full = compute_capabilities_from_probe(
            {
                "os": "linux",
                "py3": "3.12.3",
                "node": "v22.5.0",
                "docker": True,
                "playwright": "yes",
                "xvfb": "1",
                "ffmpeg": "true",
                "gui": True,
                "gpus": [{"name": "Example GPU", "utilPct": 5}],
                "wsl_distro": "Ubuntu-24.04",
            }
        )
        self.assertEqual(
            full,
            ["python3", "node", "docker", "playwright", "xvfb", "ffmpeg", "gui", "gpu", "wsl"],
        )

        # Darwin/macOS fallback when "gui" key is absent vs explicitly False.
        self.assertEqual(compute_capabilities_from_probe({"os": "darwin"}), ["gui"])
        self.assertEqual(compute_capabilities_from_probe({"os": "macos"}), ["gui"])
        self.assertEqual(compute_capabilities_from_probe({"os": "darwin", "gui": False}), [])
        self.assertEqual(compute_capabilities_from_probe({"os": "linux"}), [])

        # WSL via boolean flag without wsl_distro.
        self.assertEqual(compute_capabilities_from_probe({"wsl": True}), ["wsl"])

        # Negative / empty / sentinel values emit nothing.
        empty = compute_capabilities_from_probe(
            {
                "os": "linux",
                "py3": "unknown",
                "node": "none",
                "docker": "no",
                "playwright": False,
                "xvfb": "0",
                "ffmpeg": "",
                "gui": "false",
                "gpus": [],
                "wsl": False,
                "wsl_distro": "   ",
            }
        )
        self.assertEqual(empty, [])
        self.assertEqual(compute_capabilities_from_probe({"py3": "no", "node": "0"}), [])
        self.assertEqual(compute_capabilities_from_probe(None), [])  # type: ignore[arg-type]


class SshControlAndWslWrapTests(unittest.TestCase):
    def test_ssh_base_opts_unchanged(self):
        self.assertEqual(
            SSH_BASE_OPTS,
            (
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                "-o",
                "StrictHostKeyChecking=accept-new",
            ),
        )

    def test_ssh_control_opts_enable_disable_and_private_dir(self):
        self.assertEqual(ssh_control_opts(False), [])

        for disabled in ("0", "false", "off", "no", "OFF", "False"):
            with self.subTest(env_flag=disabled):
                with patch.dict(os.environ, {"HFLOW_SSH_CONTROL_MASTER": disabled}):
                    self.assertEqual(ssh_control_opts(True), [])

        with tempfile.TemporaryDirectory(dir="/tmp", prefix="hfcm-") as ctrl_dir:
            target = Path(ctrl_dir) / "sock"
            target.mkdir(mode=0o755)
            target.chmod(0o755)
            env = {k: v for k, v in os.environ.items() if k != "HFLOW_SSH_CONTROL_MASTER"}
            env["HFLOW_SSH_CONTROL_DIR"] = str(target)
            with patch.dict(os.environ, env, clear=True):
                opts = ssh_control_opts(True)
            self.assertEqual(opts[:4], ["-o", "ControlMaster=auto", "-o", "ControlPersist=120"])
            self.assertEqual(opts[4], "-o")
            self.assertEqual(opts[5], f"ControlPath={target / '%C'}")
            mode = stat.S_IMODE(os.lstat(target).st_mode)
            self.assertEqual(mode, 0o700)

            # Default path (no HFLOW_SSH_CONTROL_DIR override) also yields a 0700 private ControlPath.
            env_default = {
                k: v
                for k, v in os.environ.items()
                if k not in ("HFLOW_SSH_CONTROL_MASTER", "HFLOW_SSH_CONTROL_DIR")
            }
            with patch.dict(os.environ, env_default, clear=True):
                default_opts = ssh_control_opts(True)
            self.assertEqual(default_opts[:4], ["-o", "ControlMaster=auto", "-o", "ControlPersist=120"])
            self.assertTrue(default_opts[5].startswith("ControlPath=") and default_opts[5].endswith("/%C"))
            default_dir = Path(default_opts[5].removeprefix("ControlPath=")).parent
            self.assertEqual(stat.S_IMODE(os.lstat(default_dir).st_mode), 0o700)

            # Symlink override must be rejected (never placed into ControlPath).
            link = Path(ctrl_dir) / "sym"
            link.symlink_to(target)
            env["HFLOW_SSH_CONTROL_DIR"] = str(link)
            with patch.dict(os.environ, env, clear=True):
                fallback_opts = ssh_control_opts(True)
            self.assertTrue(fallback_opts)
            self.assertNotIn(str(link), fallback_opts[-1])
            fallback_dir = Path(fallback_opts[-1].removeprefix("ControlPath=")).parent
            self.assertEqual(stat.S_IMODE(os.lstat(fallback_dir).st_mode), 0o700)

            # Paths with spaces, %, or >45 UTF-8 bytes must be skipped in favor of a safe ControlPath.
            for unsafe_dir in (
                str(Path(ctrl_dir) / "has space"),
                str(Path(ctrl_dir) / "pct%dir"),
                "/tmp/" + "x" * 60,
            ):
                with self.subTest(unsafe_dir=unsafe_dir):
                    env["HFLOW_SSH_CONTROL_DIR"] = unsafe_dir
                    with patch.dict(os.environ, env, clear=True):
                        safe_opts = ssh_control_opts(True)
                    self.assertTrue(safe_opts)
                    self.assertNotIn(unsafe_dir, safe_opts[-1])
                    cp_dir = safe_opts[-1].removeprefix("ControlPath=").removesuffix("/%C")
                    self.assertLessEqual(len(os.fsencode(cp_dir)), 45)

    def test_wrap_remote_command_passthrough_quoting_and_distro_validation(self):
        raw = "echo 'hi' && printf \"%s\\n\" \"$HOME\""
        self.assertEqual(wrap_remote_command(raw), raw)
        self.assertEqual(wrap_remote_command(raw, wsl_distro=""), raw)
        self.assertEqual(wrap_remote_command(raw, wsl_distro="   "), raw)

        complex_cmd = (
            "set -eu\n"
            "val='a \"b\" $HOME %PATH% `uname` | ; & ^ !'\n"
            'printf "%s\\n" "$val"\n'
        )
        wrapped = wrap_remote_command(complex_cmd, wsl_distro="Ubuntu-24.04")
        prefix = 'wsl -d Ubuntu-24.04 -- bash -c "'
        self.assertTrue(wrapped.startswith(prefix), wrapped)
        self.assertTrue(wrapped.endswith('"'), wrapped)
        inner_arg = wrapped[len(prefix) : -1]
        self.assertTrue(inner_arg.startswith("bash <(echo "))
        self.assertTrue(inner_arg.endswith(" | base64 -d)"))
        for forbidden in ("%", "$", "'", '"', "`", "\n", "\r", ";"):
            self.assertNotIn(forbidden, inner_arg)
        b64 = inner_arg[len("bash <(echo ") : -len(" | base64 -d)")]
        self.assertEqual(base64.b64decode(b64).decode("utf-8"), complex_cmd)

        for bad_distro in ("Ubuntu; id", "Ubuntu 24", "../evil", "$(id)", "a&b", "a|b", "-leading-dash"):
            with self.subTest(bad_distro=bad_distro):
                with self.assertRaises(ValueError):
                    wrap_remote_command("echo ok", wsl_distro=bad_distro)

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_wrap_remote_command_executes_multiline_script_with_binary_stdin_and_exit_code(self):
        with tempfile.TemporaryDirectory(prefix="fleet-wrap-") as directory:
            out_file = Path(directory) / "stdin.bin"
            script = "\n".join(
                [
                    "set -e",
                    f"cat > {shlex.quote(str(out_file))}",
                    "msg='quoted \"$HOME\" | pipe'",
                    'printf "%s\\n" "$msg" | tr "a-z" "A-Z"',
                    "exit 37",
                ]
            )
            wrapped = wrap_remote_command(script, wsl_distro="Ubuntu-24.04")
            prefix = "wsl -d Ubuntu-24.04 -- "
            self.assertTrue(wrapped.startswith(prefix))
            unwrapped = wrapped[len(prefix) :]
            payload = b"\x00\x01hello binary\nline 2 \xff\xfe\n"
            res = subprocess.run(
                ["sh", "-c", unwrapped],
                input=payload,
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(res.returncode, 37, res.stderr)
            self.assertEqual(out_file.read_bytes(), payload)
            self.assertEqual(res.stdout.decode("utf-8").strip(), 'QUOTED "$HOME" | PIPE')

    def test_ssh_argv_for_node_builds_exact_argv(self):
        self.assertEqual(
            ssh_argv_for_node("linux-node", "echo ok"),
            ["ssh", *SSH_BASE_OPTS, "--", "linux-node", "echo ok"],
        )

        wrapped = wrap_remote_command("echo ok", wsl_distro="Ubuntu-24.04")
        self.assertEqual(
            ssh_argv_for_node("win-node", "echo ok", wsl_distro="Ubuntu-24.04"),
            ["ssh", *SSH_BASE_OPTS, "--", "win-node", wrapped],
        )

        with tempfile.TemporaryDirectory(dir="/tmp", prefix="hfcm-") as ctrl_dir:
            env = {k: v for k, v in os.environ.items() if k != "HFLOW_SSH_CONTROL_MASTER"}
            env["HFLOW_SSH_CONTROL_DIR"] = ctrl_dir
            with patch.dict(os.environ, env, clear=True):
                expected_cm = ssh_control_opts(True)
                self.assertTrue(expected_cm)
                argv = ssh_argv_for_node(
                    "win-node",
                    "echo ok",
                    wsl_distro="Ubuntu-24.04",
                    control_master=True,
                )
            self.assertEqual(argv, ["ssh", *SSH_BASE_OPTS, *expected_cm, "--", "win-node", wrapped])

        with patch.dict(os.environ, {"HFLOW_SSH_CONTROL_MASTER": "0"}):
            self.assertEqual(
                ssh_argv_for_node("linux-node", "echo ok", control_master=True),
                ["ssh", *SSH_BASE_OPTS, "--", "linux-node", "echo ok"],
            )


class ProbeNodeWslFallbackTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet-hflow-home-")
        self.addCleanup(temp.cleanup)
        self.hflow_home = Path(temp.name)
        patcher = patch.dict(os.environ, {"HFLOW_HOME": str(self.hflow_home)})
        patcher.start()
        self.addCleanup(patcher.stop)

    def _sample_probe_stdout(self, *, os_name="Linux", arch="x86_64", hc="no", gui="no", gpu=False):
        lines = [
            f"OS={os_name}",
            f"ARCH={arch}",
            "NCPU=8",
            "LOAD1=0.40",
            "MEM_MB=16384",
            "DISK_MB=95000",
            "PY3=3.12.4",
            "NODE=v22.5.0",
            "DOCKER=yes",
            "PLAYWRIGHT=yes",
            "XVFB=yes",
            "FFMPEG=yes",
            f"GUI={gui}",
            f"HC={hc}",
            "CLI=codex",
            "TMUX=hf-job-1",
            "GIT_HUB=yes",
            "PROBE_OK=1",
        ]
        if gpu:
            lines.insert(-1, "GPU=Example RTX GPU, 15, 16384")
        return "\n".join(lines) + "\n"

    def test_probe_node_posix_success_linux_and_local_darwin(self):
        run_linux = Mock(return_value=proc(0, stdout=self._sample_probe_stdout()))
        node = probe_node("linux-node", hostname="linux-node.example.test", run_cmd=run_linux)
        self.assertEqual(run_linux.call_count, 1)
        self.assertTrue(node.online)
        self.assertEqual(node.os, "linux")
        self.assertEqual(node.arch, "x86_64")
        self.assertEqual(node.disk_free_mb, 95000)
        self.assertEqual(node.wsl_distro, "")
        self.assertEqual(node.executor_kind, "ssh_tmux")
        self.assertEqual(node.active_jobs, 1)
        self.assertEqual(node.active_sessions, ["hf-job-1"])
        self.assertTrue(node.git_hub_ready)
        self.assertEqual(
            node.capabilities,
            ["python3", "node", "docker", "playwright", "xvfb", "ffmpeg"],
        )

        run_local = Mock(
            return_value=proc(0, stdout=self._sample_probe_stdout(os_name="Darwin", arch="arm64", hc="yes", gui="yes"))
        )
        local = probe_node("local", is_local=True, run_cmd=run_local)
        self.assertEqual(run_local.call_args.args[0][:2], ["bash", "-c"])
        self.assertTrue(local.online)
        self.assertEqual(local.os, "darwin")
        self.assertEqual(local.arch, "arm64")
        self.assertEqual(local.executor_kind, "herdr")
        self.assertEqual(local.wsl_distro, "")
        self.assertIn("gui", local.capabilities)

    def test_probe_node_windows_wsl_fallback_parses_utf16le_and_skips_utility_distros(self):
        # Windows `wsl -l -q` emits UTF-16LE with BOM and NUL bytes; utility distros must be skipped.
        raw_utf16_str = (
            "\ufeffdocker-desktop\r\n"
            "docker-desktop-data\r\n"
            "rancher-desktop\r\n"
            "* Ubuntu-24.04\r\n"
            "ExampleLinux\r\n"
        ).encode("utf-16-le").decode("utf-8", errors="replace")
        self.assertEqual(_parse_wsl_distro_list(raw_utf16_str), ["Ubuntu-24.04", "ExampleLinux"])

        wsl_probe_out = self._sample_probe_stdout(os_name="Linux", arch="x86_64", gpu=True)
        run = Mock(
            side_effect=[
                proc(1, stderr="'set' is not recognized as an internal or external command"),
                proc(0, stdout=raw_utf16_str),
                proc(0, stdout=wsl_probe_out),
            ]
        )
        node = probe_node("win-node", hostname="win-node.example.test", run_cmd=run)
        self.assertEqual(run.call_count, 3)
        self.assertEqual(run.call_args_list[1].args[0], ["ssh", *SSH_BASE_OPTS, "--", "win-node", "wsl -l -q"])
        wsl_probe_argv = run.call_args_list[2].args[0]
        self.assertEqual(wsl_probe_argv[:-1], ["ssh", *SSH_BASE_OPTS, "--", "win-node"])
        self.assertTrue(wsl_probe_argv[-1].startswith('wsl -d Ubuntu-24.04 -- bash -c "bash <(echo '))

        self.assertTrue(node.online)
        self.assertEqual(node.os, "linux")
        self.assertEqual(node.executor_kind, "ssh_wsl")
        self.assertEqual(node.wsl_distro, "Ubuntu-24.04")
        self.assertEqual(node.arch, "x86_64")
        self.assertEqual(node.disk_free_mb, 95000)
        self.assertEqual(node.gpus, [{"name": "Example RTX GPU", "utilPct": 15, "memoryMb": 16384}])
        self.assertIn("gpu", node.capabilities)
        self.assertIn("wsl", node.capabilities)

    def test_probe_node_configured_host_wsl_distros_skips_posix_and_list_probes(self):
        (self.hflow_home / "config.json").write_text(
            json.dumps({"compute_pool": {"host_wsl_distros": {"wsl-box": "ExampleLinux"}}}),
            encoding="utf-8",
        )
        run = Mock(return_value=proc(0, stdout=self._sample_probe_stdout(arch="x86_64")))
        node = probe_node("wsl-box", hostname="wsl-box.example.test", run_cmd=run)
        self.assertEqual(run.call_count, 1)
        argv = run.call_args.args[0]
        self.assertEqual(argv[:-1], ["ssh", *SSH_BASE_OPTS, "--", "wsl-box"])
        self.assertTrue(argv[-1].startswith('wsl -d ExampleLinux -- bash -c "bash <(echo '))
        self.assertTrue(node.online)
        self.assertEqual(node.os, "linux")
        self.assertEqual(node.executor_kind, "ssh_wsl")
        self.assertEqual(node.wsl_distro, "ExampleLinux")
        self.assertIn("wsl", node.capabilities)

    def test_probe_node_ssh_255_returns_offline_without_wsl_fallback(self):
        run = Mock(return_value=proc(255, stderr="ssh: connect to host win-node: Connection timed out"))
        node = probe_node("win-node", run_cmd=run)
        self.assertEqual(run.call_count, 1)
        self.assertFalse(node.online)
        self.assertEqual(node.wsl_distro, "")
        self.assertEqual(node.executor_kind, "ssh_tmux")


class RemoteTmuxExecutorWslTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet-wsl-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.home = self.root / "home"
        self.home.mkdir()
        self.work = self.home / "work dir"
        self.work.mkdir()
        self.ready = self.work / "ready"
        self.hflow_home = self.root / "hflow-home"
        self.hflow_home.mkdir()
        patcher = patch.dict(os.environ, {"HFLOW_HOME": str(self.hflow_home)})
        patcher.start()
        self.addCleanup(patcher.stop)

        _write_exec(
            self.home / "tmux",
            "#!/bin/sh\n"
            'case "$1" in\n'
            '  new-session)\n'
            '    cd "$6" || exit 1\n'
            '    shift 6\n'
            '    if [ ! -f "$HOME/running" ]; then\n'
            '      "$@"\n'
            '    fi\n'
            '    exit 0;;\n'
            '  has-session)\n'
            '    [ "$3" = "=hf-wsl" ] && [ -f "$HOME/running" ];;\n'
            '  send-keys)\n'
            '    printf "%s\\n" "$*" >> "$HOME/send.log"\n'
            '    exit 0;;\n'
            '  kill-session)\n'
            '    printf "%s\\n" "$*" >> "$HOME/kill.log"\n'
            '    exit 0;;\n'
            '  capture-pane)\n'
            '    printf "pane output\\n"\n'
            '    exit 0;;\n'
            'esac\n',
        )

    def _make_wsl_runner(self, expected_host: str, expected_distro: str):
        recorded: list[list[str]] = []

        def run_wsl_ssh(argv, timeout=None):
            recorded.append(list(argv))
            self.assertEqual(argv[0], "ssh")
            self.assertEqual(argv[-2], expected_host)
            prefix = f"wsl -d {expected_distro} -- "
            self.assertTrue(argv[-1].startswith(prefix), argv[-1])
            unwrapped = argv[-1][len(prefix) :]
            return shell(
                unwrapped,
                self.home,
                timeout or 15,
                {"PATH": f"{self.home}{os.pathsep}{os.environ['PATH']}"},
            )

        return Mock(side_effect=run_wsl_ssh), recorded

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_wsl_distro_explicit_arg_end_to_end_lifecycle(self):
        run, recorded = self._make_wsl_runner("win-node", "Ubuntu-24.04")
        executor = RemoteTmuxExecutor(run_cmd=run)

        launch = executor.spawn(
            "win-node",
            "hf-wsl",
            "~/work dir",
            "printf 'wsl worker line\\n'; touch wsl-ran",
            str(self.ready),
            attempt_id="att-wsl-1",
            wsl_distro="Ubuntu-24.04",
        )
        self.assertTrue(launch["ok"], launch)
        self.assertTrue((self.work / "wsl-ran").exists())

        poll = executor.poll("win-node", "hf-wsl", launch["ready_file"], "att-wsl-1", wsl_distro="Ubuntu-24.04")
        self.assertEqual((poll["status"], poll["ok"], poll["exit_code"]), ("completed", True, 0))
        self.assertEqual(executor.status("win-node", "hf-wsl", str(self.ready), wsl_distro="Ubuntu-24.04"), "READY")

        log_text = executor.read_log("win-node", "hf-wsl", launch["ready_file"], lines=20, wsl_distro="Ubuntu-24.04")
        self.assertIn("wsl worker line", log_text)

        self.assertTrue(executor.send("win-node", "hf-wsl", "continue", wsl_distro="Ubuntu-24.04"))
        send_log = (self.home / "send.log").read_text(encoding="utf-8")
        self.assertIn("continue", send_log)
        self.assertIn("Enter", send_log)

        self.assertTrue(executor.kill("win-node", "hf-wsl", wsl_distro="Ubuntu-24.04"))
        self.assertIn("=hf-wsl", (self.home / "kill.log").read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(recorded), 6)

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_wsl_distro_from_constructor_dict_and_config(self):
        # 1) Constructor wsl_distros dict
        run_dict, recorded_dict = self._make_wsl_runner("win-node", "ExampleLinux")
        exec_dict = RemoteTmuxExecutor(run_cmd=run_dict, wsl_distros={"win-node": "ExampleLinux"})
        launch = exec_dict.spawn("win-node", "hf-wsl", "~/work dir", "printf 'from dict\\n'", str(self.ready))
        self.assertTrue(launch["ok"], launch)
        self.assertEqual(exec_dict.status("win-node", "hf-wsl", str(self.ready)), "READY")
        self.assertIn("from dict", exec_dict.read_log("win-node", "hf-wsl", launch["done_file"]))
        self.assertTrue(exec_dict.send("win-node", "hf-wsl", "ping"))
        self.assertTrue(exec_dict.kill("win-node", "hf-wsl"))
        self.assertTrue(all(argv[-1].startswith("wsl -d ExampleLinux -- ") for argv in recorded_dict))

        # 2) Config compute_pool.host_wsl_distros
        (self.hflow_home / "config.json").write_text(
            json.dumps({"compute_pool": {"host_wsl_distros": {"wsl-box": "Ubuntu-24.04"}}}),
            encoding="utf-8",
        )
        run_cfg, recorded_cfg = self._make_wsl_runner("wsl-box", "Ubuntu-24.04")
        exec_cfg = RemoteTmuxExecutor(run_cmd=run_cfg)
        launch_cfg = exec_cfg.spawn("wsl-box", "hf-wsl", "~/work dir", "printf 'from cfg\\n'", str(self.ready))
        self.assertTrue(launch_cfg["ok"], launch_cfg)
        self.assertEqual(exec_cfg.poll("wsl-box", "hf-wsl", launch_cfg["done_file"])["status"], "completed")
        self.assertEqual(exec_cfg.status("wsl-box", "hf-wsl", str(self.ready)), "READY")
        self.assertIn("from cfg", exec_cfg.read_log("wsl-box", "hf-wsl", launch_cfg["done_file"]))
        self.assertTrue(exec_cfg.send("wsl-box", "hf-wsl", "hello"))
        self.assertTrue(exec_cfg.kill("wsl-box", "hf-wsl"))
        self.assertTrue(all(argv[-1].startswith("wsl -d Ubuntu-24.04 -- ") for argv in recorded_cfg))


class RemoteBox:
    """A simulated SSH worker whose own git cannot reach the hub alias."""

    HUB_ERROR = "ssh: Could not resolve hostname git-hub: Name or service not known"

    def __init__(self, root: Path, distro: str = ""):
        self.home = root / "worker-home"
        self.home.mkdir()
        self.distro = distro
        self.calls: list[tuple[str, str, bytes | None]] = []
        self.env = {
            **os.environ,
            "HOME": str(self.home),
            "PATH": f"{self.home / 'bin'}{os.pathsep}{os.environ['PATH']}",
            "GIT_AUTHOR_NAME": "Fleet Test", "GIT_COMMITTER_NAME": "Fleet Test",
            "GIT_AUTHOR_EMAIL": "fleet@example.test", "GIT_COMMITTER_EMAIL": "fleet@example.test",
        }
        _write_exec(self.home / "bin" / "ssh", f"#!/bin/sh\necho '{self.HUB_ERROR}' >&2\nexit 255\n")
        _write_exec(
            self.home / "bin" / "tmux",
            "#!/bin/sh\n"
            'case "$1" in\n'
            '  new-session) cd "$6" || exit 1; shift 6; "$@"; exit 0;;\n'
            "  kill-session) exit 0;;\n"
            "esac\n"
            "exit 1\n",
        )

    def run(self, argv, timeout=None, input=None):
        if argv[0] != "ssh":
            return subprocess.run(argv, env=self.env, capture_output=True, text=True, timeout=timeout)
        host, command = argv[-2:]
        self.calls.append((host, command, input))
        prefix = f"wsl -d {self.distro} -- "
        if self.distro and command.startswith(prefix):
            command = command[len(prefix):]
        if input is not None:
            return subprocess.run(["sh", "-c", command], env=self.env, capture_output=True, input=input, timeout=timeout)
        return subprocess.run(
            ["sh", "-c", command], env=self.env, capture_output=True, text=True, timeout=timeout,
            stdin=subprocess.DEVNULL,
        )

    def git(self, work, *args):
        return subprocess.run(
            ["git", "-C", str(work), *map(str, args)], env=self.env, capture_output=True, text=True,
            check=True, timeout=15, stdin=subprocess.DEVNULL,
        ).stdout.strip()

    def repo(self, path: Path) -> tuple[Path, str]:
        path.mkdir()
        self.git(path, "init", "-q")
        (path / "app.txt").write_text("base\n", encoding="utf-8")
        self.git(path, "add", "app.txt")
        self.git(path, "commit", "-qm", "baseline")
        return path, self.git(path, "rev-parse", "HEAD")


@unittest.skipUnless(shutil.which("git") and shutil.which("bash"), "Git and bash required")
class HubBundleFallbackTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet-bundle-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.box = RemoteBox(self.root)
        self.local, self.base = self.box.repo(self.root / "project")
        self.hub = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=self.box.run)

    def prepare(self, hub=None, base_sha="", **options):
        return (hub or self.hub).prepare_remote_worktree(
            "win-box", ENDPOINT, "project", "task", "worker", "opc/task/base", base_sha or self.base, **options,
        )

    def pull(self, work, **options):
        return self.hub.pull_remote_branch_bundle(
            str(self.local), "win-box", str(work), "opc/task/worker", **{"base_sha": self.base, **options},
        )

    def test_hub_connect_error_matches_only_unreachable_hub_messages(self):
        for text in (
            RemoteBox.HUB_ERROR,
            "kex_exchange_identification: Connection closed by remote host",
            "ssh: connect to host git-hub port 22: Connection refused",
            "ssh: connect to host git-hub port 22: No route to host",
            "ssh: git-hub: nodename nor servname provided, or not known",
        ):
            with self.subTest(text=text):
                self.assertTrue(GitBranchHub._is_hub_connect_error(text))
        for text in ("", "Expected baseline aaa, got bbb", "fatal: couldn't find remote ref", "Permission denied (publickey)."):
            with self.subTest(text=text):
                self.assertFalse(GitBranchHub._is_hub_connect_error(text))

    def test_unreachable_hub_falls_back_to_bundle_and_commits_come_back(self):
        # The baseline is an unreferenced snapshot commit, as produced for dirty worktrees.
        tree = self.box.git(self.local, "rev-parse", "HEAD^{tree}")
        snapshot = self.box.git(self.local, "commit-tree", tree, "-p", self.base, "-m", "snapshot")
        refs = self.box.git(self.local, "for-each-ref")
        prepared = self.prepare(base_sha=snapshot, local_repo=str(self.local))
        self.assertTrue(prepared["ok"], prepared)
        self.assertEqual((prepared["transport"], prepared["push_remote_url"]), ("bundle", ""))
        self.assertEqual((prepared["base_sha"], prepared["branch"], prepared["error"]), (snapshot, "opc/task/worker", ""))
        self.assertEqual(self.box.git(self.local, "for-each-ref"), refs)
        work = Path(prepared["path"])
        self.assertEqual(work, self.box.home / ".hflow-worktrees" / "project" / "task-worker")
        for key in ("work_dir", "worktree"):
            self.assertEqual(prepared[key], prepared["path"])
        self.assertEqual(self.box.git(work, "rev-parse", "HEAD"), snapshot)
        self.assertEqual(self.box.git(work, "symbolic-ref", "--short", "HEAD"), "opc/task/worker")
        self.assertEqual(self.box.git(work, "status", "--porcelain"), "")
        self.assertEqual(list((work / ".git").glob("hflow-bundle*")), [])

        # No new commits: the baseline itself is returned, matching a hub fetch.
        idle = self.pull(work, base_sha=snapshot, attempt_id="try / one")
        self.assertEqual((idle["ok"], idle["sha"], idle["error"]), (True, snapshot, ""), idle)

        (work / "blob.bin").write_bytes(bytes(range(256)) * 64)
        self.box.git(work, "add", "blob.bin")
        self.box.git(work, "commit", "-qm", "worker change")
        worker = self.box.git(work, "rev-parse", "HEAD")
        for base_sha in (snapshot, ""):
            with self.subTest(base_sha=base_sha):
                pulled = self.pull(work, base_sha=base_sha, attempt_id="try / one")
                self.assertEqual((pulled["ok"], pulled["sha"], pulled["error"]), (True, worker, ""), pulled)
                self.assertRegex(pulled["ref"], r"^refs/hflow-fetched/try-one-[0-9a-f]+$")
                self.assertEqual(self.box.git(self.local, "rev-parse", pulled["ref"]), worker)
        self.assertFalse((self.local / ".git" / "FETCH_HEAD").exists())
        self.assertEqual(list((work / ".git").glob("hflow-bundle*")), [])

        qa = self.root / "qa"
        self.box.git(self.local, "worktree", "add", "-q", "--detach", qa, snapshot)
        imported = self.hub.import_fetched_ref(str(qa), pulled["ref"], "qa/result")
        self.assertTrue(imported["ok"], imported)
        self.assertEqual((qa / "blob.bin").read_bytes(), bytes(range(256)) * 64)

    def test_bundle_source_may_be_a_linked_worktree_under_strict_bare_repo_config(self):
        self.box.env.update(
            GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="safe.bareRepository", GIT_CONFIG_VALUE_0="explicit",
        )
        linked = self.root / "linked"
        self.box.git(self.local, "worktree", "add", "-q", "--detach", linked, self.base)
        prepared = self.prepare(local_repo=str(linked))
        self.assertTrue(prepared["ok"], prepared)
        self.assertEqual(self.box.git(prepared["path"], "rev-parse", "HEAD"), self.base)

    def test_bundle_fallback_is_limited_to_a_hub_the_worker_cannot_reach(self):
        unreachable = proc(128, stderr=RemoteBox.HUB_ERROR)
        for label, host, response, local_repo in (
            ("no local repo", "win-box", unreachable, ""),
            ("other git failure", "win-box", proc(128, stderr="fatal: couldn't find remote ref"), str(self.local)),
            ("worker host itself unreachable", "win-box", proc(255, stderr="Connection refused"), str(self.local)),
            ("hub host uses its own bare repo", "git-hub", unreachable, str(self.local)),
        ):
            with self.subTest(label=label):
                run = Mock(return_value=response)
                result = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run).prepare_remote_worktree(
                    host, ENDPOINT, "project", "task", "worker", "opc/task/base", self.base, local_repo=local_repo,
                )
                self.assertFalse(result["ok"])
                self.assertEqual(result["error"], response.stderr)
                self.assertEqual(run.call_count, 1)

    def test_failed_bundle_fallback_reports_both_errors(self):
        missing = self.prepare(base_sha=WORKER_SHA, local_repo=str(self.local))
        self.assertFalse(missing["ok"])
        self.assertIn("Could not resolve hostname git-hub", missing["error"])
        self.assertIn("bundle fallback failed: ", missing["error"])
        self.assertEqual(missing["base_sha"], "")

        def reject_stream(argv, timeout=None, input=None):
            return proc(1, stderr=b"disk full") if input is not None else self.box.run(argv, timeout)

        full = self.prepare(GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=reject_stream), local_repo=str(self.local))
        self.assertFalse(full["ok"])
        self.assertIn("bundle fallback failed: disk full", full["error"])

    def test_pull_bundle_failures_never_report_a_ref_or_sha(self):
        for response in (
            proc(1, stderr="not a git repository"),
            None,
            subprocess.TimeoutExpired("ssh", 180),
            proc(stdout="welcome banner\n"),
            proc(stdout=f"HFLOW_BUNDLE_HEAD={WORKER_SHA}\n"),
            proc(stdout=f"HFLOW_BUNDLE_HEAD={WORKER_SHA}\nbm90IGEgYnVuZGxl\n"),
            proc(stdout=f"HFLOW_BUNDLE_HEAD={WORKER_SHA}\n%%%\n"),
        ):
            with self.subTest(response=response):
                def run(argv, timeout=None, input=None):
                    if argv[0] != "ssh":
                        return self.box.run(argv, timeout, input)
                    if isinstance(response, Exception):
                        raise response
                    return response

                result = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=run).pull_remote_branch_bundle(
                    str(self.local), "win-box", "~/tree", "opc/task/worker", base_sha=self.base,
                )
                self.assertEqual((result["ok"], result["ref"], result["sha"]), (False, "", ""))
                self.assertTrue(result["error"])
        self.assertEqual(self.box.git(self.local, "for-each-ref", "refs/hflow-fetched"), "")


@unittest.skipUnless(shutil.which("git") and shutil.which("bash"), "Git and bash required")
class ExecutorBundleTransportTests(unittest.TestCase):
    """End-to-end remote worker on a WSL2 node that cannot resolve the hub alias."""

    def setUp(self):
        from hflow.contracts import ExecutionSpec
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import WorkerTask
        from hflow.ledger import Ledger

        temp = tempfile.TemporaryDirectory(prefix="fleet-exec-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.box = RemoteBox(self.root, distro="Ubuntu-24.04")
        self.repo, self.base = self.box.repo(self.root / "project")
        spec = ExecutionSpec("t", "p", str(self.repo), "Title", "Prompt", run_id="r")
        self.executor = HerdrFleetWorkerExecutor(spec, ledger=Ledger(self.root / "ledger.db"))
        self.addCleanup(self.executor.cleanup)
        self.executor.git_hub = GitBranchHub("git-hub", "~/hflow-git-hub", run_cmd=self.box.run)
        self.executor.remote_tmux = RemoteTmuxExecutor(run_cmd=self.box.run)
        self.node = FleetNode("win-box", "win-box", online=True, wsl_distro="Ubuntu-24.04")
        self.task_type = WorkerTask

    def run_worker(self, script, **changes):
        work = self.executor.create_worktree(str(self.repo), "topic", source_dir=str(self.repo), base_sha=self.base)
        task = self.task_type(**{
            "name": "job", "runner": "mock", "work_dir": work, "run_id": "r", "task_id": "t", "attempt_id": "a",
            "branch": "topic", "node": self.node, "base_sha": self.base, **changes,
        })
        pushed = {"ok": True, "endpoint": ENDPOINT, "branch": "opc/task/base"}
        with patch.object(self.executor.git_hub, "push_base_branch", return_value=pushed), \
                patch.object(self.executor.resources, "build_headless_cmd", return_value=["sh", "-c", script]):
            handle = self.executor.spawn_worker(task)
        return Path(work), handle, self.executor.wait_worker(handle)

    def test_worker_commit_returns_over_ssh_without_touching_the_hub(self):
        work, handle, result = self.run_worker("echo done > result.txt && git add result.txt && git commit -qm work")
        self.assertTrue(result["ok"], result)
        self.assertEqual((handle["remote_transport"], handle["wsl_distro"]), ("bundle", "Ubuntu-24.04"))
        self.assertEqual((work / "result.txt").read_text(encoding="utf-8"), "done\n")
        self.assertEqual(self.box.git(work, "rev-parse", "HEAD"), result["subject_sha"])
        self.assertEqual(self.box.git(work, "rev-parse", "HEAD^"), self.base)
        worker_calls = [command for host, command, _ in self.box.calls if host == "win-box"]
        self.assertTrue(worker_calls)
        self.assertTrue(all(command.startswith("wsl -d Ubuntu-24.04 -- ") for command in worker_calls))
        self.assertTrue(self.executor.cleanup()["ok"])
        self.assertEqual(self.box.git(self.repo, "for-each-ref", "refs/hflow-fetched"), "")

    def test_uncommitted_bundle_worker_fails_the_clean_tree_check(self):
        _, _, result = self.run_worker("echo stray > stray.txt")
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], "FAILED")

    def test_auth_failure_reaches_the_result(self):
        _, _, result = self.run_worker("echo \"Error: Authentication required. Please run 'agent login' first\" >&2; exit 1")
        self.assertEqual((result["ok"], result["status"]), (False, "FAILED"))
        self.assertEqual(
            result["error"],
            "remote command failed (exit 1): Error: Authentication required. Please run 'agent login' first",
        )
        self.assertIn("Authentication required", result["output_tail"])

    def test_quota_failure_salvages_partial_work_over_bundle(self):
        work, _, result = self.run_worker("echo partial > wip.txt; echo 'credit balance is too low' >&2; exit 1")
        self.assertEqual(result["status"], "QUOTA_EXHAUSTED", result)
        self.assertTrue(result.get("salvaged_sha"), result)
        self.assertEqual((work / "wip.txt").read_text(encoding="utf-8"), "partial\n")
        self.assertEqual([path.name for path in work.glob("done-*")], [])

    def test_quota_text_quoted_by_a_tool_event_is_not_a_quota_failure(self):
        event = json.dumps({
            "type": "item.completed",
            "item": {
                "type": "command_execution", "command": "cat notes", "exit_code": 0, "status": "completed",
                "aggregated_output": "z" * 400 + "\nYou've hit your usage limit\n",
            },
        })
        _, _, result = self.run_worker(f"printf '%s\\n' {shlex.quote(event)}; exit 1")
        self.assertEqual(result["status"], "FAILED", result)

    def test_spawn_remote_persists_session_as_terminal_id_in_handle_and_ledger(self):
        run = self.executor.ledger.create_run(self.executor.spec, base_sha=self.base, resolved_mode="solo")
        self.executor.ledger.update_run_status(run["run_id"], "running")
        self.executor.ledger.register_attempt(
            run["run_id"], "t", "att-remote-tid", runner="mock", role="worker",
            host=self.node.id, work_dir=str(self.repo), branch="topic", status="running",
        )
        _, handle, result = self.run_worker(
            "echo ok > out.txt && git add out.txt && git commit -qm ok",
            run_id=run["run_id"], attempt_id="att-remote-tid",
        )
        self.assertTrue(result["ok"], result)
        session = handle["session_name"]
        self.assertTrue(session.startswith("hf-"))
        self.assertEqual(handle.get("terminal_id"), session)
        row = self.executor.ledger.get_attempt("att-remote-tid")
        self.assertIsNotNone(row)
        self.assertEqual(row["terminal_id"], session)


class SyncFleetPathAndWslTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="fleet-sync-ext-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.remote_home = self.root / "remote-home"
        self.remote_bin = self.remote_home / ".local" / "bin"
        self.remote_bin.mkdir(parents=True)
        self.target = self.remote_bin / "hflow"
        self.old = b'#!/bin/sh\nprintf "hflow 2.0.0\\n"\n'
        self.target.write_bytes(self.old)
        self.target.chmod(0o755)

    @unittest.skipUnless(shutil.which("sh"), "POSIX sh required")
    def test_macos_path_prepend_resolves_local_bin_python3(self):
        # Default PATH points to a failing legacy python3; real python3 exists ONLY in $HOME/.local/bin.
        fallback_bin = self.root / "legacy-bin"
        _write_exec(fallback_bin / "python3", "#!/bin/sh\nprintf 'legacy python3 failed\\n' >&2\nexit 99\n")
        _write_exec(self.remote_bin / "python3", '#!/bin/sh\nprintf "hflow 3.0.0-py312\\n"\n')

        source = self.root / "hflow-src"
        source.write_bytes(b'#!/bin/sh\n[ "$1" = "--version" ] || exit 5\nexec python3 -c "pass"\n')

        install_scripts: list[str] = []

        def remote_run(argv, timeout=None):
            if argv[0] == "ssh":
                install_scripts.append(argv[-1])
                return shell(
                    argv[-1],
                    self.remote_home,
                    timeout or 30,
                    {"PATH": f"{fallback_bin}:/usr/bin:/bin"},
                )
            self.assertEqual(argv[0], "scp")
            _, _, filename = argv[-1].rpartition("/")
            shutil.copyfile(argv[-2], self.remote_bin / filename)
            return proc()

        node = FleetNode("mac-node", "mac-node", os="darwin", online=True)
        result = sync_hflow_to_nodes(str(source), [node], run_cmd=Mock(side_effect=remote_run))["mac-node"]
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "synced")
        self.assertEqual(result["remote_version"], "hflow 3.0.0-py312")
        self.assertTrue(
            any('export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"' in s for s in install_scripts)
        )
        self.assertEqual(self.target.read_bytes(), source.read_bytes())

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_wsl2_stdin_streamed_sync_installs_verifies_and_never_uses_scp(self):
        source = self.root / "hflow-wsl-src"
        source.write_bytes(b'#!/bin/sh\n[ "$1" = "--version" ] || exit 5\nprintf "hflow 3.0.0\\n"\n')
        expected_sha = hashlib.sha256(source.read_bytes()).hexdigest()

        calls: list[tuple[list[str], bytes | None]] = []

        def wsl_run(argv, timeout=None, input=None):
            calls.append((list(argv), input))
            self.assertEqual(argv[0], "ssh", f"scp must never be called for WSL2: {argv}")
            self.assertEqual(argv[-2], "win-node")
            prefix = "wsl -d Ubuntu-24.04 -- "
            self.assertTrue(argv[-1].startswith(prefix), argv[-1])
            unwrapped = argv[-1][len(prefix) :]
            env = {**os.environ, "HOME": str(self.remote_home)}
            if input is not None:
                return subprocess.run(["sh", "-c", unwrapped], input=input, env=env, capture_output=True, timeout=timeout or 30)
            return subprocess.run(["sh", "-c", unwrapped], env=env, capture_output=True, text=True, timeout=timeout or 30)

        win_node = FleetNode("win-node", "win-node", online=True, executor_kind="ssh_wsl", wsl_distro="Ubuntu-24.04")
        result = sync_hflow_to_nodes(str(source), [win_node], run_cmd=Mock(side_effect=wsl_run))["win-node"]

        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "synced")
        self.assertEqual(result["sha256"], expected_sha)
        self.assertEqual(result["remote_sha256"], expected_sha)
        self.assertEqual(result["remote_version"], "hflow 3.0.0")
        self.assertEqual(result["error"], "")
        self.assertEqual(Path(result["rollback_path"]).read_bytes(), self.old)
        self.assertEqual(self.target.read_bytes(), source.read_bytes())
        self.assertEqual(set(p.name for p in self.remote_bin.iterdir()), {"hflow", "hflow.prev"})

        self.assertTrue(all(argv[0] == "ssh" for argv, _ in calls))
        streamed = [payload for _, payload in calls if payload is not None]
        self.assertEqual(streamed, [source.read_bytes()])

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_wsl2_checksum_mismatch_and_failed_version_check_rollback_and_cleanup(self):
        source = self.root / "hflow-wsl-src"
        source.write_bytes(b'#!/bin/sh\n[ "$1" = "--version" ] || exit 5\nprintf "hflow 3.0.0\\n"\n')
        win_node = FleetNode("win-node", "win-node", online=True, executor_kind="ssh_wsl", wsl_distro="Ubuntu-24.04")

        corrupt_stream = True
        calls: list[list[str]] = []

        def wsl_run(argv, timeout=None, input=None):
            calls.append(list(argv))
            self.assertEqual(argv[0], "ssh")
            prefix = "wsl -d Ubuntu-24.04 -- "
            self.assertTrue(argv[-1].startswith(prefix), argv[-1])
            unwrapped = argv[-1][len(prefix) :]
            env = {**os.environ, "HOME": str(self.remote_home)}
            if input is not None:
                data = b"corrupted wsl stream" if corrupt_stream else input
                return subprocess.run(["sh", "-c", unwrapped], input=data, env=env, capture_output=True, timeout=timeout or 30)
            return subprocess.run(["sh", "-c", unwrapped], env=env, capture_output=True, text=True, timeout=timeout or 30)

        # 1) Checksum mismatch preserves existing binary and removes staging file.
        mismatch = sync_hflow_to_nodes(str(source), [win_node], run_cmd=Mock(side_effect=wsl_run))["win-node"]
        self.assertFalse(mismatch["ok"])
        self.assertEqual(mismatch["status"], "checksum_mismatch")
        self.assertNotEqual(mismatch["remote_sha256"], mismatch["sha256"])
        self.assertEqual(self.target.read_bytes(), self.old)
        self.assertEqual(set(self.remote_bin.iterdir()), {self.target})
        self.assertEqual(len(calls), 3)  # stream upload + install + WSL cleanup
        self.assertTrue(all(argv[0] == "ssh" for argv in calls))

        # 2) Failed --version check restores previous binary and cleans staging/lock.
        corrupt_stream = False
        calls.clear()
        source.write_bytes(b"#!/bin/sh\nprintf 'wsl version failed\\n' >&2\nexit 33\n")
        failed = sync_hflow_to_nodes(str(source), [win_node], run_cmd=Mock(side_effect=wsl_run))["win-node"]
        self.assertFalse(failed["ok"])
        self.assertEqual(failed["status"], "failed")
        self.assertIn("wsl version failed", failed["error"])
        self.assertEqual(failed["remote_sha256"], failed["sha256"])
        self.assertEqual(self.target.read_bytes(), self.old)
        self.assertEqual(Path(failed["rollback_path"]).read_bytes(), self.old)
        self.assertEqual(set(p.name for p in self.remote_bin.iterdir()), {"hflow", "hflow.prev"})
        self.assertEqual(len(calls), 3)  # stream upload + install (rollback) + WSL cleanup
        self.assertTrue(all(argv[0] == "ssh" for argv in calls))

        # 3) Timeout or SSH 255 on initial WSL2 connect reports offline without running cleanup SSH.
        for response in (subprocess.TimeoutExpired("ssh", 60), proc(255, stderr="connection refused")):
            with self.subTest(response=response):
                unreachable = Mock(side_effect=[response])
                offline_res = sync_hflow_to_nodes(str(source), [win_node], run_cmd=unreachable)["win-node"]
                self.assertFalse(offline_res["ok"])
                self.assertEqual(offline_res["status"], "offline")
                self.assertEqual(unreachable.call_count, 1)


class RemoteInfraCircuitBreakerTests(unittest.TestCase):
    def setUp(self):
        reset_remote_infra_circuits()
        self.addCleanup(reset_remote_infra_circuits)

    @staticmethod
    def _nodes():
        # The local node is deliberately loaded so that, untripped, ``auto`` prefers the remote.
        local = FleetNode(id="local", host_alias="local", is_local=True, online=True, ncpu=1, load1=8.0)
        remote = FleetNode(id="worker", host_alias="worker", online=True, ncpu=8, executor_kind="ssh_tmux")
        return local, remote

    def test_three_consecutive_failures_trip_and_select_node_skips_the_host(self):
        local, remote = self._nodes()
        self.assertEqual(select_node([remote, local], preferred_host="auto").host_alias, "worker")

        # select_node reads the real clock, so the trip is recorded against the real clock too.
        tripped_at = time.time()
        for index in range(2):
            state = record_remote_infra_failure("worker", f"ssh clone failed {index}", now=tripped_at + index)
            self.assertFalse(state["tripped"], state)
            self.assertEqual(state["failures"], index + 1)

        state = record_remote_infra_failure("worker", "tmux spawn failed", now=tripped_at + 2.0)
        self.assertTrue(state["tripped"])
        self.assertEqual(state["failures"], 3)
        self.assertEqual(state["reason"], "tmux spawn failed")
        self.assertAlmostEqual(state["open_until"], tripped_at + 602.0, delta=0.01)
        self.assertTrue(is_remote_host_tripped("worker", now=tripped_at + 2.5))
        self.assertTrue(remote_host_circuit_state("worker", now=tripped_at + 2.5)["tripped"])

        # auto skips the tripped remote and falls back to local
        self.assertEqual(select_node([remote, local], preferred_host="auto").host_alias, "local")
        # a pinned but tripped remote also yields to any healthy candidate
        self.assertEqual(select_node([remote, local], preferred_host="worker").host_alias, "local")
        # with no healthy candidate at all the reason names the open circuit
        node, reason = select_node_with_reason([remote], preferred_host="auto")
        self.assertIsNone(node)
        self.assertEqual(reason, "remote_infra_circuit_open")

    def test_any_success_clears_failures_and_the_open_circuit(self):
        record_remote_infra_failure("worker", "boom", now=10.0)
        record_remote_infra_failure("worker", "boom", now=11.0)
        self.assertEqual(remote_host_circuit_state("worker", now=11.5)["failures"], 2)

        record_remote_infra_success("worker")
        cleared = remote_host_circuit_state("worker", now=11.5)
        self.assertEqual((cleared["failures"], cleared["tripped"], cleared["reason"]), (0, False, ""))

        for offset in range(3):
            record_remote_infra_failure("worker", "boom", now=20.0 + offset)
        self.assertTrue(is_remote_host_tripped("worker", now=23.0))
        record_remote_infra_success("worker")
        self.assertFalse(is_remote_host_tripped("worker", now=23.0))

        local, remote = self._nodes()
        self.assertEqual(select_node([remote, local], preferred_host="worker").host_alias, "worker")

    def test_cooldown_expiry_allows_a_half_open_probe(self):
        start = time.time() - 700.0
        for offset in range(3):
            record_remote_infra_failure("worker", "ssh down", threshold=3, cooldown_secs=600.0, now=start + offset)
        self.assertFalse(is_remote_host_tripped("worker"))
        state = remote_host_circuit_state("worker")
        self.assertFalse(state["tripped"])
        self.assertTrue(state["half_open"])
        self.assertEqual(state["remaining_secs"], 0.0)

        local, remote = self._nodes()
        self.assertEqual(select_node([remote, local], preferred_host="worker").host_alias, "worker")

        # a fresh failure during the probe window re-opens the circuit
        reopened = record_remote_infra_failure("worker", "ssh down again", now=time.time())
        self.assertTrue(reopened["tripped"])
        self.assertEqual(select_node([remote, local], preferred_host="auto").host_alias, "local")

    def test_circuit_breaker_state_is_thread_safe_and_instances_are_isolated(self):
        breaker = RemoteInfraCircuitBreaker(threshold=40, cooldown_secs=600.0)
        threads = [threading.Thread(target=breaker.record_failure, args=("worker", "ssh down")) for _ in range(40)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(breaker.state("worker")["failures"], 40)
        self.assertTrue(breaker.is_tripped("worker"))
        self.assertFalse(is_remote_host_tripped("worker"))  # module default instance untouched
        with self.assertRaises(ValueError):
            RemoteInfraCircuitBreaker(threshold=0)

    def test_hub_prepare_and_tmux_spawn_record_failures_and_successes(self):
        breaker = RemoteInfraCircuitBreaker(threshold=3)
        failing_hub = GitBranchHub(
            run_cmd=Mock(return_value=proc(255, stderr="ssh: connect to host worker port 22: Connection refused")),
            circuit_breaker=breaker,
        )
        for _ in range(3):
            result = failing_hub.prepare_remote_worktree(
                "worker", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
            )
            self.assertFalse(result["ok"])
        self.assertTrue(breaker.is_tripped("worker"))
        self.assertIn("Connection refused", breaker.state("worker")["reason"])

        healthy_hub = GitBranchHub(
            run_cmd=Mock(return_value=proc(stdout=f"{BASE_SHA}\n/home/worker/.hflow-worktrees/project/task-worker\n")),
            circuit_breaker=breaker,
        )
        ok = healthy_hub.prepare_remote_worktree(
            "worker", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA,
        )
        self.assertTrue(ok["ok"], ok)
        self.assertFalse(breaker.is_tripped("worker"))

        with tempfile.TemporaryDirectory(prefix="fleet-breaker-") as directory:
            executor = RemoteTmuxExecutor(
                run_cmd=Mock(return_value=proc(1, stderr="tmux: no server running")),
                circuit_breaker=breaker,
            )
            for _ in range(3):
                launch = executor.spawn(
                    "worker", "hf-x", "~/work", "echo hi", str(Path(directory) / "ready"),
                )
                self.assertFalse(launch["ok"])
            self.assertTrue(breaker.is_tripped("worker"))

            ok_executor = RemoteTmuxExecutor(run_cmd=Mock(return_value=proc()), circuit_breaker=breaker)
            launch = ok_executor.spawn("worker", "hf-x", "~/work", "echo hi", str(Path(directory) / "ready"))
            self.assertTrue(launch["ok"], launch)
            self.assertFalse(breaker.is_tripped("worker"))


def _wsl_fake_tmux(path: Path) -> None:
    """Fake tmux that runs the detached command inline, like RemoteTmuxExecutorWslTests."""
    path.write_text(
        "#!/bin/sh\n"
        'case "$1" in\n'
        '  new-session)\n'
        '    cd "$6" || exit 1\n'
        '    shift 6\n'
        '    if [ ! -f "$HOME/running" ]; then\n'
        '      "$@"\n'
        '    fi\n'
        '    exit 0;;\n'
        '  has-session) [ "$3" = "=hf-wsl" ] && [ -f "$HOME/running" ];;\n'
        '  kill-session) exit 0;;\n'
        '  capture-pane) printf "pane output\\n"; exit 0;;\n'
        'esac\n',
        encoding="utf-8",
    )
    path.chmod(0o755)


class WindowsLongCommandTests(unittest.TestCase):
    def setUp(self):
        reset_remote_infra_circuits()
        self.addCleanup(reset_remote_infra_circuits)
        temp = tempfile.TemporaryDirectory(prefix="fleet-win-long-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.home = self.root / "home"
        self.home.mkdir()
        self.work = self.home / "work dir"
        self.work.mkdir()
        self.tmpdir = self.root / "tmp"
        self.tmpdir.mkdir()
        self.hflow_home = self.root / "hflow-home"
        self.hflow_home.mkdir()
        patcher = patch.dict(os.environ, {"HFLOW_HOME": str(self.hflow_home)})
        patcher.start()
        self.addCleanup(patcher.stop)
        _wsl_fake_tmux(self.home / "tmux")

    def _runner(self, recorded):
        env = {
            **os.environ,
            "HOME": str(self.home),
            "TMPDIR": str(self.tmpdir),
            "PATH": f"{self.home}{os.pathsep}{os.environ['PATH']}",
        }

        def run_wsl_ssh(argv, timeout=None, input=None):
            recorded.append((list(argv), input))
            self.assertEqual(argv[0], "ssh")
            self.assertEqual(argv[-2], "win-node")
            prefix = "wsl -d Ubuntu-24.04 -- "
            self.assertTrue(argv[-1].startswith(prefix), argv[-1])
            unwrapped = argv[-1][len(prefix) :]
            if input is not None:
                self.assertEqual(unwrapped, "bash -s")
                payload = input.encode("utf-8") if isinstance(input, str) else input
                return subprocess.run(
                    ["bash", "-s"], input=payload, env=env, capture_output=True, timeout=timeout or 30,
                )
            return subprocess.run(
                ["sh", "-c", unwrapped], env=env, capture_output=True, text=True, timeout=timeout or 30,
            )

        return run_wsl_ssh

    def test_prepare_ssh_command_keeps_short_commands_backward_compatible(self):
        self.assertEqual(
            prepare_ssh_command("linux-node", "echo ok", control_master=False),
            (["ssh", *SSH_BASE_OPTS, "--", "linux-node", "echo ok"], None),
        )
        self.assertEqual(
            prepare_ssh_command("win-node", "echo ok", wsl_distro="Ubuntu-24.04", control_master=False),
            (ssh_argv_for_node("win-node", "echo ok", wsl_distro="Ubuntu-24.04"), None),
        )
        with self.assertRaises(ValueError):
            prepare_ssh_command("win-node", "echo ok", wsl_distro="Ubuntu; id", control_master=False)

    def test_prepare_ssh_command_moves_long_wsl_scripts_to_stdin(self):
        script = "set -eu\n" + "\n".join(
            f"printf '%s\\n' '长脚本 {{index}} {index} with \"quotes\" and $HOME'" for index in range(400)
        ).replace("{index} ", "")
        self.assertGreater(len(wrap_remote_command(script, wsl_distro="Ubuntu-24.04")), 3500)

        argv, stdin_text = prepare_ssh_command(
            "win-node", script, wsl_distro="Ubuntu-24.04", control_master=False,
        )
        self.assertEqual(argv, ["ssh", *SSH_BASE_OPTS, "--", "win-node", "wsl -d Ubuntu-24.04 -- bash -s"])
        self.assertLess(len(" ".join(argv)), 8191)
        self.assertLess(len(argv[-1]), 200)
        self.assertEqual(stdin_text, script)

        # max_inline_len forces the stdin channel for short commands too
        argv, stdin_text = prepare_ssh_command(
            "win-node", "echo ok", wsl_distro="Ubuntu-24.04", control_master=False, max_inline_len=0,
        )
        self.assertEqual(argv[-1], "wsl -d Ubuntu-24.04 -- bash -s")
        self.assertEqual(stdin_text, "echo ok")

        if shutil.which("bash"):
            result = subprocess.run(
                ["bash", "-s"], input=stdin_text, capture_output=True, text=True, timeout=15,
            )
            self.assertEqual((result.returncode, result.stdout), (0, "ok\n"))
            ran = subprocess.run(
                ["bash", "-s"], input=script, capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(ran.returncode, 0, ran.stderr)
            self.assertIn("长脚本 399", ran.stdout)

    def test_select_node_refuses_windows_node_without_wsl_distro(self):
        local = FleetNode(id="local", host_alias="local", is_local=True, online=True)
        win = FleetNode(id="win", host_alias="win", os="windows", online=True)
        wsl_win = FleetNode(id="win-wsl", host_alias="win-wsl", os="windows", online=True, wsl_distro="Ubuntu-24.04")
        self.assertEqual(node_unavailable_reason(win), "windows_missing_wsl_distro")
        self.assertEqual(node_unavailable_reason(local), "")
        self.assertEqual(node_unavailable_reason(wsl_win), "")

        node, reason = select_node_with_reason([win], preferred_host="win")
        self.assertIsNone(node)
        self.assertEqual(reason, "windows_missing_wsl_distro")
        self.assertEqual(select_node([win, local], preferred_host="auto").host_alias, "local")
        self.assertEqual(select_node([wsl_win], preferred_host="win-wsl").host_alias, "win-wsl")

    def test_spawn_refuses_windows_node_without_wsl_distro(self):
        win = FleetNode(id="win", host_alias="win-node", os="windows", online=True)
        run = Mock()
        executor = RemoteTmuxExecutor(run_cmd=run, circuit_breaker=RemoteInfraCircuitBreaker())
        launch = executor.spawn(
            "win-node", "hf-wsl", "~/work dir", "set -eu; echo hi", str(self.work / "ready"), node=win,
        )
        self.assertFalse(launch["ok"])
        self.assertEqual(launch["reason"], "windows_missing_wsl_distro")
        self.assertIn("windows_missing_wsl_distro", launch["error"])
        self.assertEqual(run.call_count, 0)

    def test_hub_prepare_refuses_windows_node_without_wsl_distro(self):
        win = FleetNode(id="win", host_alias="win-node", os="windows", online=True)
        run = Mock()
        hub = GitBranchHub(run_cmd=run, circuit_breaker=RemoteInfraCircuitBreaker())
        result = hub.prepare_remote_worktree(
            "win-node", ENDPOINT, "project", "task", "worker", "opc/task/base", BASE_SHA, node=win,
        )
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "windows_missing_wsl_distro")
        self.assertIn("windows_missing_wsl_distro", result["error"])
        self.assertEqual(run.call_count, 0)
        self.assertEqual(win.wsl_distro, "")

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_spawn_wsl_long_command_uses_stdin_script_and_cleans_up(self):
        recorded: list[tuple[list[str], bytes | None]] = []
        executor = RemoteTmuxExecutor(run_cmd=self._runner(recorded), circuit_breaker=RemoteInfraCircuitBreaker())
        payload = "很长的中文提示 " * 400
        command = f"printf '%s\\n' {shlex.quote(payload)} > long-command.txt"

        launch = executor.spawn(
            "win-node", "hf-wsl", "~/work dir", command, str(self.work / "ready"),
            attempt_id="att-long-1", wsl_distro="Ubuntu-24.04",
        )
        self.assertTrue(launch["ok"], launch)
        argv, stdin_bytes = recorded[0]
        self.assertEqual(argv[-1], "wsl -d Ubuntu-24.04 -- bash -s")
        self.assertLess(len(" ".join(argv)), 8191)
        self.assertIsNotNone(stdin_bytes)
        stdin_text = stdin_bytes.decode("utf-8")
        self.assertIn("mktemp", stdin_text)
        self.assertIn("chmod 700", stdin_text)
        self.assertIn("tmux new-session", stdin_text)

        poll = executor.poll(
            "win-node", "hf-wsl", launch["ready_file"], "att-long-1", wsl_distro="Ubuntu-24.04",
        )
        self.assertEqual((poll["status"], poll["ok"], poll["exit_code"]), ("completed", True, 0))
        self.assertEqual((self.work / "long-command.txt").read_text(encoding="utf-8"), payload + "\n")
        self.assertEqual(list(self.tmpdir.iterdir()), [])

    @unittest.skipUnless(shutil.which("bash") and shutil.which("sh"), "bash and sh required")
    def test_spawn_wsl_short_command_still_uses_the_inline_wrapper(self):
        recorded: list[tuple[list[str], str | None]] = []
        executor = RemoteTmuxExecutor(run_cmd=self._runner(recorded), circuit_breaker=RemoteInfraCircuitBreaker())
        launch = executor.spawn(
            "win-node", "hf-wsl", "~/work dir", "printf 'short\\n'", str(self.work / "ready"),
            attempt_id="att-short-1", wsl_distro="Ubuntu-24.04",
        )
        self.assertTrue(launch["ok"], launch)
        argv, stdin_text = recorded[0]
        self.assertIsNone(stdin_text)
        self.assertTrue(argv[-1].startswith('wsl -d Ubuntu-24.04 -- bash -c "bash <(echo '), argv[-1])
        poll = executor.poll(
            "win-node", "hf-wsl", launch["ready_file"], "att-short-1", wsl_distro="Ubuntu-24.04",
        )
        self.assertEqual((poll["status"], poll["ok"]), ("completed", True))


    def test_pinned_remote_circuit_open_falls_back_only_to_local_never_other_remote(self):
        breaker = RemoteInfraCircuitBreaker(threshold=1, cooldown_secs=600.0)
        remote_a = FleetNode(id="remote-a", host_alias="remote-a", online=True, available_clis=["codex"])
        remote_b = FleetNode(id="remote-b", host_alias="remote-b", online=True, available_clis=["codex"])
        local = FleetNode(id="local", host_alias="local", is_local=True, online=True, available_clis=["codex"])
        breaker.record_failure("remote-a", "ssh refused")
        # With local available, pinned remote-a falls back strictly to local, never remote-b.
        picked, reason = select_node_with_reason(
            [remote_a, remote_b, local], preferred_host="remote-a", circuit_breaker=breaker,
        )
        self.assertEqual(reason, "")
        self.assertIsNotNone(picked)
        self.assertEqual(picked.host_alias, "local")
        # Without local, pinned remote-a refuses to reroute to unauthorized remote-b.
        picked_none, reason_none = select_node_with_reason(
            [remote_a, remote_b], preferred_host="remote-a", circuit_breaker=breaker,
        )
        self.assertIsNone(picked_none)
        self.assertEqual(reason_none, "remote_infra_circuit_open")

    def test_half_open_probe_claims_exclusively_across_concurrent_callers(self):
        breaker = RemoteInfraCircuitBreaker(threshold=1, cooldown_secs=10.0)
        breaker.record_failure("worker", "down", now=100.0)
        self.assertTrue(breaker.is_tripped("worker", now=105.0))
        self.assertFalse(breaker.is_tripped("worker", now=111.0))
        # First caller after cooldown claims exclusive half-open recovery probe; siblings see tripped.
        self.assertTrue(breaker.try_claim_half_open("worker", lease_secs=60.0, now=111.0))
        self.assertFalse(breaker.try_claim_half_open("worker", lease_secs=60.0, now=112.0))
        self.assertTrue(breaker.is_tripped("worker", now=112.0))
        breaker.record_success("worker")
        self.assertFalse(breaker.is_tripped("worker", now=113.0))


if __name__ == "__main__":
    unittest.main()
