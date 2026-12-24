"""CLI and v1-driver wiring tests for completion sound hooks and `hflow config set-sound`."""

from __future__ import annotations

import argparse
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

# Support plain `python3 -m unittest tests/test_cli_sound.py` without PYTHONPATH=src.
ROOT = Path(__file__).resolve().parents[1]
try:
    from hflow import cli, evolve_loop, notify_sound, v1_driver
except ModuleNotFoundError as exc:
    if exc.name != "hflow":
        raise
    sys.path.insert(0, str(ROOT / "src"))
    from hflow import cli, evolve_loop, notify_sound, v1_driver

from hflow.contracts import (
    CloseoutResult,
    DeliveryResult,
    ExecutionSpec,
    EXIT_FAILED,
    EXIT_FORBIDDEN,
    EXIT_INVALID_INPUT,
    EXIT_OK,
)
from hflow.ledger import Ledger


def _fake_apply_sound_mutation(action: str, payload: dict | None = None) -> dict:
    """Return a realistic config_ui mutation dict without depending on sibling shard s4."""
    defaults = {
        "enabled": True,
        "sound": "cow-mooing",
        "custom_file": "",
        "on_failure": False,
    }
    if action == "set_sound" and isinstance(payload, dict):
        sound_state = {**defaults, **payload}
    else:
        sound_state = dict(defaults)
    return {
        "ok": True,
        "action": action,
        "state": {"sound": sound_state},
    }


class _HermeticSoundMixin:
    """Hermetic environment and CLI invocation helpers shared by sound tests."""

    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory(prefix="hflow-cli-sound-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.workspace = self.root / "repo"
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.fake_home = self.root / "home"
        self.hflow_home = self.fake_home / ".herdr" / "hflow"
        self.hflow_home.mkdir(parents=True, exist_ok=True)
        self.ledger_db = self.hflow_home / "ledger.db"

        clean_env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("HFLOW_", "HC_"))
        }
        clean_env.update(
            HOME=str(self.fake_home),
            HFLOW_HOME=str(self.hflow_home),
            HFLOW_LEDGER_DB=str(self.ledger_db),
        )
        env_patch = patch.dict(os.environ, clean_env, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.ledger = Ledger(db_path=self.ledger_db)

    def call(self, *args: str) -> tuple[int, str, str]:
        stdout, stderr = StringIO(), StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def invoke(self, *args: str, status: int = EXIT_OK):
        code, out, err = self.call(*args, "--json")
        self.assertEqual(code, status, err or out)
        return json.loads(out) if out else None

    def _create_run(self, run_id: str = "run-1", *, status: str | None = None) -> None:
        self.ledger.create_run(
            ExecutionSpec("task-1", "project", str(self.workspace), "测试", "具体描述"),
            run_id=run_id,
            base_sha="abc123",
        )
        if status is not None:
            self.ledger.update_run_status(
                run_id,
                status,
                summary={
                    "work_dir": str(self.workspace),
                    "branch": "topic",
                    "subject_sha": "abc123",
                },
            )


class CliRunSoundHookTests(_HermeticSoundMixin, unittest.TestCase):
    def test_run_calls_sound_hook_for_terminal_statuses(self) -> None:
        cases = (
            ("run-completed", "completed", True, EXIT_OK),
            ("run-awaiting", "awaiting_closeout", True, EXIT_OK),
            ("run-failed", "failed", False, EXIT_FAILED),
        )
        for run_id, terminal_status, ok, expected_code in cases:
            with self.subTest(terminal_status=terminal_status):
                summary = {
                    "ok": ok,
                    "run_id": run_id,
                    "formation": "solo",
                    "mode": "solo",
                    "status": terminal_status,
                }
                with (
                    patch.object(cli, "FormationOrchestrator") as formation,
                    patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
                    patch.object(
                        cli.notify_sound,
                        "maybe_play_completion_sound",
                        return_value={"played": True},
                    ) as sound_hook,
                ):
                    formation.return_value.execute.return_value = summary
                    payload = self.invoke(
                        "run",
                        "--prompt",
                        "ship it",
                        "--repo",
                        str(self.workspace),
                        "--host",
                        "local",
                        status=expected_code,
                    )
                self.assertEqual(payload["run_id"], run_id)
                sound_hook.assert_called_once()
                kwargs = sound_hook.call_args.kwargs
                self.assertEqual(kwargs["run_id"], run_id)
                self.assertEqual(kwargs["terminal_status"], terminal_status)
                self.assertEqual(kwargs["origin"], "run")
                self.assertIs(kwargs["stderr_fn"], cli._evolve_stderr)

    def test_run_sound_hook_stderr_only_keeps_json_stdout_valid(self) -> None:
        def _noisy_sound(*_args, **kwargs):
            stderr_fn = kwargs.get("stderr_fn")
            if callable(stderr_fn):
                stderr_fn("[sound] diagnostic warning on stderr")
            return {"played": False, "reason": "no_player"}

        summary = {
            "ok": True,
            "run_id": "run-json",
            "formation": "solo",
            "status": "completed",
        }
        with (
            patch.object(cli, "FormationOrchestrator") as formation,
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                cli.notify_sound,
                "maybe_play_completion_sound",
                side_effect=_noisy_sound,
            ) as sound_hook,
        ):
            formation.return_value.execute.return_value = summary
            code, out, err = self.call(
                "run",
                "--prompt",
                "ship it",
                "--repo",
                str(self.workspace),
                "--host",
                "local",
                "--json",
            )
        self.assertEqual(code, EXIT_OK, err)
        sound_hook.assert_called_once()
        payload = json.loads(out)
        self.assertEqual(payload["run_id"], "run-json")
        self.assertIn("[sound] diagnostic warning on stderr", err)
        self.assertNotIn("[sound] diagnostic warning on stderr", out)

    def test_run_dry_run_does_not_call_sound_hook(self) -> None:
        with (
            patch.object(cli, "FormationOrchestrator") as formation,
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(cli.notify_sound, "maybe_play_completion_sound") as sound_hook,
        ):
            formation.return_value.plan_preview.return_value = {"ok": True, "mode": "solo"}
            payload = self.invoke(
                "run",
                "--prompt",
                "ship it",
                "--repo",
                str(self.workspace),
                "--host",
                "local",
                "--dry-run",
            )
        self.assertTrue(payload["ok"])
        sound_hook.assert_not_called()

    def test_run_swallows_sound_hook_exception_and_emits_valid_json(self) -> None:
        summary = {
            "ok": True,
            "run_id": "run-sound-exc",
            "formation": "solo",
            "status": "completed",
        }
        with (
            patch.object(cli, "FormationOrchestrator") as formation,
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                cli.notify_sound,
                "maybe_play_completion_sound",
                side_effect=RuntimeError("audio device exploded"),
            ) as sound_hook,
        ):
            formation.return_value.execute.return_value = summary
            code, out, err = self.call(
                "run",
                "--prompt",
                "ship it",
                "--repo",
                str(self.workspace),
                "--host",
                "local",
                "--json",
            )
        self.assertEqual(code, EXIT_OK, err)
        sound_hook.assert_called_once()
        payload = json.loads(out)
        self.assertEqual(payload["run_id"], "run-sound-exc")
        self.assertNotIn("audio device exploded", out)


class CliCloseoutSoundHookTests(_HermeticSoundMixin, unittest.TestCase):
    def test_closeout_plan_mode_does_not_call_sound_hook(self) -> None:
        self._create_run("run-1", status="awaiting_closeout")
        with (
            patch.object(cli, "run_closeout", return_value=CloseoutResult(True, "manual", "plan_ready")),
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(cli.notify_sound, "maybe_play_completion_sound") as sound_hook,
        ):
            payload = self.invoke("closeout", "--run", "run-1")
        self.assertTrue(payload["ok"])
        sound_hook.assert_not_called()

    def test_closeout_apply_ok_calls_sound_hook_with_completed(self) -> None:
        self._create_run("run-1", status="awaiting_closeout")
        with (
            patch.object(cli, "run_closeout", return_value=CloseoutResult(True, "manual", "merged")),
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                cli.notify_sound,
                "maybe_play_completion_sound",
                return_value={"played": True},
            ) as sound_hook,
        ):
            payload = self.invoke("closeout", "--run", "run-1", "--apply")
        self.assertTrue(payload["ok"])
        sound_hook.assert_called_once()
        kwargs = sound_hook.call_args.kwargs
        self.assertEqual(kwargs["run_id"], "run-1")
        self.assertEqual(kwargs["terminal_status"], "completed")
        self.assertEqual(kwargs["origin"], "closeout")
        self.assertIs(kwargs["stderr_fn"], cli._evolve_stderr)

    def test_closeout_apply_failure_calls_sound_hook_with_failed(self) -> None:
        self._create_run("run-1", status="awaiting_closeout")
        with (
            patch.object(cli, "run_closeout", return_value=CloseoutResult(False, "manual", "failed")),
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                cli.notify_sound,
                "maybe_play_completion_sound",
                return_value={"played": False},
            ) as sound_hook,
        ):
            payload = self.invoke("closeout", "--run", "run-1", "--apply", status=EXIT_FAILED)
        self.assertFalse(payload["ok"])
        sound_hook.assert_called_once()
        kwargs = sound_hook.call_args.kwargs
        self.assertEqual(kwargs["run_id"], "run-1")
        self.assertEqual(kwargs["terminal_status"], "failed")
        self.assertEqual(kwargs["origin"], "closeout")
        self.assertIs(kwargs["stderr_fn"], cli._evolve_stderr)

    def test_closeout_apply_swallows_sound_exception_and_keeps_json_clean(self) -> None:
        for run_id, result, expected_code in (
            ("run-ok-exc", CloseoutResult(True, "manual", "merged"), EXIT_OK),
            ("run-fail-exc", CloseoutResult(False, "manual", "failed"), EXIT_FAILED),
        ):
            with self.subTest(run_id=run_id):
                self._create_run(run_id, status="awaiting_closeout")
                with (
                    patch.object(cli, "run_closeout", return_value=result),
                    patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
                    patch.object(
                        cli.notify_sound,
                        "maybe_play_completion_sound",
                        side_effect=RuntimeError("closeout sound failed"),
                    ) as sound_hook,
                ):
                    code, out, _err = self.call("closeout", "--run", run_id, "--apply", "--json")
                self.assertEqual(code, expected_code)
                sound_hook.assert_called_once()
                payload = json.loads(out)
                self.assertEqual(payload["status"], result.status)
                self.assertNotIn("closeout sound failed", out)


class CliDeliverSoundHookTests(_HermeticSoundMixin, unittest.TestCase):
    def test_deliver_plan_does_not_call_sound_hook(self) -> None:
        self._create_run("run-1")
        delivered = DeliveryResult(
            delivery_id="dlv-plan",
            run_id="run-1",
            status="delivered",
            ok=True,
            summary="plan preview",
        )
        with (
            patch.object(cli.delivery, "deliver_run", return_value=delivered),
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(cli.notify_sound, "maybe_play_completion_sound") as sound_hook,
        ):
            self.invoke("deliver", "--run", "run-1", "--repo", str(self.workspace), "--plan")
        sound_hook.assert_not_called()

    def test_deliver_non_terminal_statuses_do_not_call_sound_hook(self) -> None:
        self._create_run("run-1")
        for status in ("pending", "judging"):
            with self.subTest(status=status):
                res = DeliveryResult(
                    delivery_id=f"dlv-{status}",
                    run_id="run-1",
                    status=status,
                    ok=True,
                    summary="in progress",
                )
                with (
                    patch.object(cli.delivery, "deliver_run", return_value=res),
                    patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
                    patch.object(cli.notify_sound, "maybe_play_completion_sound") as sound_hook,
                ):
                    self.invoke("deliver", "--run", "run-1", "--repo", str(self.workspace))
                sound_hook.assert_not_called()

    def test_deliver_terminal_statuses_call_sound_hook(self) -> None:
        cases = (
            ("run-dlv-ok", "dlv-1", "delivered", True, EXIT_OK),
            ("run-dlv-fail", "dlv-2", "failed", False, EXIT_FAILED),
            ("run-dlv-human", "dlv-3", "needs_human", False, EXIT_FAILED),
        )
        for run_id, delivery_id, status, ok, expected_code in cases:
            with self.subTest(status=status):
                self._create_run(run_id)
                res = DeliveryResult(
                    delivery_id=delivery_id,
                    run_id=run_id,
                    status=status,
                    ok=ok,
                    summary=f"status={status}",
                )
                with (
                    patch.object(cli.delivery, "deliver_run", return_value=res),
                    patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
                    patch.object(
                        cli.notify_sound,
                        "maybe_play_completion_sound",
                        return_value={"played": ok},
                    ) as sound_hook,
                ):
                    payload = self.invoke(
                        "deliver",
                        "--run",
                        run_id,
                        "--repo",
                        str(self.workspace),
                        status=expected_code,
                    )
                self.assertEqual(payload["delivery_id"], delivery_id)
                sound_hook.assert_called_once()
                kwargs = sound_hook.call_args.kwargs
                self.assertEqual(kwargs["run_id"], run_id)
                self.assertEqual(kwargs["delivery_id"], delivery_id)
                self.assertEqual(kwargs["terminal_status"], status)
                self.assertEqual(kwargs["origin"], "deliver")
                self.assertIs(kwargs["stderr_fn"], cli._evolve_stderr)

    def test_deliver_swallows_sound_exception_and_keeps_json_clean(self) -> None:
        self._create_run("run-exc")
        res = DeliveryResult(
            delivery_id="dlv-exc",
            run_id="run-exc",
            status="delivered",
            ok=True,
            summary="landed",
        )
        with (
            patch.object(cli.delivery, "deliver_run", return_value=res),
            patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                cli.notify_sound,
                "maybe_play_completion_sound",
                side_effect=RuntimeError("deliver sound crashed"),
            ) as sound_hook,
        ):
            code, out, err = self.call(
                "deliver", "--run", "run-exc", "--repo", str(self.workspace), "--json",
            )
        self.assertEqual(code, EXIT_OK, err)
        sound_hook.assert_called_once()
        payload = json.loads(out)
        self.assertEqual(payload["delivery_id"], "dlv-exc")
        self.assertNotIn("deliver sound crashed", out)


class V1DriverWaitSoundHookTests(_HermeticSoundMixin, unittest.TestCase):
    def _write_batch(self, batch_id: str, *, verify_cmd: str | None = None) -> Path:
        repo = self.root / f"repo-{batch_id}"
        repo.mkdir(parents=True, exist_ok=True)
        worker = {
            "name": "feat",
            "runner": "claude",
            "tid": "t-w1",
            "hc_name": "hf-feat",
            "prompt_file": str(self.root / f"prompt-{batch_id}.md"),
            "owned_paths": ["src/hflow/cli.py"],
            "branch": "hflow/batch/feat",
            "worktree": str(repo / "wt-feat"),
            "round": 1,
            "pre_turn": 0,
        }
        state = {
            "batch_id": batch_id,
            "repo_root": str(repo),
            "base_sha": "abc123",
            "isolation": "worktree",
            "auto_trust": False,
            "verify_cmd": verify_cmd,
            "view": "hidden",
            "closed": False,
            "no_viz": True,
            "workers": [worker],
        }
        v1_driver.save_state(str(repo), batch_id, state)
        return repo

    def _wait_args(self, batch_id: str, **overrides) -> argparse.Namespace:
        defaults = {
            "batch": batch_id,
            "timeout": 30,
            "job": None,
            "no_auto_trust": False,
            "heartbeat": 0,
            "no_auto_nudge": False,
            "idle_nudge": 30,
            "idle_settle": 45,
            "wait_any": False,
            "verify": None,
            "no_verify": False,
            "no_auto_failover": False,
        }
        defaults.update(overrides)
        return argparse.Namespace(**defaults)

    def test_cmd_wait_success_calls_sound_hook_with_stderr_only(self) -> None:
        repo = self._write_batch("b-ok")

        def _noisy_sound(**kwargs):
            stderr_fn = kwargs.get("stderr_fn")
            if callable(stderr_fn):
                stderr_fn("[sound] v1 stderr notice")
            return {"played": True}

        out_buf, err_buf = StringIO(), StringIO()
        with (
            patch.object(v1_driver, "git_root", return_value=str(repo)),
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                notify_sound,
                "maybe_play_completion_sound",
                side_effect=_noisy_sound,
            ) as sound_hook,
            redirect_stdout(out_buf),
            redirect_stderr(err_buf),
        ):
            rc = v1_driver.cmd_wait(self._wait_args("b-ok"))

        self.assertEqual(rc, 0)
        sound_hook.assert_called_once()
        kwargs = sound_hook.call_args.kwargs
        self.assertEqual(kwargs["batch_id"], "b-ok")
        self.assertEqual(kwargs["origin"], "v1_batch")
        self.assertEqual(kwargs["terminal_status"], "completed")
        self.assertTrue(callable(kwargs["stderr_fn"]))
        self.assertIn("[sound] v1 stderr notice", err_buf.getvalue())
        self.assertNotIn("[sound] v1 stderr notice", out_buf.getvalue())

    def test_cmd_wait_failure_calls_sound_hook_with_failed(self) -> None:
        repo = self._write_batch("b-fail")
        with (
            patch.object(v1_driver, "git_root", return_value=str(repo)),
            patch.object(v1_driver, "wait_single_worker", return_value=("ERROR", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=1),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
            patch.object(
                notify_sound,
                "maybe_play_completion_sound",
                return_value={"played": False},
            ) as sound_hook,
            redirect_stderr(StringIO()),
        ):
            rc = v1_driver.cmd_wait(self._wait_args("b-fail"))

        self.assertEqual(rc, 1)
        sound_hook.assert_called_once()
        kwargs = sound_hook.call_args.kwargs
        self.assertEqual(kwargs["batch_id"], "b-fail")
        self.assertEqual(kwargs["origin"], "v1_batch")
        self.assertEqual(kwargs["terminal_status"], "failed")

    def test_cmd_wait_still_calls_sound_hook_when_ledger_is_none(self) -> None:
        repo = self._write_batch("b-no-ledger")
        with (
            patch.object(v1_driver, "git_root", return_value=str(repo)),
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=None),
            patch.object(evolve_loop, "maybe_run_post_run_review") as review_hook,
            patch.object(
                notify_sound,
                "maybe_play_completion_sound",
                return_value={"played": True},
            ) as sound_hook,
            redirect_stderr(StringIO()),
        ):
            rc = v1_driver.cmd_wait(self._wait_args("b-no-ledger"))

        self.assertEqual(rc, 0)
        review_hook.assert_not_called()
        sound_hook.assert_called_once()
        self.assertEqual(sound_hook.call_args.kwargs["batch_id"], "b-no-ledger")
        self.assertEqual(sound_hook.call_args.kwargs["origin"], "v1_batch")
        self.assertEqual(sound_hook.call_args.kwargs["terminal_status"], "completed")

    def test_cmd_wait_still_calls_sound_hook_when_evolve_review_raises(self) -> None:
        repo = self._write_batch("b-review-exc")
        with (
            patch.object(v1_driver, "git_root", return_value=str(repo)),
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(
                evolve_loop,
                "maybe_run_post_run_review",
                side_effect=RuntimeError("review failed"),
            ) as review_hook,
            patch.object(
                notify_sound,
                "maybe_play_completion_sound",
                return_value={"played": True},
            ) as sound_hook,
            redirect_stderr(StringIO()),
        ):
            rc = v1_driver.cmd_wait(self._wait_args("b-review-exc"))

        self.assertEqual(rc, 0)
        review_hook.assert_called_once()
        sound_hook.assert_called_once()
        self.assertEqual(sound_hook.call_args.kwargs["batch_id"], "b-review-exc")
        self.assertEqual(sound_hook.call_args.kwargs["terminal_status"], "completed")

    def test_cmd_wait_swallows_sound_hook_exception_and_returns_final_rc(self) -> None:
        for batch_id, report_rc, expected_rc in (
            ("b-sound-exc-ok", 0, 0),
            ("b-sound-exc-fail", 1, 1),
        ):
            with self.subTest(batch_id=batch_id):
                repo = self._write_batch(batch_id)
                with (
                    patch.object(v1_driver, "git_root", return_value=str(repo)),
                    patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", return_value=report_rc),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
                    patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}),
                    patch.object(
                        notify_sound,
                        "maybe_play_completion_sound",
                        side_effect=RuntimeError("v1 sound crash"),
                    ) as sound_hook,
                    redirect_stderr(StringIO()),
                ):
                    rc = v1_driver.cmd_wait(self._wait_args(batch_id))
                self.assertEqual(rc, expected_rc)
                sound_hook.assert_called_once()

    def test_cmd_wait_any_does_not_call_sound_hook(self) -> None:
        repo = self._write_batch("b-any")
        with (
            patch.object(v1_driver, "git_root", return_value=str(repo)),
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review") as review_hook,
            patch.object(notify_sound, "maybe_play_completion_sound") as sound_hook,
            redirect_stderr(StringIO()),
        ):
            rc = v1_driver.cmd_wait(self._wait_args("b-any", wait_any=True))

        self.assertEqual(rc, 0)
        review_hook.assert_not_called()
        sound_hook.assert_not_called()


class CliConfigSetSoundTests(_HermeticSoundMixin, unittest.TestCase):
    def test_parser_subcommand_json_top_level_count_and_worker_airlock(self) -> None:
        parser = cli.build_parser()
        top_choices = next(
            action.choices
            for action in parser._actions
            if isinstance(action, argparse._SubParsersAction)
        )
        self.assertEqual(len(top_choices), 43)
        self.assertIn("sound", top_choices)
        config_choices = next(
            action.choices
            for action in top_choices["config"]._actions
            if isinstance(action, argparse._SubParsersAction)
        )
        self.assertIn("set-sound", config_choices)

        parsed = parser.parse_args(["config", "set-sound", "--enable", "--json"])
        self.assertEqual(parsed.config_action, "set-sound")
        self.assertTrue(parsed.enabled)
        self.assertTrue(parsed.json)

        with (
            patch.dict(os.environ, {"HFLOW_WORKER": "1"}),
            patch.object(cli.config_ui, "apply_config_mutation") as mutate,
            patch.object(cli.notify_sound, "play_sound_test") as play_test,
        ):
            code, _out, err = self.call("config", "set-sound", "--enable")
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertIn("HFLOW_WORKER=1", err)
        mutate.assert_not_called()
        play_test.assert_not_called()

    def test_set_sound_triggers_and_sound_play_command(self) -> None:
        code, out, _err = self.call("config", "set-sound", "--triggers", "deliver,closeout,audit", "--json")
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual(data["state"]["sound"]["triggers"], ["deliver", "closeout", "audit"])

        code, out, _err = self.call("config", "set-sound", "--triggers", "none", "--json")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["state"]["sound"]["triggers"], [])

        code, _out, _err = self.call("config", "set-sound", "--triggers", "deliver,bogus")
        self.assertNotEqual(code, 0)

        with patch.object(
            cli.notify_sound, "maybe_play_completion_sound",
            return_value={"played": True, "reason": "played", "sound": "cow-mooing", "player": "afplay", "path": "/x.wav", "trigger": "manual"},
        ) as play_mock:
            code, out, _err = self.call("sound", "play", "--json")
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(out)["ok"])
        self.assertEqual(play_mock.call_args.kwargs["trigger"], "manual")
        self.assertEqual(play_mock.call_args.kwargs["cooldown_secs"], 0.0)
        self.assertFalse(play_mock.call_args.kwargs["force"])

        with patch.dict(os.environ, {"HFLOW_WORKER": "1"}):
            code, _out, err = self.call("sound", "play")
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertIn("HFLOW_WORKER=1", err)

        with patch.object(
            cli.notify_sound, "maybe_play_completion_sound",
            return_value={"played": False, "reason": "disabled", "sound": "cow-mooing", "player": "", "path": "", "trigger": "manual"},
        ):
            code, out, _err = self.call("sound", "play", "--json")
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(out)["ok"])

    def test_set_sound_enable_human_and_json(self) -> None:
        with (
            patch.object(
                cli.config_ui,
                "apply_config_mutation",
                side_effect=_fake_apply_sound_mutation,
            ) as mutate,
            patch.object(cli.notify_sound, "play_sound_test") as play_test,
        ):
            code, out, err = self.call("config", "set-sound", "--enable")
            self.assertEqual(code, EXIT_OK, err)
            self.assertEqual(out.strip(), "Saved set_sound")
            mutate.assert_called_once_with("set_sound", {"enabled": True})

            mutate.reset_mock()
            payload = self.invoke("config", "set-sound", "--enable")
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["action"], "set_sound")
            self.assertTrue(payload["state"]["sound"]["enabled"])
            mutate.assert_called_once_with("set_sound", {"enabled": True})
            play_test.assert_not_called()

    def test_set_sound_individual_edit_flags(self) -> None:
        cases = (
            (("--disable",), {"enabled": False}),
            (("--sound", "cow-mooing"), {"sound": "cow-mooing"}),
            (("--file", "/tmp/moo.wav"), {"custom_file": "/tmp/moo.wav"}),
            (("--file", ""), {"custom_file": ""}),
            (("--on-failure",), {"on_failure": True}),
            (("--no-on-failure",), {"on_failure": False}),
        )
        for flags, expected_payload in cases:
            with self.subTest(flags=flags):
                with (
                    patch.object(
                        cli.config_ui,
                        "apply_config_mutation",
                        side_effect=_fake_apply_sound_mutation,
                    ) as mutate,
                    patch.object(cli.notify_sound, "play_sound_test") as play_test,
                ):
                    payload = self.invoke("config", "set-sound", *flags)
                self.assertTrue(payload["ok"])
                self.assertEqual(payload["action"], "set_sound")
                mutate.assert_called_once_with("set_sound", expected_payload)
                play_test.assert_not_called()

    def test_set_sound_combined_edit_flags(self) -> None:
        with (
            patch.object(
                cli.config_ui,
                "apply_config_mutation",
                side_effect=_fake_apply_sound_mutation,
            ) as mutate,
            patch.object(cli.notify_sound, "play_sound_test") as play_test,
        ):
            payload = self.invoke(
                "config",
                "set-sound",
                "--enable",
                "--sound",
                "cow-mooing",
                "--file",
                "/tmp/a.wav",
                "--on-failure",
            )
        self.assertTrue(payload["ok"])
        mutate.assert_called_once_with(
            "set_sound",
            {
                "enabled": True,
                "sound": "cow-mooing",
                "custom_file": "/tmp/a.wav",
                "on_failure": True,
            },
        )
        play_test.assert_not_called()

    def test_set_sound_reset(self) -> None:
        with (
            patch.object(
                cli.config_ui,
                "apply_config_mutation",
                side_effect=_fake_apply_sound_mutation,
            ) as mutate,
            patch.object(cli.notify_sound, "play_sound_test") as play_test,
        ):
            code, out, err = self.call("config", "set-sound", "--reset")
            self.assertEqual(code, EXIT_OK, err)
            self.assertEqual(out.strip(), "Saved reset_sound")
            mutate.assert_called_once_with("reset_sound", {})

            mutate.reset_mock()
            payload = self.invoke("config", "set-sound", "--reset")
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["action"], "reset_sound")
            mutate.assert_called_once_with("reset_sound", {})
            play_test.assert_not_called()

    def test_set_sound_test_alone_played_true_and_false(self) -> None:
        played_ok = {
            "played": True,
            "sound": "cow-mooing",
            "player": "afplay",
            "reason": "ok",
        }
        with (
            patch.object(cli.config_ui, "apply_config_mutation") as mutate,
            patch.object(cli.notify_sound, "play_sound_test", return_value=played_ok) as play_test,
        ):
            code, out, err = self.call("config", "set-sound", "--test")
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("sound test played=true", out)
            self.assertIn("sound=cow-mooing", out)
            self.assertIn("player=afplay", out)
            play_test.assert_called_once_with()

            play_test.reset_mock()
            payload = self.invoke("config", "set-sound", "--test")
            self.assertEqual(
                payload,
                {"ok": True, "action": "test_sound", "sound_result": played_ok},
            )
            play_test.assert_called_once_with()
            mutate.assert_not_called()

        played_fail = {
            "played": False,
            "sound": "cow-mooing",
            "player": "",
            "reason": "no_player",
        }
        with (
            patch.object(cli.config_ui, "apply_config_mutation") as mutate,
            patch.object(cli.notify_sound, "play_sound_test", return_value=played_fail) as play_test,
        ):
            code, out, err = self.call("config", "set-sound", "--test")
            self.assertEqual(code, EXIT_FAILED, err)
            self.assertIn("sound test played=false", out)
            self.assertIn("reason=no_player", out)
            play_test.assert_called_once_with()

            play_test.reset_mock()
            payload = self.invoke("config", "set-sound", "--test", status=EXIT_FAILED)
            self.assertEqual(
                payload,
                {"ok": False, "action": "test_sound", "sound_result": played_fail},
            )
            play_test.assert_called_once_with()
            mutate.assert_not_called()

    def test_set_sound_test_combined_with_config_edits(self) -> None:
        cases = (
            (
                "all_overrides",
                ("--enable", "--sound", "cow-mooing", "--file", "/tmp/a.wav", "--test"),
                {"enabled": True, "sound": "cow-mooing", "custom_file": "/tmp/a.wav"},
                {"sound_name": "cow-mooing", "custom_file": "/tmp/a.wav"},
                {"played": True, "sound": "cow-mooing", "player": "afplay", "reason": "ok"},
            ),
            (
                "clear_file_override",
                ("--file", "", "--test"),
                {"custom_file": ""},
                {"custom_file": ""},
                {"played": True, "sound": "cow-mooing", "player": "afplay", "reason": "ok"},
            ),
            (
                "enable_only_no_test_kwargs",
                ("--enable", "--test"),
                {"enabled": True},
                {},
                {"played": False, "sound": "cow-mooing", "player": "", "reason": "no_player"},
            ),
        )
        for label, flags, expected_mutation, expected_test_kwargs, sound_result in cases:
            with self.subTest(case=label):
                order: list[str] = []

                def _ordered_mutate(action: str, payload: dict) -> dict:
                    order.append("mutate")
                    return _fake_apply_sound_mutation(action, payload)

                def _ordered_test(**kwargs) -> dict:
                    order.append("test")
                    return dict(sound_result)

                with (
                    patch.object(
                        cli.config_ui,
                        "apply_config_mutation",
                        side_effect=_ordered_mutate,
                    ) as mutate,
                    patch.object(
                        cli.notify_sound,
                        "play_sound_test",
                        side_effect=_ordered_test,
                    ) as play_test,
                ):
                    payload = self.invoke("config", "set-sound", *flags)
                self.assertEqual(order, ["mutate", "test"])
                mutate.assert_called_once_with("set_sound", expected_mutation)
                play_test.assert_called_once_with(**expected_test_kwargs)
                self.assertTrue(payload["ok"])
                self.assertEqual(payload["action"], "set_sound")
                self.assertIn("state", payload)
                self.assertEqual(payload["sound_result"], sound_result)

        # Also verify human output when combining edits with --test.
        with (
            patch.object(
                cli.config_ui,
                "apply_config_mutation",
                side_effect=_fake_apply_sound_mutation,
            ),
            patch.object(
                cli.notify_sound,
                "play_sound_test",
                return_value={"played": True, "sound": "cow-mooing", "player": "afplay", "reason": "ok"},
            ),
        ):
            code, out, err = self.call("config", "set-sound", "--enable", "--test")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("Saved set_sound", out)
        self.assertIn("test played=true", out)

    def test_set_sound_no_args_returns_invalid_input(self) -> None:
        with (
            patch.object(cli.config_ui, "apply_config_mutation") as mutate,
            patch.object(cli.notify_sound, "play_sound_test") as play_test,
        ):
            code, out, err = self.call("config", "set-sound")
        self.assertEqual(code, EXIT_INVALID_INPUT)
        self.assertEqual(out, "")
        self.assertTrue(err.strip())
        mutate.assert_not_called()
        play_test.assert_not_called()

    def test_set_sound_reset_combined_with_other_options_returns_invalid_input(self) -> None:
        invalid_cases = (
            ("--reset", "--enable"),
            ("--reset", "--disable"),
            ("--reset", "--sound", "cow-mooing"),
            ("--reset", "--file", "/tmp/a.wav"),
            ("--reset", "--file", ""),
            ("--reset", "--on-failure"),
            ("--reset", "--no-on-failure"),
            ("--reset", "--test"),
        )
        for flags in invalid_cases:
            with self.subTest(flags=flags):
                with (
                    patch.object(cli.config_ui, "apply_config_mutation") as mutate,
                    patch.object(cli.notify_sound, "play_sound_test") as play_test,
                ):
                    code, out, err = self.call("config", "set-sound", *flags)
                self.assertEqual(code, EXIT_INVALID_INPUT)
                self.assertEqual(out, "")
                self.assertTrue(err.strip())
                mutate.assert_not_called()
                play_test.assert_not_called()

    def test_set_sound_mutually_exclusive_and_invalid_preset_raise_system_exit(self) -> None:
        parser = cli.build_parser()
        bad_argvs = (
            ["config", "set-sound", "--enable", "--disable"],
            ["config", "set-sound", "--on-failure", "--no-on-failure"],
            ["config", "set-sound", "--sound", "invalid-preset"],
        )
        for argv in bad_argvs:
            with self.subTest(argv=argv):
                err_buf = StringIO()
                with redirect_stderr(err_buf), self.assertRaises(SystemExit) as ctx:
                    parser.parse_args(argv)
                self.assertEqual(ctx.exception.code, 2)
                self.assertTrue(err_buf.getvalue().strip())

    def test_format_config_state_includes_sound_summary_with_and_without_sound_key(self) -> None:
        base_state = {
            "config_path": str(self.hflow_home / "config.json"),
            "executors": [],
            "slots": [],
            "repo_rules": [],
        }
        with_sound = {
            **base_state,
            "sound": {
                "enabled": False,
                "sound": "cow-mooing",
                "custom_file": "/tmp/custom.wav",
                "on_failure": True,
            },
        }
        rendered_supplied = cli._format_config_state(with_sound)
        self.assertIn(
            "[Sound] enabled=false sound=cow-mooing custom_file=/tmp/custom.wav on_failure=true",
            rendered_supplied,
        )

        rendered_default = cli._format_config_state(base_state)
        self.assertIn(
            "[Sound] enabled=true sound=cow-mooing custom_file=- on_failure=false",
            rendered_default,
        )


if __name__ == "__main__":
    unittest.main()
