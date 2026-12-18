"""Unit tests for the passive observer and post-task fingerprint hooks."""

from __future__ import annotations

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from textwrap import dedent
import threading
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from hflow import adapt_hooks, adapt_observer


class InFlightObserverTests(unittest.TestCase):
    def test_queue_full_drops_without_waiting_for_a_consumer(self) -> None:
        observer = adapt_observer.InFlightObserver(maxsize=1)
        accepted = observer.observe_text_chunk(
            "Warning: --old-model is deprecated", cli="grok", attempt_id="attempt-a",
        )
        self.assertEqual(len(accepted), 1)
        finished = threading.Event()
        returned = []

        def observe_while_full() -> None:
            returned.extend(observer.observe_text_chunk(
                "Warning: --old-effort is deprecated", cli="grok", attempt_id="attempt-b",
            ))
            finished.set()

        worker = threading.Thread(target=observe_while_full, daemon=True)
        worker.start()
        completed_while_full = finished.wait(0.25)
        self.assertEqual(observer.drain(), accepted)
        worker.join(timeout=1)
        self.assertTrue(completed_while_full)
        self.assertEqual(returned, [])
        self.assertEqual(observer.dropped_count, 1)
        self.assertEqual(observer.stats(), {"queued": 0, "dropped": 1, "maxsize": 1})

    def test_text_signals_deduplicate_by_attempt_kind_source_and_detail(self) -> None:
        observer = adapt_observer.InFlightObserver(maxsize=8)
        text = "Warning: --old-model is Deprecated"
        first = observer.observe_text_chunk(text, cli="grok", source="stderr", attempt_id="a")
        self.assertEqual([event.signal_kind for event in first], ["flag_deprecation"])
        self.assertEqual(observer.observe_text_chunk(text, cli="grok", source="stderr", attempt_id="a"), [])
        for source, attempt_id, detail in (
            ("screen", "a", text),
            ("stderr", "b", text),
            ("stderr", "a", "Warning: --old-effort is Deprecated"),
        ):
            with self.subTest(source=source, attempt_id=attempt_id, detail=detail):
                self.assertEqual(len(observer.observe_text_chunk(
                    detail, cli="grok", source=source, attempt_id=attempt_id,
                )), 1)
        self.assertEqual(len(observer.drain(attempt_id="a")), 3)
        self.assertEqual([event.attempt_id for event in observer.drain()], ["b"])
        self.assertEqual(observer.dropped_count, 0)

    def test_screen_banners_retirement_and_clap_errors(self) -> None:
        cases = (
            ("│ \x1b[32mTip: Cursor CLI is now Grok Build\x1b[0m │", "dialect_banner"),
            ("Warning: Model grok-example will be retired on 2030-01-01", "retirement_notice"),
            ("error: unexpected argument '--old-model' found", "schema_change"),
            ("error: invalid value 'extreme' for '--reasoning-effort'", "schema_change"),
            ("Deprecated. Override a legacy configuration key", "flag_deprecation"),
        )
        for message, kind in cases:
            with self.subTest(message=message):
                observer = adapt_observer.InFlightObserver()
                events = observer.observe_text_chunk(message, cli="grok")
                self.assertIn(kind, {event.signal_kind for event in events})
                self.assertTrue(all(event.source == "screen" for event in events))

    def test_structured_model_envelopes_report_models_with_attempt_metadata(self) -> None:
        model = "openrouter/vendor/model-a"
        cases = [
            ("codex", {"type": "turn_context", "payload": {"model": model}}),
            ("codex", {"type": "session_meta", "payload": {"model": model}}),
            ("agy", {"type": "init", "model": model}),
            ("omp", {"type": "model_change", "model": model}),
            ("omp", {"type": "message", "message": {"role": "assistant", "model": model}}),
        ]
        for cli in ("grok", "claude", "cursor-agent", "agy"):
            cases.extend((
                (cli, {"type": "system", "subtype": "init", "model": model}),
                (cli, {"type": "assistant", "message": {
                    "model": model, "content": [{"type": "text", "text": "Error: model not found"}],
                }}),
                (cli, {"type": "result", "modelUsage": {model: {"inputTokens": 1}}}),
            ))
        for cli, envelope in cases:
            with self.subTest(cli=cli, envelope=envelope):
                observer = adapt_observer.InFlightObserver()
                events = observer.observe_jsonl_line(
                    json.dumps(envelope), cli=cli, slot="mid", attempt_id="attempt-a", run_id="run-a",
                    requested_model="requested-model", scope_id="scope-a",
                )
                self.assertEqual([event.signal_kind for event in events], ["model_served"])
                event = events[0]
                self.assertIn(model, (event.client_reported_model, event.provider_reported_model))
                self.assertEqual((event.cli, event.slot, event.attempt_id, event.run_id), (cli, "mid", "attempt-a", "run-a"))
                self.assertEqual((event.source, event.requested_model, event.scope_id), ("jsonl", "requested-model", "scope-a"))
                self.assertEqual(observer.drain(), events)

    def test_structured_error_and_schema_events(self) -> None:
        cases = (
            ({"type": "error", "error": {"code": "model_not_found", "message": "Model not found"}}, "model_missing"),
            ({"type": "rate_limit", "retry_after": 10}, "quota_signal"),
            ({"type": "event_msg", "payload": {"type": "rate_limit_warning"}}, "quota_signal"),
            ({"type": "event_msg", "payload": {"type": "error", "message": "Warning: --old-model is deprecated"}}, "flag_deprecation"),
            ({"type": "turn_context", "payload": {"model": ["unexpected model field type"]}}, "schema_change"),
        )
        observer = adapt_observer.InFlightObserver()
        for envelope, kind in cases:
            with self.subTest(kind=kind):
                events = observer.observe_jsonl_line(json.dumps(envelope), cli="codex")
                self.assertIn(kind, {event.signal_kind for event in events})

    def test_assistant_content_and_malformed_jsonl_produce_no_signals(self) -> None:
        error = {"type": "error", "message": "Model not found: quota exceeded. Warning: --old-model is deprecated"}
        fenced_error = "```json\n" + json.dumps(error) + "\n```"
        cases = (
            ("codex", {"type": "item.completed", "item": {"type": "agent_message", "text": fenced_error}}),
            ("claude", {"type": "assistant", "message": {"content": [{"type": "text", "text": fenced_error}, error]}}),
            ("cursor-agent", {"type": "result", "result": fenced_error}),
            ("omp", {"type": "message", "message": {"role": "assistant", "content": [error]}}),
        )
        observer = adapt_observer.InFlightObserver()
        for cli, envelope in cases:
            with self.subTest(cli=cli):
                self.assertEqual(observer.observe_jsonl_line(json.dumps(envelope), cli=cli), [])
        for line in ("", "not JSON", '{"type":"error","message":', json.dumps([error]), fenced_error):
            with self.subTest(line=line):
                self.assertEqual(observer.observe_jsonl_line(line, cli="codex"), [])
        self.assertEqual(observer.drain(), [])


class AdaptFingerprintTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.hflow_home = self.home / "hflow"
        self.codex_cache = self.home / "codex" / "models_cache.json"
        self.codex_cache.parent.mkdir()
        self.env = {
            "HOME": str(self.home), "CODEX_HOME": str(self.codex_cache.parent), "HFLOW_HOME": str(self.hflow_home),
        }

    def _write_codex(self, models: list[dict[str, object]], **metadata: object) -> None:
        self.codex_cache.write_text(json.dumps({"models": models, **metadata}), encoding="utf-8")

    def _check_codex(self, **kwargs):
        return adapt_hooks.run_post_task_check("codex", hflow_home=self.hflow_home, env=self.env, **kwargs)

    def test_fingerprint_excludes_nonsemantic_fields_and_orders_values(self) -> None:
        model_a = {
            "model_id": "m-a", "visibility": "list", "context_tokens": 128_000,
            "supported_efforts": ["low", "high"], "upgrade_to": "m-c", "retirement_at": "2030-01-01",
        }
        model_b = {"model_id": "m-b"}
        fingerprint = adapt_hooks.compute_semantic_fingerprint([model_a, model_b])
        reordered = {
            **model_a, "supported_efforts": ["high", "low"], "timestamp": 123, "order": 2,
            "display_name": "Fixture model", "identity": "fixture-account", "credentials": "fixture-secret",
        }
        self.assertRegex(fingerprint, r"^[0-9a-f]{64}$")
        self.assertEqual(fingerprint, adapt_hooks.compute_semantic_fingerprint([model_b, reordered]))
        for field, value in (
            ("model_id", "m-other"), ("visibility", "hide"), ("context_tokens", 256_000),
            ("supported_efforts", ["low"]), ("upgrade_to", "m-d"), ("retirement_at", "2031-01-01"),
        ):
            with self.subTest(field=field):
                self.assertNotEqual(fingerprint, adapt_hooks.compute_semantic_fingerprint([
                    {**model_a, field: value}, model_b,
                ]))

    def test_codex_semantic_projection_ignores_etag_mtime_and_order(self) -> None:
        alpha = {
            "slug": "gpt-example-a", "visibility": "list", "context_window": 256_000,
            "supported_reasoning_levels": [{"effort": "medium"}, {"effort": "max"}],
            "upgrade": {"model": "gpt-example-b", "retirement_at": "2030-01-01"},
        }
        beta = {"slug": "gpt-example-b", "visibility": "hide"}
        self._write_codex([alpha, beta], etag="old", fetched_at="2025-01-01")
        first = adapt_hooks.collect_cli_fingerprint("codex", env=self.env)
        self.assertNotEqual(first["status"], "snapshot_unconfirmed")
        self.assertEqual(first["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {
                "model_id": "gpt-example-a", "visibility": "list", "context_tokens": 256_000,
                "supported_efforts": ["medium", "max"], "upgrade_to": "gpt-example-b", "retirement_at": "2030-01-01",
            },
            {"model_id": "gpt-example-b", "visibility": "hide"},
        ]))
        updated_alpha = {**alpha, "display_name": "Renamed", "priority": 42, "identity": "fixture-user"}
        self._write_codex([beta, updated_alpha], etag="new", fetched_at="2025-02-01")
        os.utime(self.codex_cache, (1_000_000_000, 1_000_000_000))
        before = self.codex_cache.read_bytes()
        self.assertEqual(adapt_hooks.collect_cli_fingerprint("codex", env=self.env)["fingerprint"], first["fingerprint"])
        self.assertEqual(self.codex_cache.read_bytes(), before)
        self.assertEqual(self.codex_cache.stat().st_mtime, 1_000_000_000)
        self._write_codex([{**alpha, "context_window": 300_000}, beta])
        self.assertNotEqual(adapt_hooks.collect_cli_fingerprint("codex", env=self.env)["fingerprint"], first["fingerprint"])

    def test_grok_and_cursor_project_only_model_fields(self) -> None:
        cases = (
            ("grok", "GROK_HOME", "models_cache.json", {"models": [{"id": "grok-example"}]}, ["grok-example"]),
            ("cursor-agent", "CURSOR_CONFIG_DIR", "cli-config.json", {
                "selectedModel": "openrouter/model-a", "availableModels": [{"id": "huggingface/model-b"}],
            }, ["openrouter/model-a", "huggingface/model-b"]),
        )
        for cli, env_key, filename, config, expected in cases:
            with self.subTest(cli=cli):
                directory = self.home / cli
                directory.mkdir()
                cache = directory / filename
                env = {**self.env, env_key: str(directory)}
                payload = json.dumps({**config, "identity": "fixture-account", "credentials": "fixture-private-value"})
                cache.write_text(payload, encoding="utf-8")
                result = adapt_hooks.collect_cli_fingerprint(cli, env=env)
                self.assertNotEqual(result["status"], "snapshot_unconfirmed")
                self.assertEqual(result["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
                    {"model_id": model} for model in expected
                ]))
                self.assertNotIn("fixture-private-value", json.dumps(result))
                self.assertNotIn("fixture-account", json.dumps(result))
                self.assertEqual(cache.read_text(encoding="utf-8"), payload)

    def test_claude_combines_settings_stats_and_latest_project_tail(self) -> None:
        directory = self.home / "claude"
        projects = directory / "projects" / "fixture" / "nested"
        projects.mkdir(parents=True)
        files = {
            directory / "settings.json": {"model": "claude-example-a", "env": {"ANTHROPIC_API_KEY": "fixture-private-value"}},
            directory / "stats-cache.json": {"modelUsage": {"gateway-a/model-b": {"inputTokens": 81}}},
            projects / "new.jsonl": {"type": "assistant", "message": {"model": "openrouter/model-c", "content": "fixture-prose"}},
            projects / "old.jsonl": {"type": "assistant", "message": {"model": "claude-example-old"}},
        }
        for path, data in files.items():
            path.write_text(json.dumps(data) + "\n", encoding="utf-8")
        os.utime(projects / "new.jsonl", (1_000_000_100, 1_000_000_100))
        os.utime(projects / "old.jsonl", (1_000_000_000, 1_000_000_000))
        env = {**self.env, "CLAUDE_CONFIG_DIR": str(directory)}
        result = adapt_hooks.collect_cli_fingerprint("claude", env=env)
        self.assertNotEqual(result["status"], "snapshot_unconfirmed")
        self.assertEqual(result["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {"model_id": model} for model in ("claude-example-a", "gateway-a/model-b", "openrouter/model-c")
        ]))
        self.assertNotIn("fixture-private-value", json.dumps(result))
        self.assertNotIn("fixture-prose", json.dumps(result))
        (projects / "new.jsonl").write_text("\n", encoding="utf-8")
        self.assertEqual(adapt_hooks.collect_cli_fingerprint("claude", env=env)["status"], "snapshot_unconfirmed")

    def test_unconfirmed_snapshots_do_not_overwrite_the_last_trusted_one(self) -> None:
        self._write_codex([{"slug": "gpt-example-a"}, {"slug": "gpt-example-b"}])
        self._check_codex()
        snapshots = adapt_hooks.adapt_dir(self.hflow_home) / "fingerprints.json"
        baseline = json.loads(snapshots.read_text(encoding="utf-8"))
        events_before = adapt_hooks.list_adapt_events(hflow_home=self.hflow_home)
        for content in (None, "{bad cache", "\n", '{"models": []}', '{"authenticated": false, "models": [{"slug": "gpt-fallback"}]}'):
            with self.subTest(content=content):
                if content is None:
                    self.codex_cache.unlink()
                else:
                    self.codex_cache.write_text(content, encoding="utf-8")
                self.assertEqual(adapt_hooks.collect_cli_fingerprint("codex", env=self.env)["status"], "snapshot_unconfirmed")
                result = self._check_codex()
                self.assertFalse(result["changed"])
                self.assertEqual(result["events"], [])
                self.assertEqual(json.loads(snapshots.read_text(encoding="utf-8")), baseline)
        self.assertEqual(adapt_hooks.list_adapt_events(hflow_home=self.hflow_home), events_before)

    def test_interleaved_older_sample_does_not_overwrite_newer_fingerprint(self) -> None:
        for mtime_change in (0, 1_000_000_000):
            with self.subTest(mtime_change=mtime_change):
                self._assert_older_sample_is_skipped(mtime_change)

    def _assert_older_sample_is_skipped(self, mtime_change: int) -> None:
        old_sampled = threading.Event()
        release = threading.Event()
        old_result = []
        sampled = []
        collect = adapt_hooks.collect_cli_fingerprint
        hflow_home = self.hflow_home / str(mtime_change)

        def check():
            return adapt_hooks.run_post_task_check("codex", hflow_home=hflow_home, env=self.env)

        def pause_first_sample(cli, **kwargs):
            snapshot = collect(cli, **kwargs)
            sampled.append(snapshot)
            if not old_sampled.is_set():
                old_sampled.set()
                release.wait(2)
            return snapshot

        first_mtime = 1_700_000_000_000_000_000
        self._write_codex([{"slug": "gpt-example-old"}])
        os.utime(self.codex_cache, ns=(first_mtime, first_mtime))
        worker = threading.Thread(target=lambda: old_result.append(check()), daemon=True)
        directory = adapt_hooks.adapt_dir(hflow_home)
        self.assertFalse(directory.exists())
        with patch.object(adapt_hooks, "collect_cli_fingerprint", side_effect=pause_first_sample):
            worker.start()
            try:
                self.assertTrue(old_sampled.wait(1))
                self._write_codex([{"slug": "gpt-example-new"}])
                latest_mtime = first_mtime + mtime_change
                os.utime(self.codex_cache, ns=(latest_mtime, latest_mtime))
                newest = check()
                saved = (directory / "fingerprints.json").read_bytes()
            finally:
                release.set()
                worker.join(timeout=2)

        self.assertFalse(worker.is_alive())
        self.assertEqual(len(old_result), 1)
        self.assertTrue(old_result[0]["stale_skipped"])
        self.assertFalse(old_result[0]["changed"])
        self.assertEqual(old_result[0]["events"], [])
        self.assertEqual((directory / "fingerprints.json").read_bytes(), saved)
        self.assertEqual([event["model_id"] for event in adapt_hooks.list_adapt_events(hflow_home=hflow_home)], [
            "gpt-example-new",
        ])
        persisted = json.loads(saved)["snapshots"][newest["scope_id"]]
        self.assertEqual(persisted["fingerprint"], newest["fingerprint"])
        self.assertEqual(persisted["source_mtime_ns"], latest_mtime)
        self.assertEqual(sampled[0]["source_mtime_ns"], first_mtime)
        self.assertLess(sampled[0]["sampled_at_ns"], persisted["sampled_at_ns"])

    def test_drift_marks_candidates_and_requires_consecutive_absence_for_removal(self) -> None:
        alpha, beta = {"slug": "gpt-example-a"}, {"slug": "gpt-example-b"}
        self._write_codex([alpha])
        self._check_codex()
        self._write_codex([alpha, beta])
        added = self._check_codex()
        self.assertTrue(added["changed"])
        self.assertEqual([
            (event["model_id"], event["status"]) for event in added["events"] if event["kind"] == "model_added"
        ], [(beta["slug"], "candidate")])

        self.assertEqual(self._check_codex()["events"], [])
        self._write_codex([alpha])
        self.assertNotIn("model_removed", {event["kind"] for event in self._check_codex()["events"]})
        self._write_codex([alpha, beta])
        self.assertNotIn("model_removed", {event["kind"] for event in self._check_codex()["events"]})
        self._write_codex([alpha])
        self.assertNotIn("model_removed", {event["kind"] for event in self._check_codex()["events"]})
        deleted = self._check_codex()
        self.assertEqual([
            (event["model_id"], event["reason"]) for event in deleted["events"] if event["kind"] == "model_removed"
        ], [(beta["slug"], "consecutive_absence")])
        self.assertEqual(self._check_codex()["events"], [])

    def test_effective_retirement_date_allows_immediate_confirmation(self) -> None:
        survivor = {"slug": "gpt-example-a"}
        retired = {"slug": "gpt-example-b", "retirement_at": "2000-01-01T00:00:00Z"}
        self._write_codex([survivor, retired])
        self._check_codex()
        self._write_codex([survivor])
        self.assertEqual([
            (event["model_id"], event["reason"])
            for event in self._check_codex()["events"] if event["kind"] == "model_removed"
        ], [(retired["slug"], "retirement_at")])

    def test_unconfirmed_check_keeps_pending_absence_and_trusted_snapshot(self) -> None:
        survivor = {"slug": "gpt-example-a"}
        missing = {"slug": "gpt-example-b"}
        self._write_codex([survivor, missing])
        self._check_codex()
        self._write_codex([survivor])
        self.assertNotIn("model_removed", {event["kind"] for event in self._check_codex()["events"]})
        state = adapt_hooks.adapt_dir(self.hflow_home) / "fingerprints.json"
        trusted = state.read_bytes()
        self.codex_cache.unlink()
        self.assertEqual(self._check_codex()["events"], [])
        self.assertEqual(state.read_bytes(), trusted)
        self._write_codex([survivor])
        self.assertEqual([
            event["model_id"] for event in self._check_codex()["events"] if event["kind"] == "model_removed"
        ], [missing["slug"]])

    def test_event_append_failure_replays_the_saved_batch_once(self) -> None:
        self._write_codex([{"slug": "gpt-example-a"}])
        directory = adapt_hooks.adapt_dir(self.hflow_home)
        events = directory / "events.jsonl"
        events.mkdir(parents=True)
        with self.assertRaises(OSError):
            self._check_codex()
        events.rmdir()

        self._check_codex()
        self.assertEqual(self._check_codex()["events"], [])
        saved = adapt_hooks.list_adapt_events(hflow_home=self.hflow_home)
        self.assertEqual([(event["kind"], event["model_id"]) for event in saved], [
            ("model_added", "gpt-example-a"),
        ])

    def test_consecutive_absences_are_scoped_to_the_same_cache_home(self) -> None:
        alpha, beta = {"slug": "gpt-example-a"}, {"slug": "gpt-example-b"}
        other_cache = self.home / "codex-other" / "models_cache.json"
        other_cache.parent.mkdir()
        other_env = {**self.env, "CODEX_HOME": str(other_cache.parent)}

        def check_other(models):
            other_cache.write_text(json.dumps({"models": models}), encoding="utf-8")
            return adapt_hooks.run_post_task_check("codex", env=other_env, hflow_home=self.hflow_home)

        self._write_codex([alpha, beta])
        original = self._check_codex()
        other = check_other([alpha, beta])
        self.assertNotEqual(original["scope_id"], other["scope_id"])
        self._write_codex([alpha])
        self.assertNotIn("model_removed", {event["kind"] for event in self._check_codex()["events"]})
        self.assertNotIn("model_removed", {event["kind"] for event in check_other([alpha])["events"]})
        self.assertIn("model_removed", {event["kind"] for event in self._check_codex()["events"]})

    def test_observations_persist_new_redacted_drift_once(self) -> None:
        path = "/Users/" + "fixture-user/work/cli.json"
        token = "sk" + "-1234567890abcdefghij"
        detail = f"Deprecated: --fixture-flag, details at {path}, token {token}"
        obs_one = adapt_observer.ObservationEvent(
            cli="codex", attempt_id="attempt-one", signal_kind="flag_deprecation", source="stderr", detail=detail,
        )
        # Same attempt deduplicates duplicate observations both within one call and across retries.
        first = self._check_codex(attempt_id="attempt-one", observations=[obs_one, obs_one])
        self.assertEqual(len(first["events"]), 1)
        self.assertEqual(first["events"][0]["attempt_id"], "attempt-one")
        repeat_same_attempt = self._check_codex(attempt_id="attempt-one", observations=[obs_one])
        self.assertEqual(len(repeat_same_attempt["events"]), 0)
        # Distinct attempt receives its own attributed drift event instead of being dropped.
        obs_two = adapt_observer.ObservationEvent(
            cli="codex", attempt_id="attempt-two", signal_kind="flag_deprecation", source="stderr", detail=detail,
        )
        second = self._check_codex(attempt_id="attempt-two", observations=[obs_two])
        self.assertEqual(len(second["events"]), 1)
        self.assertEqual(second["events"][0]["attempt_id"], "attempt-two")

        adapt = adapt_hooks.adapt_dir(self.hflow_home)
        events = adapt_hooks.list_adapt_events(hflow_home=self.hflow_home, cli="codex", limit=5)
        self.assertEqual([event["attempt_id"] for event in events], ["attempt-one", "attempt-two"])
        self.assertEqual([event["kind"] for event in events], ["flag_deprecation", "flag_deprecation"])
        self.assertEqual(adapt_hooks.list_adapt_events(hflow_home=self.hflow_home, cli="grok"), [])
        for path_to_check in (adapt / "events.jsonl", adapt / "fingerprints.json"):
            if path_to_check.exists():
                persisted = path_to_check.read_text(encoding="utf-8")
                self.assertNotIn(path, persisted)
                self.assertNotIn(token, persisted)

    def test_legacy_pending_run_handoff_is_consumed_after_confirmation(self) -> None:
        scope = adapt_hooks.collect_cli_fingerprint("codex", env=self.env)["scope_id"]
        directory = adapt_hooks.adapt_dir(self.hflow_home)
        directory.mkdir(parents=True)
        pending = directory / "pending.json"
        pending.write_text(json.dumps({
            scope: {"cli": "codex", "run_id": "run-legacy", "token": "legacy-token"},
        }), encoding="utf-8")

        self.assertEqual(self._check_codex()["status"], "snapshot_unconfirmed")
        self.assertTrue(pending.is_file())
        self._write_codex([{"slug": "gpt-example-legacy"}])
        resumed = self._check_codex(run_id="run-current")
        self.assertEqual([(row["kind"], row["run_id"], row["attempt_id"]) for row in resumed["events"]], [
            ("model_added", "run-legacy", ""),
        ])
        self.assertFalse(pending.exists())

    def test_screen_prose_is_ignored_and_native_screen_clues_do_not_persist(self) -> None:
        observer = adapt_observer.InFlightObserver()
        context = {"cli": "grok", "attempt_id": "attempt-screen"}
        prose = (
            "Grok Build can be integrated into this workflow.\n"
            "Welcome to Grok Build\n"
            "Unexpected argument handling belongs in the design.\n"
            "```text\nTip: Cursor CLI is now Grok Build\n```"
        )
        self.assertEqual(observer.observe_text_chunk(prose, source="screen", **context), [])

        def check():
            return adapt_hooks.run_post_task_check(
                **context, hflow_home=self.hflow_home, env=self.env, observations=observer.drain(),
            )

        self.assertEqual(check()["events"], [])
        directory = adapt_hooks.adapt_dir(self.hflow_home)
        self.assertFalse(directory.exists())

        banner = "Tip: Cursor CLI is now Grok Build"
        native_error = "error: unexpected argument '--old-model' found"
        screen = observer.observe_text_chunk(f"{banner}\n{native_error}", source="screen", **context)
        self.assertEqual({event.signal_kind for event in screen}, {"dialect_banner", "schema_change"})
        result = check()
        self.assertEqual(result["events"], [])
        self.assertEqual({(clue["kind"], clue["status"]) for clue in result["ephemeral_clues"]}, {
            ("dialect_banner", "ephemeral_clue"), ("schema_change", "ephemeral_clue"),
        })
        self.assertFalse(directory.exists())

        observer.observe_text_chunk(native_error, source="stderr", **context)
        observer.observe_jsonl_line(json.dumps({"type": "error", "code": "model_not_found"}), **context)
        check()
        self.assertEqual({
            (event["kind"], event["source"]) for event in adapt_hooks.list_adapt_events(hflow_home=self.hflow_home)
        }, {("schema_change", "stderr"), ("model_missing", "jsonl")})

    def test_separate_client_and_provider_model_observations_report_one_mismatch(self) -> None:
        cli = "claude"
        attempt_id = "attempt-model"
        observer = adapt_observer.InFlightObserver()
        for record in (
            {"type": "system", "subtype": "init", "model": "claude-example-a"},
            {"type": "assistant", "message": {"model": "claude-example-b", "content": "ignored"}},
        ):
            observer.observe_jsonl_line(json.dumps(record), cli=cli, attempt_id=attempt_id)
        result = adapt_hooks.run_post_task_check(
            cli, attempt_id=attempt_id, observations=observer.drain(attempt_id=attempt_id),
            hflow_home=self.hflow_home, env=self.env,
        )
        self.assertEqual([
            (event["client_reported_model"], event["provider_reported_model"])
            for event in result["events"] if event["kind"] == "model_served"
        ], [("claude-example-a", "claude-example-b")])

    def test_executor_caps_round_trip_and_replace(self) -> None:
        self.assertEqual(adapt_hooks.load_executor_caps(self.hflow_home), {})
        first = {"codex": {"flags": ["--model", "--json"]}}
        adapt_hooks.save_executor_caps(first, hflow_home=self.hflow_home)
        self.assertEqual(adapt_hooks.load_executor_caps(self.hflow_home), first)
        replacement = {"grok": {"flags": ["--model"]}}
        adapt_hooks.save_executor_caps(replacement, hflow_home=self.hflow_home)
        self.assertEqual(adapt_hooks.load_executor_caps(self.hflow_home), replacement)
        caps_path = adapt_hooks.adapt_dir(self.hflow_home) / "caps.json"
        self.assertEqual(json.loads(caps_path.read_text(encoding="utf-8")), replacement)

    def test_omp_watermark_observes_wal_and_ignores_unprojected_values(self) -> None:
        db = self.home / ".omp" / "agent" / "models.db"
        db.parent.mkdir(parents=True)
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
            conn.execute("CREATE TABLE model_cache (provider_id TEXT, authoritative INTEGER, models_hash TEXT, timestamp INTEGER)")
            empty = adapt_hooks.run_post_task_check("omp", hflow_home=self.hflow_home, env=self.env)
            self.assertEqual(empty["status"], "snapshot_unconfirmed")
            self.assertFalse(adapt_hooks.adapt_dir(self.hflow_home).exists())
            conn.executemany("INSERT INTO model_cache VALUES (?, ?, ?, ?)", [
                ("openrouter", 1, "hash-a", 1), ("huggingface", 1, "hash-b", 2),
            ])
            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            db_before = db.read_bytes()
            original = adapt_hooks.collect_cli_fingerprint("omp", env=self.env)
            self.assertNotEqual(original["status"], "snapshot_unconfirmed")
            conn.execute("UPDATE model_cache SET timestamp = 99")
            conn.commit()
            self.assertGreater(db.with_suffix(".db-wal").stat().st_size, 0)
            self.assertEqual(adapt_hooks.collect_cli_fingerprint("omp", env=self.env)["fingerprint"], original["fingerprint"])
            conn.execute("UPDATE model_cache SET models_hash = 'hash-c' WHERE provider_id = 'openrouter'")
            conn.commit()
            self.assertEqual(db.read_bytes(), db_before)
            projected = adapt_hooks.collect_cli_fingerprint("omp", env=self.env)
            self.assertNotEqual(projected["status"], "snapshot_unconfirmed")
            self.assertNotEqual(projected["fingerprint"], original["fingerprint"])
            self.assertEqual(db.read_bytes(), db_before)
            conn.execute("UPDATE model_cache SET authoritative = 0")
            conn.commit()
            self.assertEqual(adapt_hooks.collect_cli_fingerprint("omp", env=self.env)["status"], "snapshot_unconfirmed")

    def test_omp_reads_detached_wal_without_creating_host_sidecars(self) -> None:
        db = self.home / ".omp" / "agent" / "models.db"
        db.parent.mkdir(parents=True)
        source = self.home / "fixture-source.sqlite"
        with closing(sqlite3.connect(source)) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("CREATE TABLE model_cache (provider_id TEXT, authoritative INTEGER, models_hash TEXT)")
            conn.execute("INSERT INTO model_cache VALUES ('openrouter', 1, 'hash-a')")
            conn.commit()
            shutil.copyfile(source, db)
            wal = db.with_suffix(".db-wal")
            shutil.copyfile(source.with_suffix(".sqlite-wal"), wal)

        original = {path.name: path.read_bytes() for path in (db, wal)}
        snapshot = adapt_hooks.collect_cli_fingerprint("omp", env=self.env)
        self.assertNotEqual(snapshot["status"], "snapshot_unconfirmed")
        self.assertRegex(snapshot["fingerprint"], r"^[0-9a-f]{64}$")
        self.assertEqual({path.name: path.read_bytes() for path in db.parent.iterdir()}, original)

    def test_omp_yml_custom_models_skip_unauthoritative_db_rows(self) -> None:
        agent = self.home / ".omp" / "agent"
        agent.mkdir(parents=True)
        db = agent / "models.db"
        with closing(sqlite3.connect(db)) as conn:
            conn.execute(
                "CREATE TABLE model_cache (provider_id TEXT, authoritative INTEGER, models_hash TEXT, timestamp INTEGER)"
            )
            conn.executemany("INSERT INTO model_cache VALUES (?, ?, ?, ?)", [
                ("ollama", 0, "builtin-hash", 1),
                ("huggingface", 1, "", 2),
                ("openrouter", 1, "hash-live", 3),
            ])
            conn.commit()
        models_yml = "\n".join([
            "providers:",
            "  openrouter:",
            "    apiKey: fixture-private-value",
            "    baseUrl: https://example.test/v1",
            "    models:",
            "      - id: example-a",
            "        name: Example A",
            "        contextWindow: 128000",
            "        reasoning: true",
            "        thinkingLevelMap:",
            "          low: low",
            "          high: high",
            "          off: null",
            "      - id: openrouter/example-b",
            "        contextWindow: 8192",
            "  huggingface:",
            "    models:",
            "      - id: example-c",
            "        thinking:",
            "          - medium",
            "",
        ])
        (agent / "models.yml").write_text(models_yml, encoding="utf-8")
        (agent / "config.yml").write_text(
            "modelRoles:\n  default: openrouter/example-a # selected\n",
            encoding="utf-8",
        )
        original = adapt_hooks.collect_cli_fingerprint("omp", env=self.env)
        self.assertNotEqual(original["status"], "snapshot_unconfirmed")
        self.assertFalse(original["complete"])
        expected = [
            {
                "model_id": "openrouter/example-a", "context_tokens": 128000,
                "supported_efforts": ["high", "low"],
            },
            {"model_id": "openrouter/example-b", "context_tokens": 8192},
            {"model_id": "huggingface/example-c", "supported_efforts": ["medium"]},
        ]
        self.assertEqual(original["entries"], adapt_hooks._canonical_entries(expected))
        self.assertEqual(original["fingerprint"], adapt_hooks._digest({
            "models": original["entries"],
            "watermarks": [{
                "provider_id": "openrouter", "authoritative": True, "models_hash": "hash-live",
            }],
            "default_model": "openrouter/example-a",
        }))
        rendered = json.dumps(original)
        self.assertNotIn("fixture-private-value", rendered)
        self.assertNotIn("example.test", rendered)
        self.assertNotIn("builtin-hash", rendered)

        with closing(sqlite3.connect(db)) as conn:
            conn.execute("UPDATE model_cache SET timestamp = 99")
            conn.commit()
        self.assertEqual(adapt_hooks.collect_cli_fingerprint("omp", env=self.env)["fingerprint"], original["fingerprint"])
        first = adapt_hooks.run_post_task_check("omp", hflow_home=self.hflow_home, env=self.env)
        self.assertTrue(first["changed"])

        (agent / "models.yml").write_text(
            models_yml + "      - id: example-d\n        contextWindow: 4096\n",
            encoding="utf-8",
        )
        added = adapt_hooks.run_post_task_check("omp", hflow_home=self.hflow_home, env=self.env)
        self.assertTrue(added["changed"])
        self.assertIn(
            ("model_added", "huggingface/example-d"),
            [(event["kind"], event["model_id"]) for event in added["events"]],
        )
        persisted = json.dumps(adapt_hooks.list_adapt_events(hflow_home=self.hflow_home))
        self.assertNotIn("fixture-private-value", persisted)
        self.assertNotIn("example.test", persisted)

    def test_omp_home_overrides_select_agent_dir(self) -> None:
        ignored = self.home / ".omp" / "agent"
        ignored.mkdir(parents=True)
        (ignored / "models.yml").write_text(
            "providers:\n  openrouter:\n    models:\n      - id: example-ignored\n",
            encoding="utf-8",
        )
        omp_home = self.home / "omp-home"
        agent = omp_home / "agent"
        agent.mkdir(parents=True)
        (agent / "config.yml").write_text(
            "modelRoles:\n  default: huggingface/example-home\n",
            encoding="utf-8",
        )
        env = {**self.env, "OMP_HOME": str(omp_home)}
        via_home = adapt_hooks.collect_cli_fingerprint("omp", env=env)
        self.assertEqual(via_home["entries"], adapt_hooks._canonical_entries([
            {"model_id": "huggingface/example-home"},
        ]))
        coding = self.home / "coding-agent"
        coding.mkdir()
        (coding / "models.json").write_text(json.dumps({
            "providers": {"openrouter": {"apiKey": "fixture-private-value", "models": [
                {"id": "example-coding", "contextWindow": 1024},
            ]}},
        }), encoding="utf-8")
        via_coding = adapt_hooks.collect_cli_fingerprint("omp", env={**env, "OMP_CODING_AGENT_DIR": str(coding)})
        self.assertEqual(via_coding["entries"], adapt_hooks._canonical_entries([
            {"model_id": "openrouter/example-coding", "context_tokens": 1024},
        ]))
        self.assertNotIn("fixture-private-value", json.dumps(via_coding))
        self.assertNotEqual(via_coding["scope_id"], via_home["scope_id"])
        self.assertNotIn("example-ignored", json.dumps(via_coding))

    def test_grok_dict_cache_projects_info_efforts_and_hidden(self) -> None:
        directory = self.home / "grok-dict"
        directory.mkdir()
        cache = directory / "models_cache.json"
        payload = {
            "models": {
                "grok-example": {"info": {
                    "context_window": 256000,
                    "reasoning_efforts": [{"id": "high"}, {"id": "low"}],
                    "hidden": False,
                }},
                "grok-secret": {"info": {
                    "id": "grok-secret", "hidden": True, "credentials": "fixture-private-value",
                }},
            },
            "identity": "fixture-account",
        }
        cache.write_text(json.dumps(payload), encoding="utf-8")
        result = adapt_hooks.collect_cli_fingerprint("grok", env={**self.env, "GROK_HOME": str(directory)})
        self.assertNotEqual(result["status"], "snapshot_unconfirmed")
        self.assertEqual(result["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {
                "model_id": "grok-example", "context_tokens": 256000,
                "supported_efforts": ["high", "low"],
            },
            {"model_id": "grok-secret", "visibility": "hide"},
        ]))
        rendered = json.dumps(result)
        self.assertNotIn("fixture-private-value", rendered)
        self.assertNotIn("fixture-account", rendered)

    def test_cursor_model_id_and_selection_history_drop_placeholders(self) -> None:
        directory = self.home / "cursor-real"
        directory.mkdir()
        cache = directory / "cli-config.json"
        payload = {
            "selectedModel": {"modelId": "openrouter/model-a"},
            "model": {"displayModelId": "huggingface/model-b"},
            "modelSelectionHistory": [
                "auto", "huggingface/model-c", {"modelId": "openrouter/model-d"}, "default",
            ],
            "credentials": "fixture-private-value",
        }
        cache.write_text(json.dumps(payload), encoding="utf-8")
        result = adapt_hooks.collect_cli_fingerprint(
            "cursor-agent", env={**self.env, "CURSOR_CONFIG_DIR": str(directory)},
        )
        self.assertNotEqual(result["status"], "snapshot_unconfirmed")
        self.assertEqual(result["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {"model_id": model} for model in (
                "openrouter/model-a", "huggingface/model-b", "huggingface/model-c", "openrouter/model-d",
            )
        ]))
        self.assertNotIn("fixture-private-value", json.dumps(result))
        self.assertNotIn('"auto"', json.dumps(result["entries"]))

    def test_agy_settings_model_is_fingerprinted(self) -> None:
        directory = self.home / ".gemini" / "antigravity-cli"
        directory.mkdir(parents=True)
        (directory / "settings.json").write_text(json.dumps({
            "model": "gemini-example-xhigh", "apiKey": "fixture-private-value",
        }), encoding="utf-8")
        result = adapt_hooks.collect_cli_fingerprint("agy", env=self.env)
        self.assertNotEqual(result["status"], "snapshot_unconfirmed")
        self.assertFalse(result["complete"])
        self.assertEqual(result["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {"model_id": "gemini-example-xhigh"},
        ]))
        self.assertNotIn("fixture-private-value", json.dumps(result))
        (directory / "settings.json").write_text(json.dumps({"model": "Gemini Example (High)"}), encoding="utf-8")
        labeled = adapt_hooks.collect_cli_fingerprint("agy", env=self.env)
        self.assertEqual(labeled["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {"model_id": "Gemini-Example-High"},
        ]))

    def test_omp_same_indent_model_list(self) -> None:
        agent = self.home / ".omp" / "agent"
        agent.mkdir(parents=True)
        (agent / "models.yml").write_text(
            "providers:\n"
            "  openrouter:\n"
            "    apiKey: fixture-private-value\n"
            "    models:\n"
            "    - id: example-same\n"
            "      contextWindow: 2048\n"
            "  huggingface:\n"
            "    models:\n"
            "    - id: example-next\n",
            encoding="utf-8",
        )
        result = adapt_hooks.collect_cli_fingerprint("omp", env=self.env)
        self.assertEqual(result["entries"], adapt_hooks._canonical_entries([
            {"model_id": "openrouter/example-same", "context_tokens": 2048},
            {"model_id": "huggingface/example-next"},
        ]))
        self.assertNotIn("fixture-private-value", json.dumps(result))

    def test_claude_metadata_tail_keeps_settings_and_stats(self) -> None:
        directory = self.home / "claude-meta"
        projects = directory / "projects" / "fixture"
        projects.mkdir(parents=True)
        (directory / "settings.json").write_text(json.dumps({
            "model": "claude-example-a", "env": {"ANTHROPIC_API_KEY": "fixture-private-value"},
        }), encoding="utf-8")
        (directory / "stats-cache.json").write_text(json.dumps({
            "modelUsage": {"huggingface/model-b": {"inputTokens": 4}},
        }), encoding="utf-8")
        session = projects / "latest.jsonl"
        session.write_text("\n".join([
            json.dumps({"type": "api-request", "id": "req-example"}),
            json.dumps({"type": "cost-state", "cost": 0}),
            json.dumps({"type": "last-prompt", "prompt": "fixture-prose"}),
            "",
        ]), encoding="utf-8")
        env = {**self.env, "CLAUDE_CONFIG_DIR": str(directory)}
        result = adapt_hooks.collect_cli_fingerprint("claude", env=env)
        self.assertNotEqual(result["status"], "snapshot_unconfirmed")
        self.assertEqual(result["fingerprint"], adapt_hooks.compute_semantic_fingerprint([
            {"model_id": "claude-example-a"}, {"model_id": "huggingface/model-b"},
        ]))
        rendered = json.dumps(result)
        self.assertNotIn("fixture-private-value", rendered)
        self.assertNotIn("fixture-prose", rendered)
        session.write_text("\n", encoding="utf-8")
        self.assertEqual(adapt_hooks.collect_cli_fingerprint("claude", env=env)["status"], "snapshot_unconfirmed")


class AdaptSchedulingTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.hflow_home = Path(tmp.name)

    def test_task_check_returns_in_milliseconds_and_deduplicates_in_flight(self) -> None:
        started = threading.Event()
        other_started = threading.Event()
        release = threading.Event()
        workers = []
        calls = []
        attempt_id = uuid4().hex
        other_attempt_id = uuid4().hex
        observations = [adapt_observer.ObservationEvent(cli="codex", scope_id="fixture-scope")]

        def runner(cli, **kwargs):
            workers.append(threading.current_thread())
            calls.append((cli, kwargs["attempt_id"]))
            (started if kwargs["attempt_id"] == attempt_id else other_started).set()
            release.wait(2)
            return {}

        options = {"hflow_home": self.hflow_home, "runner_fn": runner}
        try:
            before = time.monotonic()
            self.assertTrue(adapt_hooks.schedule_post_task_check(
                "codex", attempt_id=attempt_id, observations=observations, **options,
            ))
            self.assertLess(time.monotonic() - before, 0.25)
            self.assertTrue(started.wait(1))
            self.assertTrue(workers[0].daemon)
            before = time.monotonic()
            self.assertFalse(adapt_hooks.schedule_post_task_check(
                "codex", attempt_id=attempt_id, observations=observations, **options,
            ))
            self.assertLess(time.monotonic() - before, 0.25)
            self.assertEqual(calls, [("codex", attempt_id)])
            self.assertTrue(adapt_hooks.schedule_post_task_check("grok", attempt_id=other_attempt_id, **options))
            self.assertTrue(other_started.wait(1))
            self.assertFalse(adapt_hooks.schedule_post_task_check("grok", attempt_id=other_attempt_id, **options))
            self.assertEqual(calls, [("codex", attempt_id), ("grok", other_attempt_id)])
        finally:
            release.set()
            for worker in workers:
                if worker is not threading.current_thread():
                    worker.join(timeout=2)

    def test_task_checks_persist_strong_observations_from_both_attempts_in_one_scope(self) -> None:
        first_started = threading.Event()
        second_started = threading.Event()
        release = threading.Event()
        workers = []
        env = {"CODEX_HOME": str(self.hflow_home / "missing-codex")}
        scope = adapt_hooks.collect_cli_fingerprint("codex", env=env)["scope_id"]
        observer = adapt_observer.InFlightObserver()
        first = observer.observe_text_chunk(
            "Warning: --old-model is deprecated", cli="codex", source="stderr", slot="mid",
            run_id="run-retries", attempt_id="att-1", scope_id=scope,
        )
        second = observer.observe_jsonl_line(
            '{"type": "error", "code": "model_not_found"}', cli="codex", slot="mid",
            run_id="run-retries", attempt_id="att-2", scope_id=scope,
        )

        def runner(cli, **kwargs):
            workers.append(threading.current_thread())
            if kwargs["attempt_id"] == "att-1":
                first_started.set()
                release.wait(2)
            else:
                second_started.set()
            return adapt_hooks.run_post_task_check(cli, **kwargs)

        options = {
            "slot": "mid", "run_id": "run-retries", "hflow_home": self.hflow_home,
            "env": env, "runner_fn": runner,
        }
        try:
            self.assertTrue(adapt_hooks.schedule_post_task_check(
                "codex", attempt_id="att-1", observations=first, **options,
            ))
            self.assertTrue(first_started.wait(1))
            self.assertTrue(adapt_hooks.schedule_post_task_check(
                "codex", attempt_id="att-2", observations=second, **options,
            ))
            self.assertFalse(second_started.wait(0.1))
        finally:
            release.set()
            for worker in workers:
                worker.join(timeout=2)

        events = adapt_hooks.list_adapt_events(hflow_home=self.hflow_home, cli="codex")
        self.assertEqual([(row["kind"], row["run_id"], row["attempt_id"], row["slot"]) for row in events], [
            ("flag_deprecation", "run-retries", "att-1", "mid"),
            ("model_missing", "run-retries", "att-2", "mid"),
        ])

    def test_post_run_check_is_asynchronous_and_dispatches_each_cli_once(self) -> None:
        started = threading.Event()
        dispatched = threading.Event()
        release = threading.Event()
        workers = []
        calls = []
        run_id = uuid4().hex

        def runner(cli, **kwargs):
            workers.append(threading.current_thread())
            calls.append((cli, kwargs["run_id"]))
            started.set()
            if len(calls) == 2:
                dispatched.set()
            release.wait(2)
            return {}

        try:
            before = time.monotonic()
            self.assertTrue(adapt_hooks.schedule_post_run_check(
                run_id, clis=("codex", "grok", "codex"), hflow_home=self.hflow_home, runner_fn=runner,
            ))
            self.assertLess(time.monotonic() - before, 0.25)
            self.assertTrue(started.wait(1))
            self.assertFalse(adapt_hooks.schedule_post_run_check(
                run_id, clis=("codex",), hflow_home=self.hflow_home, runner_fn=runner,
            ))
        finally:
            release.set()
            for worker in set(workers):
                if worker is not threading.current_thread():
                    worker.join(timeout=2)
        self.assertTrue(dispatched.wait(1))
        self.assertCountEqual(calls, [("codex", run_id), ("grok", run_id)])

    def test_task_and_run_checks_serialize_cli_aliases_at_the_same_location(self) -> None:
        task_started = threading.Event()
        release_task = threading.Event()
        run_started = threading.Event()
        calls = []
        workers = []

        def task_runner(*args, **kwargs):
            workers.append(threading.current_thread())
            calls.append("task_started")
            task_started.set()
            release_task.wait(2)
            calls.append("task_finished")
            return {}

        def run_runner(*args, **kwargs):
            workers.append(threading.current_thread())
            calls.append("run_started")
            run_started.set()
            return {}

        child = self.hflow_home / "nested"
        child.mkdir()
        self.assertTrue(adapt_hooks.schedule_post_task_check(
            "grok-cli", attempt_id="attempt-serialized", hflow_home=self.hflow_home, runner_fn=task_runner,
        ))
        try:
            self.assertTrue(task_started.wait(1))
            adapt_hooks.schedule_post_run_check(
                "run-serialized", clis=("grok",), hflow_home=child / "..", runner_fn=run_runner,
            )
            self.assertFalse(run_started.wait(0.1))
        finally:
            release_task.set()
            for worker in set(workers):
                worker.join(timeout=2)
        self.assertTrue(run_started.wait(1))
        self.assertEqual(calls, ["task_started", "task_finished", "run_started"])

    def test_atexit_hands_off_task_and_run_checks_only_for_live_homes_with_work(self) -> None:
        existing = self.hflow_home / "existing"
        adapt_hooks.adapt_dir(existing).mkdir(parents=True)
        for name in ("first", "run-only", "deleted", "empty", "idle"):
            (self.hflow_home / name).mkdir()
        codex_home = self.hflow_home / "codex"
        codex_home.mkdir()
        env = {"HOME": str(self.hflow_home), "CODEX_HOME": str(codex_home)}
        private_detail = "/Users/" + "fixture/private.json"
        script = dedent("""
            from contextlib import nullcontext
            from pathlib import Path
            import sys
            import threading

            from hflow import adapt_hooks, adapt_observer

            base = Path(sys.argv[1])
            release = threading.Event()
            started = {name: threading.Event() for name in ("existing", "first", "run-only", "deleted", "empty")}
            scope = adapt_hooks.collect_cli_fingerprint("codex")["scope_id"]

            def blocked_runner(cli, *, hflow_home, **kwargs):
                lock = (adapt_hooks._locked_adapt(adapt_hooks.adapt_dir(hflow_home))
                        if hflow_home.name == "existing" else nullcontext())
                with lock:
                    started[hflow_home.name].set()
                    release.wait()
                return {}

            def schedule_run(name):
                if not adapt_hooks.schedule_post_run_check(
                    f"run-{name}", clis=("codex",), hflow_home=base / name, runner_fn=blocked_runner,
                ):
                    raise RuntimeError(f"run check was rejected: {name}")

            def schedule_task(name, attempt="att-1", **evidence):
                context = {"run_id": f"run-{name}", "slot": f"slot-{name}", "attempt_id": attempt}
                evidence = evidence or {
                    "source": "stderr", "signal_kind": "flag_deprecation",
                    "detail": f"Warning: --old-{name} is deprecated at {sys.argv[2]}",
                }
                observations = [adapt_observer.ObservationEvent(
                    cli="codex", scope_id=scope, **context, **evidence,
                )]
                if not adapt_hooks.schedule_post_task_check(
                    "codex", hflow_home=base / name, runner_fn=blocked_runner,
                    observations=observations, **context,
                ):
                    raise RuntimeError(f"task check was rejected: {name}/{attempt}")

            schedule_run("existing")
            schedule_task("existing")
            schedule_task("first")
            schedule_task(
                "first", attempt="att-2", signal_kind="model_missing", source="jsonl",
                requested_model="gpt-example-unavailable",
            )
            schedule_run("first")
            schedule_run("run-only")
            schedule_task("deleted")
            if not adapt_hooks.schedule_post_task_check(
                "codex", hflow_home=base / "empty", attempt_id="att-empty", runner_fn=blocked_runner,
            ):
                raise RuntimeError("empty task check was rejected")
            for name, signal in started.items():
                if not signal.wait(2):
                    raise RuntimeError(f"check did not start: {name}")
            (base / "deleted").rmdir()
        """)
        child = subprocess.run(
            [sys.executable, "-c", script, str(self.hflow_home), private_detail],
            env={**os.environ, **env, "PYTHONPATH": str(Path(adapt_hooks.__file__).resolve().parents[1]),
                 "PYTHONDONTWRITEBYTECODE": "1"},
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertFalse((self.hflow_home / "deleted").exists())
        for name in ("empty", "idle"):
            self.assertFalse(adapt_hooks.adapt_dir(self.hflow_home / name).exists(), name)

        cases = {
            "existing": [("att-1", "flag_deprecation")],
            "first": [("att-1", "flag_deprecation"), ("att-2", "model_missing")],
            "run-only": [],
        }
        for name, task_signals in cases.items():
            with self.subTest(home=name, phase="unconfirmed"):
                home = self.hflow_home / name
                pending = adapt_hooks.adapt_dir(home) / "pending.json"
                handoff = pending.read_text(encoding="utf-8")
                self.assertNotIn(private_detail, handoff)
                rows = list(json.loads(handoff).values())
                self.assertEqual(len({row["scope_id"] for row in rows}), 1)
                expected = [("codex", f"run-{name}", "", "", ())]
                expected.extend(
                    ("codex", f"run-{name}", att, f"slot-{name}", (kind,)) for att, kind in task_signals
                )
                self.assertCountEqual([
                    (row["cli"], row["run_id"], row["attempt_id"], row["slot"],
                     tuple(event["signal_kind"] for event in row["observations"].values())) for row in rows
                ], expected)

                unconfirmed = adapt_hooks.run_post_task_check("codex", hflow_home=home, env=env)
                self.assertEqual(unconfirmed["status"], "snapshot_unconfirmed")
                recovered = adapt_hooks.list_adapt_events(hflow_home=home)
                self.assertCountEqual([
                    (row["kind"], row["run_id"], row["attempt_id"], row["slot"])
                    for row in recovered
                ], [(kind, f"run-{name}", att, f"slot-{name}") for att, kind in task_signals])
                for row in recovered:
                    if row["kind"] == "flag_deprecation":
                        self.assertEqual(row["flags"], [f"--old-{name}"])
                    else:
                        self.assertEqual(row["requested_model"], "gpt-example-unavailable")
                remaining = list(json.loads(pending.read_text(encoding="utf-8")).values())
                self.assertEqual([(row["run_id"], row["attempt_id"]) for row in remaining], [(f"run-{name}", "")])

        (codex_home / "models_cache.json").write_text(
            json.dumps({"models": [{"slug": "gpt-example-resumed"}]}), encoding="utf-8",
        )
        for name in cases:
            with self.subTest(home=name, phase="confirmed"):
                home = self.hflow_home / name
                resumed = adapt_hooks.run_post_task_check(
                    "codex", run_id="run-next", slot="slot-next", attempt_id="attempt-next",
                    observations=[adapt_observer.ObservationEvent(
                        cli="codex", source="stderr", signal_kind="flag_deprecation",
                        detail="Warning: --old is deprecated",
                    )],
                    hflow_home=home, env=env,
                )
                self.assertEqual([(row["kind"], row["run_id"], row["attempt_id"]) for row in resumed["events"]], [
                    ("model_added", f"run-{name}", ""),
                    ("flag_deprecation", "run-next", "attempt-next"),
                ])
                self.assertEqual(resumed["events"][0]["model_id"], "gpt-example-resumed")
                self.assertFalse((adapt_hooks.adapt_dir(home) / "pending.json").exists())

    def test_background_sampler_does_not_recreate_home_removed_during_sampling(self) -> None:
        codex_home = self.hflow_home / "codex"
        codex_home.mkdir()
        (codex_home / "models_cache.json").write_text(
            json.dumps({"models": [{"slug": "gpt-example"}]}), encoding="utf-8",
        )
        env = {"CODEX_HOME": str(codex_home)}
        sampled = threading.Event()
        release = threading.Event()
        workers = []
        collect = adapt_hooks.collect_cli_fingerprint

        def blocked_sample(cli, **kwargs):
            snapshot = collect(cli, **kwargs)
            workers.append(threading.current_thread())
            sampled.set()
            release.wait()
            return snapshot

        with patch.object(adapt_hooks, "collect_cli_fingerprint", side_effect=blocked_sample):
            try:
                with tempfile.TemporaryDirectory(dir=self.hflow_home) as temporary:
                    removed_home = Path(temporary)
                    self.assertTrue(adapt_hooks.schedule_post_run_check(
                        "run-cleanup", clis=("codex",), hflow_home=removed_home, env=env,
                    ))
                    self.assertTrue(sampled.wait(1))
                adapt_hooks.flush_pending_checks(timeout_secs=0)
                self.assertFalse(removed_home.exists())
            finally:
                release.set()
                for worker in workers:
                    worker.join(timeout=2)

        self.assertFalse(workers[0].is_alive())
        self.assertFalse(removed_home.exists())

    def test_completed_run_consumes_a_handoff_written_during_shutdown_wait(self) -> None:
        sample_written = threading.Event()
        release = threading.Event()
        workers = []
        codex_home = self.hflow_home / "codex"
        codex_home.mkdir()
        (codex_home / "models_cache.json").write_text(
            json.dumps({"models": [{"slug": "gpt-example"}]}), encoding="utf-8",
        )

        def runner(cli, **kwargs):
            workers.append(threading.current_thread())
            result = adapt_hooks.run_post_task_check(cli, **kwargs)
            sample_written.set()
            release.wait(2)
            return result

        self.assertTrue(adapt_hooks.schedule_post_run_check(
            "run-finishes", clis=("codex",), hflow_home=self.hflow_home,
            env={"CODEX_HOME": str(codex_home)}, runner_fn=runner,
        ))
        pending = adapt_hooks.adapt_dir(self.hflow_home) / "pending.json"
        try:
            self.assertTrue(sample_written.wait(1))
            adapt_hooks.flush_pending_checks(timeout_secs=0)
            self.assertIn("run-finishes", pending.read_text(encoding="utf-8"))
        finally:
            release.set()
            for worker in workers:
                worker.join(timeout=2)
        self.assertFalse(pending.exists())

    def test_executor_screen_json_line_does_not_masquerade_as_jsonl(self) -> None:
        from hflow.executor import HerdrFleetWorkerExecutor

        observer = adapt_observer.InFlightObserver()
        exe = HerdrFleetWorkerExecutor.__new__(HerdrFleetWorkerExecutor)
        handle = {"run_id": "run-scr", "task_id": "t1", "attempt_id": "att-1", "runner": "codex", "cli": "codex"}
        with patch.object(adapt_observer, "get_global_observer", return_value=observer):
            exe._observe_captured_output(
                handle,
                text='{"type": "error", "message": "model_not_found: fake-from-assistant-prose"}\n',
                source="screen",
            )
        drained = [e for e in observer.drain() if e.run_id == "run-scr"]
        self.assertTrue(all(e.source != "jsonl" for e in drained))
        res = adapt_hooks.run_post_task_check(
            "codex",
            run_id="run-scr",
            attempt_id="att-1",
            observations=drained,
            hflow_home=self.hflow_home,
            env={"CODEX_HOME": str(self.hflow_home / "missing-codex")},
        )
        self.assertEqual(res["events"], [])

    def test_executor_stdout_plain_text_is_screen_and_json_stays_jsonl(self) -> None:
        from hflow.executor import HerdrFleetWorkerExecutor

        observer = adapt_observer.InFlightObserver()
        exe = HerdrFleetWorkerExecutor.__new__(HerdrFleetWorkerExecutor)
        exe.spec = type("Spec", (), {"run_id": "run-out"})()
        handle = {
            "runner": "codex",
            "name": "shard-out",
            "identity": type("Identity", (), {"run_id": "run-out", "attempt_id": "att-stdout-screen"})(),
        }
        with patch.object(adapt_observer, "get_global_observer", return_value=observer):
            exe._observe_captured_output(
                handle,
                stdout=(
                    '{"type": "error", "code": "model_not_found"}\n'
                    "Tip: Cursor CLI is now Grok Build\n"
                ),
            )
        drained = [event for event in observer.drain() if event.run_id == "run-out"]
        self.assertTrue(any(event.source == "jsonl" and event.signal_kind == "model_missing" for event in drained))
        self.assertTrue(any(event.source == "screen" and event.signal_kind == "dialect_banner" for event in drained))
        self.assertFalse(any(event.source == "stdout" for event in drained))


if __name__ == "__main__":
    unittest.main()
