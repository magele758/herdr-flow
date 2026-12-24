import base64
from contextlib import redirect_stdout
import copy
import hashlib
import io
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
import wave
import zlib

import hflow
from hflow import contracts, notify_sound


ASSET_NAME = notify_sound.BUILTIN_SOUND_ASSETS["cow-mooing"]
SOURCE_ASSET = Path(notify_sound.__file__).resolve().parent / ASSET_NAME


def _sample_wav():
    stream = io.BytesIO()
    with wave.open(stream, "wb") as audio:
        audio.setparams((1, 1, 8000, 0, "NONE", "not compressed"))
        audio.writeframes(b"\x80\x81\x82\x81")
    return stream.getvalue()


class SoundAssetTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name).resolve()
        self.cache = self.home / "cache" / "sounds" / Path(ASSET_NAME).name
        self.wav = _sample_wav()
        self.encoded = base64.b64encode(zlib.compress(self.wav))
        self.manifest = {"assets": {ASSET_NAME: hashlib.sha256(self.wav).hexdigest()}}

    def resolve_bundle(self, encoded, manifest, *, home=None):
        # The single-file loader assigns a synthetic module origin.
        origin = self.home / "bundle:hflow.notify_sound"
        with patch.object(notify_sound, "__file__", str(origin)), patch.multiple(
            hflow,
            HFLOW_BUNDLED_ASSETS={ASSET_NAME: encoded},
            HFLOW_BUILD_MANIFEST=manifest,
            create=True,
        ):
            return notify_sound.resolve_sound_path(home=home)

    def test_resolves_source_asset_in_place(self):
        self.assertEqual(notify_sound.resolve_sound_path(home=self.home), SOURCE_ASSET)
        self.assertTrue(SOURCE_ASSET.is_file())
        self.assertFalse(self.cache.exists())

    def test_bundled_asset_materializes_and_reuses_verified_cache(self):
        self.assertEqual(self.resolve_bundle(self.encoded, self.manifest, home=self.home), self.cache)
        self.assertEqual(self.cache.read_bytes(), self.wav)

        os.utime(self.cache, (123, 123))
        original_mtime = self.cache.stat().st_mtime_ns
        path = self.resolve_bundle(self.encoded.decode("ascii"), self.manifest, home=self.home)
        self.assertEqual(path, self.cache)
        self.assertEqual(self.cache.stat().st_mtime_ns, original_mtime)

    def test_bundled_asset_replaces_wrong_size_and_same_size_wrong_digest(self):
        self.cache.parent.mkdir(parents=True)
        for invalid in (self.wav[:-1], b"X" + self.wav[1:]):
            with self.subTest(size=len(invalid)):
                self.cache.write_bytes(invalid)
                self.assertEqual(self.resolve_bundle(self.encoded, self.manifest, home=self.home), self.cache)
                self.assertEqual(self.cache.read_bytes(), self.wav)

    def test_bundled_asset_rejects_manifest_digest_mismatch_even_with_valid_cache(self):
        self.cache.parent.mkdir(parents=True)
        self.cache.write_bytes(self.wav)
        wrong_manifest = {"assets": {ASSET_NAME: "0" * 64}}
        self.assertIsNone(self.resolve_bundle(self.encoded, wrong_manifest, home=self.home))
        self.assertEqual(self.cache.read_bytes(), self.wav)

    def test_bundled_asset_without_digest_uses_default_home(self):
        with patch.object(contracts, "hflow_home", return_value=self.home):
            self.assertEqual(self.resolve_bundle(self.encoded, {"assets": {}}), self.cache)
        self.assertEqual(self.cache.read_bytes(), self.wav)

    def test_empty_or_corrupt_bundled_payload_is_rejected(self):
        for payload in (b"!", base64.b64encode(b"bad zlib"), base64.b64encode(zlib.compress(b""))):
            with self.subTest(payload=payload):
                self.assertIsNone(self.resolve_bundle(payload, {}, home=self.home))
                self.assertFalse(self.cache.exists())

    def test_custom_file_expands_user_and_never_falls_back_to_preset(self):
        audio = self.home / "cow's moo.wav"
        audio.write_bytes(self.wav)
        with patch.dict(os.environ, {"HOME": str(self.home), "USERPROFILE": str(self.home)}):
            self.assertEqual(notify_sound.resolve_sound_path(custom_file=f"~/{audio.name}"), audio)
        for invalid in (self.home, self.home / "missing.wav"):
            with self.subTest(path=invalid):
                self.assertIsNone(notify_sound.resolve_sound_path(custom_file=str(invalid)))
        self.assertIsNone(notify_sound.resolve_sound_path("unknown-preset"))


class SoundSuppressionTests(unittest.TestCase):
    def assert_suppressed(self, expected, **overrides):
        options = {"terminal_status": "completed", "origin": "closeout", "env": {}, "config": {}, **overrides}
        suppressed, reason = notify_sound.should_suppress_sound(**options)
        self.assertIs(suppressed, expected)
        self.assertIsInstance(reason, str)
        if expected:
            self.assertTrue(reason)

    def test_worker_selftest_and_ci_truthy_flags(self):
        for name in ("HFLOW_WORKER", "HFLOW_SELFTEST", "CI", "GITHUB_ACTIONS"):
            for value in ("1", "true", "YES", " on "):
                with self.subTest(name=name, value=value):
                    self.assert_suppressed(True, env={name: value})

    def test_falsey_flags_and_explicit_empty_env(self):
        self.assert_suppressed(False, env={
            "HFLOW_WORKER": "0", "HFLOW_SELFTEST": "false", "CI": "no", "GITHUB_ACTIONS": "off",
        })
        with patch.dict(os.environ, {"HFLOW_WORKER": "1"}):
            self.assert_suppressed(True, env=None)
            self.assert_suppressed(False, env={})

    def test_config_and_environment_can_disable_sound(self):
        disabled = {"sound": {"enabled": False}}
        self.assert_suppressed(True, config=disabled)
        self.assert_suppressed(False, config=disabled, env={"HFLOW_SOUND": "true"})
        for value in ("0", "false", "no", "off"):
            with self.subTest(value=value):
                self.assert_suppressed(True, env={"HFLOW_SOUND": value})

    def test_dry_run_flag_and_origin(self):
        self.assert_suppressed(True, dry_run=True)
        self.assert_suppressed(True, origin="dry_run")
        self.assert_suppressed(True, origin="dry_run", force=True)

    def test_eligible_statuses_and_failure_opt_in(self):
        on_failure = {"sound": {"on_failure": True}}
        # Default triggers are deliver (delivered) and closeout (completed) only.
        self.assert_suppressed(False, origin="deliver", terminal_status="delivered")
        self.assert_suppressed(True, origin="deliver", terminal_status="completed")
        self.assert_suppressed(True, origin="deliver", terminal_status="needs_human")
        self.assert_suppressed(True, origin="deliver", terminal_status="needs_fix")
        self.assert_suppressed(False, origin="closeout", terminal_status="COMPLETED")
        self.assert_suppressed(True, origin="closeout", terminal_status="awaiting_closeout")
        # Intermediate waves and audits are suppressed by default (run-9982e857983e regression).
        self.assert_suppressed(True, origin="run", formation="audit", terminal_status="completed")
        self.assert_suppressed(True, origin="run", formation="decompose", terminal_status="awaiting_closeout")
        self.assert_suppressed(True, origin="v1_batch", terminal_status="completed")
        # Opt-in via triggers enables them selectively.
        self.assert_suppressed(
            False, origin="run", formation="audit", terminal_status="completed",
            config={"sound": {"triggers": ["audit"]}},
        )
        self.assert_suppressed(
            True, origin="run", formation="decompose", terminal_status="awaiting_closeout",
            config={"sound": {"triggers": ["audit"]}},
        )
        for status in ("COMPLETED", "delivered", "awaiting_closeout"):
            with self.subTest(status=status):
                self.assert_suppressed(
                    False, origin="run", formation="decompose", terminal_status=status,
                    config={"sound": {"triggers": ["run"]}},
                )
        self.assert_suppressed(
            False, origin="v1_batch", terminal_status="completed",
            env={"HFLOW_SOUND_TRIGGERS": "v1_batch"},
        )
        self.assert_suppressed(
            True, origin="deliver", terminal_status="delivered",
            env={"HFLOW_SOUND_TRIGGERS": "none"},
        )
        # Manual cli_play bypasses triggers while respecting enabled/CI.
        self.assert_suppressed(
            False, origin="cli_play", trigger="manual", terminal_status="completed",
            config={"sound": {"triggers": []}},
        )
        self.assert_suppressed(
            True, origin="cli_play", trigger="manual", terminal_status="completed",
            env={"HFLOW_SOUND": "0"},
        )
        for status in ("failed", "ERROR", "aborted", "cancelled"):
            with self.subTest(status=status):
                self.assert_suppressed(True, origin="deliver", terminal_status=status)
                self.assert_suppressed(False, origin="deliver", terminal_status=status, config=on_failure)
        for status in ("", "running"):
            with self.subTest(status=status):
                self.assert_suppressed(True, origin="closeout", terminal_status=status, config=on_failure)

    def test_force_skips_regular_suppression(self):
        self.assert_suppressed(False, force=True, config={"sound": {"enabled": False}})
        self.assert_suppressed(False, force=True, env={"CI": "true", "HFLOW_SOUND": "0"})
        self.assert_suppressed(False, force=True, terminal_status="running")
        self.assert_suppressed(False, force=True, dry_run=True, origin="sound_test")


class PlaybackCommandTests(unittest.TestCase):
    audio_path = Path("audio") / "cow's moo.wav"

    def assert_powershell_command(self, command, escaped_path):
        self.assertEqual(command, ([
            "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
            f"(New-Object Media.SoundPlayer '{escaped_path}').PlaySync()",
        ], "powershell.exe"))

    def test_macos_uses_afplay_when_present(self):
        which = Mock(return_value="/usr/bin/afplay")
        command = notify_sound.build_playback_command(self.audio_path, platform_name="darwin", which_fn=which)
        self.assertEqual(command, (["afplay", str(self.audio_path)], "afplay"))
        which.assert_called_once_with("afplay")

    def test_linux_player_preference_and_fallbacks(self):
        players = ("paplay", "pw-play", "aplay")
        for index, expected in enumerate(players):
            with self.subTest(player=expected):
                which = Mock(side_effect={player: f"/bin/{player}" for player in players[index:]}.get)
                command = notify_sound.build_playback_command(
                    self.audio_path, platform_name="linux", is_wsl=False, which_fn=which,
                )
                self.assertEqual(command, ([expected, str(self.audio_path)], expected))
                self.assertEqual([call.args[0] for call in which.call_args_list], list(players[:index + 1]))

    def test_no_audio_player_and_unsupported_platform(self):
        for platform_name, is_wsl in (("darwin", False), ("linux", False), ("linux", True), ("win32", False)):
            with self.subTest(platform=platform_name, is_wsl=is_wsl):
                command = notify_sound.build_playback_command(
                    self.audio_path, platform_name=platform_name, is_wsl=is_wsl, which_fn=lambda _: None,
                )
                self.assertEqual(command, (None, "no_audio_player"))
        which = Mock(return_value="/bin/player")
        self.assertEqual(notify_sound.build_playback_command(
            self.audio_path, platform_name="freebsd", which_fn=which,
        ), (None, "unsupported_platform"))
        which.assert_not_called()

    def test_wsl_converts_path_and_escapes_apostrophe(self):
        result = subprocess.CompletedProcess([], 0, stdout="C:\\Audio\\cow's moo.wav\n")
        with patch.object(subprocess, "run", return_value=result) as run:
            command = notify_sound.build_playback_command(
                self.audio_path, platform_name="linux", is_wsl=True, which_fn=lambda name: name,
            )
        self.assert_powershell_command(command, "C:\\Audio\\cow''s moo.wav")
        self.assertEqual(run.call_args.args[0], ["wslpath", "-w", str(self.audio_path)])

    def test_wsl_detection_reads_linux_version(self):
        result = subprocess.CompletedProcess([], 0, stdout="C:/a.wav")
        for version in ("5.15.0-Microsoft", "6.6.0-WSL2"):
            with self.subTest(version=version), patch.object(
                Path, "read_text", return_value=version,
            ), patch.object(subprocess, "run", return_value=result):
                command = notify_sound.build_playback_command(
                    self.audio_path, platform_name="linux", which_fn=lambda name: name,
                )
                self.assert_powershell_command(command, "C:/a.wav")

    def test_wsl_falls_back_to_original_path_when_conversion_fails(self):
        with patch.object(subprocess, "run", side_effect=OSError("wslpath unavailable")):
            command = notify_sound.build_playback_command(
                self.audio_path, platform_name="linux", is_wsl=True, which_fn=lambda name: name,
            )
        self.assert_powershell_command(command, str(self.audio_path).replace("'", "''"))

    def test_windows_escapes_apostrophe_without_wslpath(self):
        audio_path = Path("C:/Audio/cow's moo’s.wav")
        with patch.object(subprocess, "run") as run:
            command = notify_sound.build_playback_command(
                audio_path, platform_name="win32", which_fn=lambda name: name,
            )
        run.assert_not_called()
        escaped = str(audio_path).replace("'", "''").replace("’", "’’")
        self.assert_powershell_command(command, escaped)


class CompletionSoundTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name).resolve()
        self.audio_path = self.home / "configured.wav"
        self.audio_path.write_bytes(_sample_wav())
        self.config = {"sound": {"custom_file": str(self.audio_path)}}
        self.popen = Mock()
        self.options = {
            "config": self.config,
            "env": {},
            "home": self.home,
            "popen_fn": self.popen,
            "which_fn": lambda name: name,
        }
        self.marker = self.home / "cache" / "sounds" / ".last_played"

    def play(self, **overrides):
        options = {**self.options, "origin": "closeout", "terminal_status": "completed", "cooldown_secs": 300, **overrides}
        with patch.object(sys, "platform", "darwin"):
            return notify_sound.maybe_play_completion_sound(**options)

    def test_spawns_detached_with_all_standard_streams_redirected(self):
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            result = self.play()
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(set(result), {"played", "reason", "sound", "player", "path", "trigger"})
        self.assertEqual(result["trigger"], "closeout")
        self.assertIs(result["played"], True)
        self.assertEqual(result["sound"], "cow-mooing")
        self.assertEqual(result["player"], "afplay")
        self.assertEqual(result["path"], str(self.audio_path))
        self.popen.assert_called_once_with(
            ["afplay", str(self.audio_path)], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True,
        )

    def test_windows_popen_hides_console_window(self):
        with patch.object(sys, "platform", "win32"), patch.object(
            subprocess, "CREATE_NO_WINDOW", 0x08000000, create=True,
        ):
            result = notify_sound.maybe_play_completion_sound(
                origin="closeout", terminal_status="completed", **self.options,
            )
        self.assertTrue(result["played"])
        self.assertEqual(result["player"], "powershell.exe")
        self.assertEqual(self.popen.call_args.kwargs, {
            "stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL,
            "start_new_session": True, "creationflags": 0x08000000,
        })

    def test_cooldown_debounces_across_runs_and_force_bypasses_it(self):
        self.assertTrue(self.play(run_id="one")["played"])
        self.assertTrue(self.marker.is_file())
        self.assertFalse(self.play(run_id="two")["played"])
        self.assertEqual(self.popen.call_count, 1)
        self.assertTrue(self.play(run_id="two", force=True)["played"])
        self.assertEqual(self.popen.call_count, 2)

    def test_elapsed_cooldown_allows_replay(self):
        with patch("time.time", return_value=1000):
            self.assertTrue(self.play()["played"])
        with patch("time.time", return_value=1301):
            self.assertTrue(self.play()["played"])
        self.assertEqual(self.popen.call_count, 2)

    def test_concurrent_completion_cannot_play_before_stamp_is_written(self):
        contender = Mock()
        concurrent_results = []

        def trigger_contender(*args, **kwargs):
            self.assertFalse(self.marker.exists())
            concurrent_results.append(self.play(run_id="two", popen_fn=contender))

        self.popen.side_effect = trigger_contender
        self.assertTrue(self.play(run_id="one")["played"])
        self.assertEqual(len(concurrent_results), 1)
        self.assertFalse(concurrent_results[0]["played"])
        contender.assert_not_called()

    def test_nonpositive_cooldown_leaves_repeated_completions_eligible(self):
        for seconds in (0, -1, float("nan")):
            with self.subTest(seconds=seconds):
                self.assertTrue(self.play(cooldown_secs=seconds)["played"])
                self.assertTrue(self.play(cooldown_secs=seconds)["played"])
                self.assertFalse(self.marker.exists())

    def test_popen_error_is_swallowed_without_suppressing_retry(self):
        self.popen.side_effect = FileNotFoundError("player disappeared")
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            self.assertFalse(self.play()["played"])
        self.assertEqual(stdout.getvalue(), "")
        self.popen.side_effect = None
        self.assertTrue(self.play()["played"])
        self.assertEqual(self.popen.call_count, 2)

    def test_missing_sound_or_player_never_spawns_process(self):
        missing = {"sound": {"custom_file": str(self.home / "missing.wav")}}
        self.assertFalse(self.play(config=missing)["played"])
        result = self.play(which_fn=lambda _: None)
        self.assertFalse(result["played"])
        self.assertEqual(result["reason"], "no_audio_player")
        self.popen.assert_not_called()

    def test_sound_test_forces_playback_and_applies_overrides_without_mutation(self):
        override = self.home / "override.wav"
        override.write_bytes(_sample_wav())
        self.config["sound"]["enabled"] = False
        original = copy.deepcopy(self.config)
        env = {"CI": "true", "HFLOW_SOUND": "0", "HFLOW_SOUND_FILE": str(self.audio_path)}
        original_env = env.copy()
        options = {**self.options, "env": env}
        with patch.object(sys, "platform", "darwin"):
            custom = notify_sound.play_sound_test(custom_file=str(override), **options)
            preset = notify_sound.play_sound_test(sound_name="cow-mooing", **options)
            reset = notify_sound.play_sound_test(custom_file="", **options)
        self.assertTrue(custom["played"])
        self.assertEqual(custom["path"], str(override))
        for result in (preset, reset):
            self.assertTrue(result["played"])
            self.assertEqual(result["path"], str(SOURCE_ASSET))
        self.assertEqual(self.config, original)
        self.assertEqual(env, original_env)
        self.assertEqual(self.popen.call_count, 3)
