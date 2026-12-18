import http.client
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from hflow import config_ui, model_stack, repo_rules


class ConfigUiTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.config_path = self.home / "config.json"
        self.catalog_path = self.home / "model-catalog.json"
        self.options = {"config_path": self.config_path, "rules_home": self.home}
        # Ambient pool overrides must not leak into assertions about an absent config file.
        for key in ("HFLOW_VERIFY_HOST", "HFLOW_COMPUTE_POOL", "HFLOW_UI_HOST"):
            previous = os.environ.pop(key, None)
            if previous is not None:
                self.addCleanup(os.environ.__setitem__, key, previous)

    def mutate(self, action, **payload):
        reply = config_ui.apply_config_mutation(action, payload, **self.options)
        self.assertTrue(reply["ok"])
        self.assertEqual(reply["action"], action)
        return reply["state"]

    def catalog(self):
        return model_stack.CatalogSnapshot(clis={
            "codex": model_stack.CliCatalogEntry(
                binary="codex", version="1.0", ok=True, default_model="gpt-test",
                models=[model_stack.DiscoveredModel(cli="codex", model_id="gpt-test")],
            ),
        })

    def indexed(self, state, section, key):
        return {row[key]: row for row in state[section]}

    def test_state_merges_persisted_configuration_catalog_and_rules(self):
        state = config_ui.get_config_state(**self.options)
        self.assertEqual(state["config_path"], str(self.config_path.resolve()))
        self.assertEqual(set(self.indexed(state, "executors", "id")), set(model_stack.SUPPORTED_CLIS))
        self.assertFalse(self.config_path.exists())

        model_stack.save_catalog(self.catalog(), path=self.catalog_path)
        repo_rules.init_rule_pack("project", title="Project rules", home=self.home)
        self.config_path.write_text(json.dumps({
            "executors": {"codex": {"bin": "codex-wrapper", "disabled_models": ["GPT-TEST"],
                                    "custom_models": ["gpt-local"]}},
            "model_stack": {"pins": {"codex": "gpt-local"}},
        }), encoding="utf-8")
        with patch.object(config_ui.shutil, "which", side_effect=lambda name: name if name == "codex-wrapper" else None):
            state = config_ui.get_config_state(**self.options)
        codex = self.indexed(state, "executors", "id")["codex"]
        self.assertTrue(codex["installed"])
        self.assertEqual(codex["version"], "1.0")
        self.assertEqual({m["model_id"]: (m["custom"], m["disabled"]) for m in codex["models"]},
                         {"gpt-test": (False, True), "gpt-local": (True, False)})
        slot = self.indexed(state, "slots", "slot")["codex"]
        self.assertEqual((slot["mode"], slot["resolved"]["model_id"]), ("pin", "gpt-local"))
        self.assertEqual([m["model_id"] for m in slot["candidates"]], ["gpt-local"])
        self.assertEqual(state["tiers"]["high"], list(model_stack.INTENT_TIERS["high"]))
        self.assertEqual([pack["pack_id"] for pack in state["repo_rules"]], ["project"])

    def test_executor_and_model_mutations_persist(self):
        state = self.mutate(
            "upsert_executor", cli="sample", bin="sample-cli", enabled=False,
            label="Sample", default_family="openai", quota_bucket="sample-quota",
            model_flag="-m", extra_args=["--interactive"], headless_args=["--batch"],
            supports_add_dir=True, supports_readonly=True,
        )
        executor = self.indexed(state, "executors", "id")["sample"]
        self.assertFalse(executor["enabled"])
        self.assertEqual((executor["extra_args"], executor["headless_args"]), (["--interactive"], ["--batch"]))
        self.assertTrue(executor["supports_add_dir"] and executor["supports_readonly"])
        self.mutate("upsert_executor", cli="sample", enabled=True)
        self.mutate("add_model", cli="sample", model_id="gpt-lab", display_name="Lab")
        self.mutate("add_model", cli="sample", model_id="GPT-lab", family="openai")
        state = self.mutate("toggle_model", cli="sample", model_id="gpt-lab", enabled=False)
        model, = self.indexed(state, "executors", "id")["sample"]["models"]
        self.assertEqual((model["display_name"], model["family"]), ("Lab", "openai"))
        self.assertTrue(model["disabled"])
        state = self.mutate("toggle_model", cli="sample", model_id="gpt-lab", enabled=True)
        self.assertFalse(self.indexed(state, "executors", "id")["sample"]["models"][0]["disabled"])
        self.mutate("toggle_model", cli="sample", model_id="gpt-lab", enabled=False)
        state = self.mutate("remove_model", cli="sample", model_id="gpt-lab")
        executor = self.indexed(state, "executors", "id")["sample"]
        self.assertEqual((executor["models"], executor["disabled_models"]), ([], []))
        self.mutate("delete_executor", cli="sample")
        self.assertNotIn("sample", self.indexed(config_ui.get_config_state(**self.options), "executors", "id"))

    def test_slot_mutations_cover_all_modes_and_tier_removal(self):
        self.mutate("upsert_executor", cli="sample", default_family="qwen")
        self.mutate("add_model", cli="sample", model_id="qwen-test")
        state = self.mutate("upsert_slot", slot="review", cli="sample", tier="mid",
                            mode="adaptive", fallback_model="qwen-fallback")
        slot = self.indexed(state, "slots", "slot")["review"]
        self.assertEqual((slot["mode"], slot["resolved"]["model_id"]), ("adaptive", "qwen-test"))
        state = self.mutate("upsert_slot", slot="review", mode="pin", model_id="qwen-test")
        self.assertEqual(self.indexed(state, "slots", "slot")["review"]["mode"], "pin")
        state = self.mutate("upsert_slot", slot="review", mode="native")
        slot = self.indexed(state, "slots", "slot")["review"]
        self.assertEqual((slot["mode"], slot["model_id"], slot["resolved"]["model_id"]), ("native", "", ""))
        state = self.mutate("set_tiers", tiers={"audit": ["review", "codex"]})
        self.assertEqual(state["tiers"]["audit"], ["review", "codex"])
        with self.assertRaisesRegex(ValueError, "still assigned"):
            self.mutate("delete_executor", cli="sample")
        state = self.mutate("delete_slot", slot="review")
        self.assertEqual(state["tiers"]["audit"], ["codex"])
        self.assertNotIn("review", self.indexed(state, "slots", "slot"))

    def test_deleting_builtin_slot_removes_it_and_supports_restore_and_reset(self):
        from hflow.ledger import Ledger
        from hflow.resources import ResourceManager

        state = self.mutate("upsert_slot", slot="cursor-glm", mode="pin", model_id="glm-custom")
        self.assertTrue(self.indexed(state, "slots", "slot")["cursor-glm"]["customized"])
        state = self.mutate("reset_slot", slot="cursor-glm")
        self.assertFalse(self.indexed(state, "slots", "slot")["cursor-glm"]["customized"])

        state = self.mutate("delete_slot", slot="cursor-glm")
        self.assertNotIn("cursor-glm", self.indexed(state, "slots", "slot"))
        self.assertNotIn("cursor-glm", state["tiers"]["low"])
        self.assertIn("cursor-glm", state["deleted_builtin_slots"])

        state = self.mutate("delete_slot", slot="codex")
        self.assertNotIn("codex", self.indexed(state, "slots", "slot"))
        self.assertNotIn("codex", state["tiers"]["high"])
        self.assertIn("codex", state["deleted_builtin_slots"])

        cfg = json.loads(self.config_path.read_text(encoding="utf-8"))
        stack = model_stack.ModelStack(config=cfg)
        ledger = Ledger(self.home / "ledger.db")
        rm = ResourceManager(ledger, model_stack_instance=stack)
        self.assertEqual(rm.probe_runner_health("codex").status, "blocked")
        self.assertNotIn("codex", rm.builtin_profiles())

        state = self.mutate("restore_slot", slot="codex")
        self.assertIn("codex", self.indexed(state, "slots", "slot"))
        self.assertIn("codex", state["tiers"]["high"])
        self.assertNotIn("codex", state["deleted_builtin_slots"])

        html = config_ui.render_config_html(initial_state=state, api_token="tok")
        self.assertNotIn("confirm(", html)

    def test_ui_verify_bool_toggles_validate_and_render(self):
        state = self.mutate("set_ui_verify", dual_review=True, cleanup_raw_capture=False)
        ui = state["ui_verify"]
        self.assertIs(ui["dual_review"], True)
        self.assertIs(ui["cleanup_raw_capture"], False)
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["ui_verify"]
        self.assertIs(stored["dual_review"], True)
        self.assertIs(stored["cleanup_raw_capture"], False)
        before = self.config_path.read_bytes()
        for key, value in (("dual_review", "yes"), ("cleanup_raw_capture", 0), ("dual_review", None)):
            with self.subTest(key=key, value=value):
                with self.assertRaisesRegex(ValueError, f"Expected boolean for {key}"):
                    self.mutate("set_ui_verify", **{key: value})
                self.assertEqual(self.config_path.read_bytes(), before)
        html = config_ui.render_config_html(initial_state=config_ui.get_config_state(**self.options))
        self.assertIn("if(tab===3)", html)
        self.assertIn("双轨复核（视频+关键帧）", html)
        self.assertIn("发布后清理原始抓拍", html)
        self.assertIn("dual_review:dualReview.checked", html)
        self.assertIn("cleanup_raw_capture:cleanupRaw.checked", html)
        self.assertIn("mutate('set_ui_verify',changes)", html)

    def test_worker_view_mutation_state_and_html(self):
        had_view = "HFLOW_VIEW" in os.environ
        previous_view = os.environ.pop("HFLOW_VIEW", None)
        if had_view:
            self.addCleanup(os.environ.__setitem__, "HFLOW_VIEW", previous_view)
        fresh = config_ui.get_config_state(**self.options)["worker_view"]
        self.assertEqual(fresh["default_view"], "hidden")
        self.assertEqual(fresh["configured"], "")
        self.assertEqual(fresh["options"], ["hidden", "split", "tabs"])
        self.assertEqual(fresh["env_override"], "")
        self.config_path.write_text(json.dumps({"worker_view": "tabs", "keep": True}), encoding="utf-8")
        legacy = config_ui.get_config_state(**self.options)["worker_view"]
        self.assertEqual((legacy["default_view"], legacy["configured"]), ("tabs", ""))
        state = self.mutate("set_worker_view", default_view="split")
        view = state["worker_view"]
        self.assertEqual((view["default_view"], view["configured"]), ("split", "split"))
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertEqual(stored["default_view"], "split")
        self.assertNotIn("worker_view", stored)
        self.assertIs(stored["keep"], True)
        for value in ("auto", "focus", "", "  "):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "Invalid default_view|cannot be empty|printable"):
                    self.mutate("set_worker_view", default_view=value)
        with self.assertRaisesRegex(ValueError, "Unexpected mutation fields"):
            self.mutate("set_worker_view", default_view="hidden", extra=True)
        with self.assertRaisesRegex(ValueError, "Unexpected mutation fields"):
            self.mutate("reset_worker_view", default_view="hidden")
        self.assertEqual(json.loads(self.config_path.read_text(encoding="utf-8"))["default_view"], "split")
        state = self.mutate("set_worker_view", default_view="Hidden")
        self.assertEqual(state["worker_view"]["default_view"], "hidden")
        state = self.mutate("reset_worker_view")
        self.assertEqual(state["worker_view"]["default_view"], "hidden")
        self.assertEqual(state["worker_view"]["configured"], "")
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertNotIn("default_view", stored)
        self.assertNotIn("worker_view", stored)
        with patch.dict(os.environ, {"HFLOW_VIEW": "Tabs"}):
            overridden = config_ui.get_config_state(**self.options)["worker_view"]
            self.assertEqual((overridden["default_view"], overridden["env_override"]), ("tabs", "tabs"))
        with patch.dict(os.environ, {"HFLOW_VIEW": "auto"}):
            ignored = config_ui.get_config_state(**self.options)["worker_view"]
            self.assertEqual((ignored["default_view"], ignored["env_override"]), ("hidden", ""))
        self.mutate("set_worker_view", default_view="split")
        html = config_ui.render_config_html(initial_state=config_ui.get_config_state(**self.options))
        self.assertIn("const tabs=['执行器与可用模型','逻辑槽位与档位池','仓库 Rules 插件','视觉验证'];", html)
        self.assertIn("if(tab===0)", html)
        self.assertIn("if(tab===3)", html)
        self.assertIn("hidden (默认 · 不抢焦点)", html)
        self.assertIn("split (原位分屏)", html)
        self.assertIn("tabs (多标签页)", html)
        self.assertIn("mutate('set_worker_view',{default_view:view.value})", html)
        self.assertIn("mutate('reset_worker_view')", html)
        self.assertIn("workerView()", html)
        bootstrap = json.loads(html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0])
        self.assertEqual(bootstrap["state"]["worker_view"]["default_view"], "split")

    def test_delivery_mutation_state_validation_and_html(self):
        for key in (
            "HFLOW_DELIVERY", "HFLOW_DELIVERY_TARGET", "HFLOW_DELIVERY_INBOX",
            "HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS",
        ):
            previous = os.environ.pop(key, None)
            if previous is not None:
                self.addCleanup(os.environ.__setitem__, key, previous)
        fresh = config_ui.get_config_state(**self.options)["delivery"]
        self.assertEqual(fresh["autonomy"], "manual")
        self.assertEqual(fresh["default_target"], "pr_auto_merge")
        self.assertEqual(fresh["judge_timeout_secs"], 300)
        self.assertEqual(fresh["autonomy_modes"], ["manual", "judge", "strict"])
        self.assertIn("custom_ship", fresh["targets"])
        self.assertEqual(fresh["judge_slot_options"][0], "high")
        self.assertIn("cursor-high", fresh["judge_slot_options"])
        state = self.mutate(
            "set_delivery", autonomy="strict", default_target="push_branch", judge_slot="cursor-high",
            min_confidence=0.5, max_fix_rounds=1, ci_timeout_secs=60, dual_for_high_risk=False,
            notify_inbox=False, notify_on_delivered=True,
        )
        delivery = state["delivery"]
        self.assertEqual(delivery["autonomy"], "strict")
        self.assertEqual(delivery["default_target"], "push_branch")
        self.assertEqual(delivery["judge_slot"], "cursor-high")
        self.assertEqual(delivery["min_confidence"], 0.5)
        self.assertEqual((delivery["max_fix_rounds"], delivery["ci_timeout_secs"]), (1, 60))
        self.assertFalse(delivery["dual_for_high_risk"])
        self.assertFalse(delivery["notify_inbox"])
        self.assertTrue(delivery["notify_on_delivered"])
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["delivery"]
        self.assertEqual(stored["autonomy"], "strict")
        self.assertEqual(stored["judge_slot"], "cursor-high")
        partial = self.mutate("set_delivery", max_fix_rounds=4)
        self.assertEqual((partial["delivery"]["autonomy"], partial["delivery"]["max_fix_rounds"]), ("strict", 4))
        before = self.config_path.read_bytes()
        rejected = (
            {"autonomy": "auto"},
            {"autonomy": "yolo"},
            {"default_target": "prod"},
            {"judge_slot": "not-a-real-slot"},
            {"min_confidence": 1.2},
            {"min_confidence": -0.1},
            {"min_confidence": True},
            {"max_fix_rounds": 11},
            {"max_fix_rounds": -1},
            {"max_fix_rounds": True},
            {"ci_timeout_secs": 29},
            {"ci_timeout_secs": 7201},
            {"dual_for_high_risk": "yes"},
            {"notify_inbox": 1},
            {"notify_on_delivered": "on"},
            {"extra": True},
        )
        for payload in rejected:
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError):
                    self.mutate("set_delivery", **payload)
                self.assertEqual(self.config_path.read_bytes(), before)
        with self.assertRaisesRegex(ValueError, "at least one field"):
            self.mutate("set_delivery")
        with self.assertRaisesRegex(ValueError, "Unexpected mutation fields"):
            self.mutate("reset_delivery", autonomy="judge")
        self.assertEqual(self.config_path.read_bytes(), before)
        state = self.mutate("reset_delivery")
        self.assertEqual(state["delivery"]["autonomy"], "manual")
        self.assertEqual(state["delivery"]["notify_inbox"], True)
        self.assertNotIn("delivery", json.loads(self.config_path.read_text(encoding="utf-8")))
        self.mutate("set_delivery", autonomy="judge", min_confidence=1, max_fix_rounds=0, ci_timeout_secs=7200)
        html = config_ui.render_config_html(initial_state=config_ui.get_config_state(**self.options), api_token="tok")
        self.assertIn("自主交付与高阶裁判（Autonomous Delivery）", html)
        self.assertIn("mutate('set_delivery',changes)", html)
        self.assertIn("mutate('reset_delivery')", html)
        self.assertIn("deliverySettings()", html)
        self.assertIn("workerView(),deliverySettings()", html)
        bootstrap = json.loads(html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0])
        self.assertEqual(bootstrap["state"]["delivery"]["autonomy"], "judge")
        self.assertEqual(bootstrap["state"]["delivery"]["judge_slot_options"][0], "high")
        self.assertEqual(bootstrap["state"]["delivery"]["judge_timeout_secs"], 300)

    def test_delivery_judge_timeout_secs_validation_reset_and_html(self):
        for key in ("HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS",):
            previous = os.environ.pop(key, None)
            if previous is not None:
                self.addCleanup(os.environ.__setitem__, key, previous)
        fresh = config_ui.get_config_state(**self.options)["delivery"]
        self.assertEqual(fresh["judge_timeout_secs"], 300)
        self.assertFalse(self.config_path.exists())

        for value in (30, 300, 1800):
            with self.subTest(value=value):
                state = self.mutate("set_delivery", judge_timeout_secs=value)
                self.assertEqual(state["delivery"]["judge_timeout_secs"], value)
                stored = json.loads(self.config_path.read_text(encoding="utf-8"))["delivery"]
                self.assertEqual(stored["judge_timeout_secs"], value)
                self.assertIsInstance(stored["judge_timeout_secs"], int)

        before = self.config_path.read_bytes()
        rejected = (
            {"judge_timeout_secs": True},
            {"judge_timeout_secs": False},
            {"judge_timeout_secs": 29},
            {"judge_timeout_secs": 1801},
            {"judge_timeout_secs": "300"},
            {"judge_timeout_secs": 300.0},
            {"judge_timeout_secs": 30.5},
        )
        for payload in rejected:
            with self.subTest(payload=payload):
                with self.assertRaisesRegex(ValueError, "judge_timeout_secs must be an integer between 30 and 1800"):
                    self.mutate("set_delivery", **payload)
                self.assertEqual(self.config_path.read_bytes(), before)

        state = self.mutate("reset_delivery")
        self.assertEqual(state["delivery"]["judge_timeout_secs"], 300)
        self.assertNotIn("delivery", json.loads(self.config_path.read_text(encoding="utf-8")))

        self.mutate("set_delivery", judge_timeout_secs=30)
        html = config_ui.render_config_html(initial_state=config_ui.get_config_state(**self.options))
        self.assertIn("judge_timeout_secs", html)
        self.assertIn("d.judge_timeout_secs??300", html)
        self.assertIn("{type:'number',min:'30',max:'1800',step:'1',required:true}", html)
        self.assertIn("judge_timeout_secs:judgeTimeout.valueAsNumber", html)
        self.assertIn("field('裁判超时（秒）',judgeTimeout)", html)
        self.assertIn("mutate('set_delivery',changes)", html)
        self.assertIn("mutate('reset_delivery')", html)
        bootstrap = json.loads(html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0])
        self.assertEqual(bootstrap["state"]["delivery"]["judge_timeout_secs"], 30)

    def test_refresh_catalog_publishes_discovery_without_writing_config(self):
        with patch.object(model_stack, "discover_all_clis", return_value=self.catalog()) as discover:
            config_ui.get_config_state(**self.options)
            discover.assert_not_called()
            state = self.mutate("refresh_catalog")
        discover.assert_called_once()
        self.assertTrue(self.catalog_path.is_file())
        self.assertFalse(self.config_path.exists())
        self.assertEqual(self.indexed(state, "executors", "id")["codex"]["default_model"], "gpt-test")
        state = self.mutate("toggle_model", cli="codex", model_id="gpt-test", enabled=False)
        self.assertTrue(self.indexed(state, "executors", "id")["codex"]["models"][0]["disabled"])

    def test_rejected_mutations_preserve_previous_config(self):
        self.mutate("upsert_executor", cli="sample")
        before = self.config_path.read_bytes()
        for action, payload, error in [
            ("unknown", {}, "Unknown config action"),
            ("upsert_executor", {"cli": "sample", "enabled": "false"}, "must be true or false"),
            ("delete_executor", {"cli": "codex"}, "Built-in"),
            ("remove_model", {"cli": "sample", "model_id": "unknown"}, "Not a custom model"),
            ("upsert_slot", {"slot": "cursor-high", "mode": "pin", "model_id": "auto"}, "blocked by policy"),
            ("set_tiers", {"tiers": {"high": ["codex", "codex"]}}, "unknown or duplicate"),
        ]:
            with self.subTest(action=action), self.assertRaisesRegex(ValueError, error):
                self.mutate(action, **payload)
            self.assertEqual(self.config_path.read_bytes(), before)

    def test_http_enforces_loopback_host_origin_and_csrf_token(self):
        with self.assertRaisesRegex(ValueError, "bind to 127.0.0.1"):
            config_ui.create_config_server(host="0.0.0.0", **self.options)
        with config_ui.create_config_server(**self.options) as server:
            thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
            thread.start()

            def request(method="GET", path="/api/config", headers=(), body=None):
                conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
                try:
                    conn.putrequest(method, path, skip_host=True)
                    for key, value in headers:
                        conn.putheader(key, value)
                    if body is not None:
                        conn.putheader("Content-Type", "application/json")
                        conn.putheader("Content-Length", str(len(body)))
                    conn.endheaders(body)
                    reply = conn.getresponse()
                    return reply.status, reply.read().decode("utf-8")
                finally:
                    conn.close()

            try:
                loopback = ("Host", f"127.0.0.1:{server.server_port}")
                localhost = ("Host", f"localhost:{server.server_port}")
                origin = ("Origin", server.origin)
                token = ("X-Hflow-Token", server.token)
                data = json.dumps({"action": "upsert_executor", "payload": {"cli": "sample"}}).encode()
                status, page = request(path="/config", headers=[loopback, origin])
                self.assertEqual(status, 200)
                self.assertIn(server.token, page)
                status, reply = request(headers=[localhost])
                self.assertEqual(status, 200)
                self.assertTrue(json.loads(reply)["ok"])
                self.assertNotIn(server.token, reply)
                for headers, reason in [
                    ([("Host", "example.invalid"), origin, token], "Host"),
                    ([loopback, localhost, origin, token], "Host"),
                    ([loopback, ("Origin", "https://example.invalid"), token], "Origin"),
                    ([localhost, origin, token], "Origin"),
                    ([loopback, origin], "Token"),
                    ([loopback, origin, ("X-Hflow-Token", "invalid")], "Token"),
                    ([loopback, origin, token, token], "Token"),
                ]:
                    with self.subTest(reason=reason):
                        status, reply = request("POST", headers=headers, body=data)
                        self.assertEqual(status, 403)
                        self.assertIn(reason, json.loads(reply)["error"])
                        self.assertFalse(self.config_path.exists())
                status, reply = request("POST", headers=[loopback, origin, token], body=data)
                self.assertEqual(status, 200)
                self.assertIn("sample", self.indexed(json.loads(reply)["state"], "executors", "id"))
                self.assertIn("sample", json.loads(self.config_path.read_text(encoding="utf-8"))["executors"])
                status, reply = request(headers=[loopback])
                self.assertEqual(status, 200)
                payload = json.loads(reply)["state"]
                self.assertIn("drifts", payload)
                self.assertIsInstance(payload["drifts"], list)
            finally:
                server.shutdown()
                thread.join(3)

    def test_state_exposes_manifest_slot_and_drift_fields(self):
        model_stack.save_catalog(self.catalog(), path=self.catalog_path)
        self.config_path.write_text(json.dumps({
            "executors": {"codex": {"custom_models": ["gpt-local"]}},
            "model_stack": {"pins": {"codex": "gpt-local"}},
        }), encoding="utf-8")
        state = config_ui.get_config_state(**self.options)
        self.assertIn("drifts", state)
        self.assertIsInstance(state["drifts"], list)
        codex = self.indexed(state, "executors", "id")["codex"]
        self.assertEqual(codex["manifest_source"], "builtin")
        self.assertIn("-c", codex["deprecated_flags"])
        self.assertIsInstance(codex["runtime_reject_flags"], list)
        grok = self.indexed(state, "executors", "id")["grok"]
        self.assertIn("--add-dir", grok["runtime_reject_flags"])
        slot = self.indexed(state, "slots", "slot")["codex"]
        self.assertIn("include_patterns", slot)
        self.assertTrue(slot["pin_in_catalog"])
        self.assertIsInstance(slot["literal_lock"], bool)
        html = config_ui.render_config_html(initial_state=state, api_token="tok")
        self.assertIn("模型漂移（只读）", html)
        self.assertIn("include_patterns", html)
        self.assertIn("pin_in_catalog", html)
        self.assertIn("driftBanner()", html)

    def test_switch_adaptive_clears_stale_literal_include_patterns(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {
                "pins": {"cursor-high": "claude-opus-locked"},
                "slots": {"cursor-high": {"include_patterns": ["claude-opus-locked"]}},
            },
        }), encoding="utf-8")
        before = self.indexed(config_ui.get_config_state(**self.options), "slots", "slot")["cursor-high"]
        self.assertEqual(before["include_patterns"], ["claude-opus-locked"])
        self.assertTrue(before["literal_lock"])
        state = self.mutate("upsert_slot", slot="cursor-high", mode="adaptive")
        slot = self.indexed(state, "slots", "slot")["cursor-high"]
        self.assertEqual(slot["mode"], "adaptive")
        self.assertNotEqual(slot["include_patterns"], ["claude-opus-locked"])
        self.assertFalse(slot["literal_lock"])
        saved = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertNotIn("cursor-high", saved.get("model_stack", {}).get("pins", {}))
        self.assertNotEqual(
            saved.get("model_stack", {}).get("slots", {}).get("cursor-high", {}).get("include_patterns"),
            ["claude-opus-locked"],
        )

        self.mutate("upsert_executor", cli="sample", default_family="qwen")
        self.mutate("add_model", cli="sample", model_id="qwen-test")
        self.mutate("upsert_slot", slot="review", cli="sample", tier="mid", mode="pin",
                    model_id="qwen-test", fallback_model="qwen-fallback",
                    include_patterns=["qwen-fallback"])
        locked = self.indexed(config_ui.get_config_state(**self.options), "slots", "slot")["review"]
        self.assertEqual(locked["include_patterns"], ["qwen-fallback"])
        unlocked = self.mutate("upsert_slot", slot="review", mode="adaptive")
        review = self.indexed(unlocked, "slots", "slot")["review"]
        self.assertEqual(review["include_patterns"], [])
        self.assertFalse(review["literal_lock"])

        kept = self.mutate("upsert_slot", slot="review", mode="adaptive", include_patterns=["qwen-*"])
        self.assertEqual(self.indexed(kept, "slots", "slot")["review"]["include_patterns"], ["qwen-*"])
        cleared = self.mutate("upsert_slot", slot="review", clear_include_patterns=True)
        self.assertEqual(self.indexed(cleared, "slots", "slot")["review"]["include_patterns"], [])
        with self.assertRaisesRegex(ValueError, "cannot be combined"):
            self.mutate("upsert_slot", slot="review", include_patterns=["qwen-*"], clear_include_patterns=True)

    def test_four_policies_do_not_write_literal_include_patterns(self):
        self.mutate("upsert_executor", cli="sample", default_family="qwen")
        self.mutate("add_model", cli="sample", model_id="qwen-test")
        self.mutate(
            "upsert_slot", slot="review", cli="sample", tier="mid",
            mode="pin", model_id="qwen-test", fallback_model="qwen-fallback",
            include_patterns=["qwen-test"],
        )
        locked = self.indexed(config_ui.get_config_state(**self.options), "slots", "slot")["review"]
        self.assertEqual(locked["include_patterns"], ["qwen-test"])
        self.assertTrue(locked["literal_lock"])

        for mode in ("track_latest", "track_family", "canary"):
            payload = {"slot": "review", "mode": mode, "lineage": "qwen"}
            if mode == "canary":
                payload.update(canary_model="qwen-test", canary_ratio=0.25, previous_stable="qwen-fallback")
            state = self.mutate("upsert_slot", **payload)
            slot = self.indexed(state, "slots", "slot")["review"]
            self.assertEqual(slot["policy"], mode)
            self.assertEqual(slot["lineage"], "qwen")
            self.assertNotEqual(slot["include_patterns"], ["qwen-test"])
            self.assertFalse(slot["literal_lock"])
            saved = json.loads(self.config_path.read_text(encoding="utf-8"))
            stored = saved["model_stack"]["slots"]["review"]
            self.assertEqual(stored.get("policy") or stored.get("binding", {}).get("policy"), mode)
            self.assertNotEqual(stored.get("include_patterns"), ["qwen-test"])
            self.mutate(
                "upsert_slot", slot="review", mode="pin", model_id="qwen-test",
                include_patterns=["qwen-test"],
            )

        adaptive = self.mutate("upsert_slot", slot="review", mode="adaptive")
        adaptive_slot = self.indexed(adaptive, "slots", "slot")["review"]
        self.assertEqual(adaptive_slot["mode"], "adaptive")
        self.assertNotEqual(adaptive_slot["include_patterns"], ["qwen-test"])
        saved = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertNotEqual(
            saved.get("model_stack", {}).get("slots", {}).get("review", {}).get("policy"),
            "pin",
        )

        native = self.mutate("upsert_slot", slot="review", mode="native")
        native_slot = self.indexed(native, "slots", "slot")["review"]
        self.assertEqual(native_slot["policy"], "native")
        self.assertEqual(native_slot["mode"], "native")

    def test_omp_provider_switches_and_status_fields(self):
        model_stack.save_catalog(model_stack.CatalogSnapshot(clis={
            "omp": model_stack.CliCatalogEntry(
                binary="omp", version="1.0", ok=True, default_model="huggingface/zai-org/GLM-5.3",
                models=[model_stack.parse_model_attributes(
                    "omp", "huggingface/zai-org/GLM-5.3", "GLM 5.3", provider="huggingface",
                )],
            ),
            "codex": model_stack.CliCatalogEntry(
                binary="codex", version="1.0", ok=True, default_model="gpt-test",
                models=[model_stack.DiscoveredModel(cli="codex", model_id="gpt-test")],
            ),
        }), path=self.catalog_path)
        adapt = self.home / "adapt"
        adapt.mkdir()
        (adapt / "events.jsonl").write_text(
            json.dumps({"cli": "omp", "kind": "model_drift", "message": "catalog changed"}) + "\n",
            encoding="utf-8",
        )
        self.config_path.write_text(json.dumps({
            "executors": {"codex": {"disabled_models": ["retired-codex-model"]}},
        }), encoding="utf-8")

        state = self.mutate(
            "upsert_executor", cli="omp",
            allow_providers=["huggingface"], deny_providers=["blockedprov"],
        )
        omp = self.indexed(state, "executors", "id")["omp"]
        self.assertEqual(omp["allow_providers"], ["huggingface"])
        self.assertEqual(omp["deny_providers"], ["blockedprov"])
        omp_slot = self.indexed(state, "slots", "slot")["omp"]
        self.assertEqual(omp_slot["allow_providers"], ["huggingface"])
        self.assertEqual(omp_slot["deny_providers"], ["blockedprov"])
        saved = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertEqual(saved["executors"]["omp"]["allow_providers"], ["huggingface"])
        self.assertEqual(saved["executors"]["omp"]["deny_providers"], ["blockedprov"])

        slot_state = self.mutate(
            "upsert_slot", slot="omp-glm", mode="canary",
            canary_model="huggingface/zai-org/GLM-5.3", canary_ratio=0.2,
            previous_stable="huggingface/zai-org/GLM-5.2",
            allow_providers=["huggingface"], deny_providers=["blockedprov"],
        )
        glm = self.indexed(slot_state, "slots", "slot")["omp-glm"]
        self.assertEqual(glm["policy"], "canary")
        self.assertEqual(glm["previous_stable"], "huggingface/zai-org/GLM-5.2")
        self.assertTrue(glm["canary_status"]["enabled"])
        self.assertEqual(glm["canary_status"]["canary_model"], "huggingface/zai-org/GLM-5.3")
        self.assertEqual(glm["canary_status"]["previous_stable"], "huggingface/zai-org/GLM-5.2")
        self.assertEqual(glm["allow_providers"], ["huggingface"])
        self.assertEqual(glm["deny_providers"], ["blockedprov"])

        latest = config_ui.get_config_state(**self.options)
        self.assertIn("adapt_events", latest)
        self.assertTrue(any(item.get("kind") == "model_drift" for item in latest["adapt_events"]))
        zombies = latest["zombie_disabled_models"]
        self.assertTrue(any(item.get("model_id") == "retired-codex-model" for item in zombies))
        html = config_ui.render_config_html(initial_state=latest, api_token="tok")
        self.assertIn("适配事件（只读）", html)
        self.assertIn("function adaptEventText", html)
        self.assertIn("ev.created_at", html)
        self.assertIn("ev.model_id", html)
        self.assertIn("ev.signal_kind", html)
        self.assertIn("ev.status", html)
        self.assertIn("ev.detail||ev.reason||ev.message", html)
        self.assertIn("Provider 开关", html)
        self.assertIn("allow_providers", html)
        self.assertIn("previous_stable", html)
        self.assertIn("僵尸禁用模型", html)

    def test_set_execution_profile_persists_and_validates_quality_gates(self):
        profile = config_ui.get_config_state(**self.options)["execution_profile"]
        self.assertEqual(profile["speculative_repair_mode"], "quality_gated")
        self.assertEqual(profile["speculative_repair_modes"], ["quality_gated", "best_of_all"])
        self.assertEqual(profile["speculative_repair_min_score"], 0.85)
        self.assertEqual(profile["min_race_quality_score"], 0.70)
        self.assertEqual(profile["min_quality_reliability"], 0.65)
        self.assertTrue(profile["local_only"])
        self.assertFalse(profile["allow_fast_models"])

        state = self.mutate(
            "set_execution_profile",
            speculative_repair_mode="best_of_all",
            speculative_repair_min_score=0.91,
            min_race_quality_score=0.72,
            min_quality_reliability=0.66,
        )
        profile = state["execution_profile"]
        self.assertEqual(profile["speculative_repair_mode"], "best_of_all")
        self.assertEqual(profile["speculative_repair_min_score"], 0.91)
        self.assertEqual(profile["min_race_quality_score"], 0.72)
        self.assertEqual(profile["min_quality_reliability"], 0.66)
        self.assertTrue(profile["local_only"])
        self.assertFalse(profile["allow_fast_models"])
        saved = json.loads(self.config_path.read_text(encoding="utf-8"))
        for bucket in ("execution_profile", "turbo"):
            self.assertEqual(saved[bucket]["speculative_repair_mode"], "best_of_all")
            self.assertEqual(saved[bucket]["speculative_repair_min_score"], 0.91)
            self.assertEqual(saved[bucket]["min_race_quality_score"], 0.72)
            self.assertEqual(saved[bucket]["min_quality_reliability"], 0.66)
            self.assertNotIn("local_only", saved[bucket])
            self.assertNotIn("allow_fast_models", saved[bucket])

        state = self.mutate(
            "set_execution_profile",
            speculative_repair_mode="QUALITY_GATED",
            speculative_repair_min_score=0,
            min_race_quality_score=1,
            min_quality_reliability=1.0,
        )
        profile = state["execution_profile"]
        self.assertEqual(profile["speculative_repair_mode"], "quality_gated")
        self.assertEqual(profile["speculative_repair_min_score"], 0.0)
        self.assertEqual(profile["min_race_quality_score"], 1.0)
        self.assertEqual(profile["min_quality_reliability"], 1.0)

        before = self.config_path.read_bytes()
        invalid = (
            ({"speculative_repair_mode": "race"}, "Invalid speculative_repair_mode"),
            ({"speculative_repair_mode": ""}, "cannot be empty"),
            ({"speculative_repair_min_score": -0.01}, "speculative_repair_min_score"),
            ({"speculative_repair_min_score": 1.01}, "speculative_repair_min_score"),
            ({"speculative_repair_min_score": True}, "speculative_repair_min_score"),
            ({"speculative_repair_min_score": "0.9"}, "speculative_repair_min_score"),
            ({"min_race_quality_score": float("nan")}, "min_race_quality_score"),
            ({"min_race_quality_score": float("inf")}, "min_race_quality_score"),
            ({"min_quality_reliability": -1}, "min_quality_reliability"),
            ({"min_quality_reliability": 2}, "min_quality_reliability"),
            ({"local_only": False}, "Unexpected mutation fields"),
            ({"allow_fast_models": True}, "Unexpected mutation fields"),
        )
        for payload, error in invalid:
            with self.subTest(payload=payload):
                with self.assertRaisesRegex(ValueError, error):
                    config_ui.apply_config_mutation("set_execution_profile", payload, **self.options)
                self.assertEqual(self.config_path.read_bytes(), before)


    def test_set_tiers_syncs_existing_slot_tier_and_snapshot(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {"tiers": {"high": ["cursor-mid", "codex"]}},
        }), encoding="utf-8")
        state = config_ui.get_config_state(**self.options)
        self.assertEqual(self.indexed(state, "slots", "slot")["cursor-mid"]["tier"], "high")
        self.assertNotIn("slots", json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"])

        self.config_path.write_text(json.dumps({
            "model_stack": {
                "slots": {
                    "cursor-mid": {"tier": "mid", "fallback_model": "keep-me"},
                    "cursor": {"tier": "low", "cli": "cursor-agent"},
                    "grok": {"tier": "low"},
                    "notes": "skip",
                },
            },
        }), encoding="utf-8")
        state = self.mutate("set_tiers", tiers={
            "high": ["cursor-mid", "codex"],
            "mid": ["cursor-mid", "grok"],
            "low": ["cursor-mid", "omp"],
        })
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))
        slots = stored["model_stack"]["slots"]
        self.assertEqual(slots["cursor-mid"]["tier"], "high")
        self.assertEqual(slots["cursor-mid"]["fallback_model"], "keep-me")
        self.assertEqual(slots["cursor"]["tier"], "high")
        self.assertEqual(slots["cursor"]["cli"], "cursor-agent")
        self.assertEqual(slots["grok"]["tier"], "mid")
        self.assertEqual(slots["notes"], "skip")
        self.assertNotIn("codex", slots)
        self.assertNotIn("omp", slots)
        viewed = self.indexed(state, "slots", "slot")
        self.assertEqual(viewed["cursor-mid"]["tier"], "high")
        self.assertEqual(viewed["grok"]["tier"], "mid")
        self.assertIn("cursor-mid", state["tiers"]["high"])

    def test_set_tiers_syncs_explicit_pools_without_overwriting_slot_fallbacks(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {
                "slots": {"claude": {"tier": "mid"}, "cursor-mid": {"cli": "cursor-agent"}},
            },
        }), encoding="utf-8")

        state = self.mutate("set_tiers", tiers={"audit": ["claude"]})
        slots = json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]["slots"]
        self.assertEqual(slots["claude"]["tier"], "mid")
        self.assertNotIn("tier", slots["cursor-mid"])
        self.assertEqual(self.indexed(state, "slots", "slot")["claude"]["tier"], "mid")

        state = self.mutate("set_tiers", tiers={"low": ["claude"]})
        self.assertIn("claude", state["tiers"]["high"])
        slots = json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]["slots"]
        self.assertEqual(slots["claude"]["tier"], "low")
        self.assertEqual(self.indexed(state, "slots", "slot")["claude"]["resolved"]["tier"], "low")

    def test_set_tiers_replaces_legacy_pool_key_and_syncs_remaining_membership(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {
                "tiers": {"high": ["grok"], " HIGH ": ["cursor-mid"], "mid": ["cursor-mid"]},
                "slots": {"cursor-mid": {"tier": "high"}},
            },
        }), encoding="utf-8")

        state = self.mutate("set_tiers", tiers={"high": []})
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]
        self.assertEqual(stored["tiers"], {"high": [], "mid": ["cursor-mid"]})
        self.assertEqual(state["tiers"]["high"], [])
        self.assertEqual(stored["slots"]["cursor-mid"]["tier"], "mid")
        self.assertEqual(self.indexed(state, "slots", "slot")["cursor-mid"]["tier"], "mid")

    def test_set_tiers_partial_mid_save_preserves_builtin_high_agy(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {
                "slots": {"agy": {"tier": "high"}},
            },
        }), encoding="utf-8")

        state = self.mutate("set_tiers", tiers={"mid": ["cursor-mid", "grok", "agy"]})
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]
        self.assertEqual(stored["slots"]["agy"]["tier"], "high")
        self.assertEqual(self.indexed(state, "slots", "slot")["agy"]["tier"], "high")

    def test_set_tiers_partial_high_removal_demotes_agy_to_default_mid(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {
                "slots": {"agy": {"tier": "high"}},
            },
        }), encoding="utf-8")

        state = self.mutate("set_tiers", tiers={"high": ["codex", "claude", "cursor-high"]})
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]
        self.assertEqual(stored["slots"]["agy"]["tier"], "mid")
        self.assertEqual(self.indexed(state, "slots", "slot")["agy"]["tier"], "mid")

    def test_set_tiers_removing_slot_from_all_pools_restores_default_tier(self):
        self.config_path.write_text(json.dumps({
            "model_stack": {
                "tiers": {"high": ["cursor-mid", "codex"], "mid": ["grok"], "low": ["omp"]},
                "slots": {"cursor-mid": {"tier": "high", "fallback_model": "grok-4.7-xhigh"}},
            },
        }), encoding="utf-8")

        state = self.mutate("set_tiers", tiers={"high": ["codex"], "mid": ["grok"], "low": ["omp"]})
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["model_stack"]
        self.assertEqual(stored["slots"]["cursor-mid"]["tier"], "mid")
        self.assertEqual(stored["slots"]["cursor-mid"]["fallback_model"], "grok-4.7-xhigh")
        self.assertEqual(self.indexed(state, "slots", "slot")["cursor-mid"]["tier"], "mid")

    def test_compute_pool_state_mutation_validation_and_html(self):
        fresh = config_ui.get_config_state(**self.options)["compute_pool"]
        self.assertFalse(fresh["enabled"])
        self.assertEqual(fresh["mode"], "off")
        self.assertEqual(fresh["hosts"], [])
        self.assertEqual(fresh["exclude_hosts"], [])
        self.assertEqual(fresh["max_slots"], {})
        self.assertEqual(fresh["ui_host"], "auto")
        self.assertEqual(fresh["verify_host"], "")
        self.assertTrue(fresh["shard_verify"])
        self.assertTrue(fresh["verify_cache_enabled"])
        self.assertTrue(fresh["fallback_local"])
        self.assertEqual(fresh["modes"], ["off", "auto", "remote"])
        self.assertFalse(self.config_path.exists())

        state = self.mutate(
            "set_compute_pool", enabled=True, mode="remote", hosts=["alpha", "beta", "alpha"],
            exclude_hosts="gpu-*", max_slots={"alpha": 3, "beta": 1}, ui_host="alpha", verify_host="Local",
            shard_verify=True, verify_cache_enabled=False, fallback_local=False,
        )["compute_pool"]
        self.assertTrue(state["enabled"])
        self.assertEqual(state["mode"], "remote")
        self.assertEqual(state["hosts"], ["alpha", "beta"])
        self.assertEqual(state["exclude_hosts"], ["gpu-*"])
        self.assertEqual(state["max_slots"], {"alpha": 3, "beta": 1})
        self.assertEqual((state["ui_host"], state["verify_host"]), ("alpha", "local"))
        self.assertFalse(state["verify_cache_enabled"])
        self.assertFalse(state["fallback_local"])
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["compute_pool"]
        self.assertEqual(stored["hosts"], ["alpha", "beta"])
        self.assertFalse(stored["verify_cache_enabled"])

        raw = json.loads(self.config_path.read_text(encoding="utf-8"))
        raw["compute_pool"]["host_wsl_distros"] = {"alpha": "Ubuntu-24.04"}
        raw["compute_pool"]["min_free_mem_mb"] = 2048
        self.config_path.write_text(json.dumps(raw), encoding="utf-8")
        self.mutate("set_compute_pool", hosts=["alpha"])
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["compute_pool"]
        self.assertEqual(stored["host_wsl_distros"], {"alpha": "Ubuntu-24.04"})
        self.assertEqual(stored["min_free_mem_mb"], 2048)
        self.assertEqual(stored["mode"], "remote")
        self.assertEqual(stored["max_slots"], {"alpha": 3, "beta": 1})

        disabled = self.mutate("set_compute_pool", enabled=False)["compute_pool"]
        self.assertFalse(disabled["enabled"])
        self.assertEqual(disabled["mode"], "off")
        self.assertEqual(json.loads(self.config_path.read_text(encoding="utf-8"))["compute_pool"]["hosts"], ["alpha"])
        enabled = self.mutate("set_compute_pool", mode="auto")["compute_pool"]
        self.assertTrue(enabled["enabled"])
        self.assertEqual(enabled["mode"], "auto")

        for payload, error in (
            ({}, "at least one field"),
            ({"mode": "sometimes"}, "Invalid mode"),
            ({"enabled": True, "mode": "off"}, "cannot be combined"),
            ({"enabled": False, "mode": "remote"}, "cannot be combined"),
            ({"hosts": ["bad host"]}, "Invalid hosts"),
            ({"ui_host": ""}, "cannot be empty"),
            ({"max_slots": {"alpha": 0}}, "between 1"),
            ({"max_slots": {"alpha": True}}, "integers"),
            ({"verify_cache_enabled": "no"}, "boolean"),
            ({"extra": True}, "Unexpected"),
        ):
            before = self.config_path.read_bytes()
            with self.subTest(payload=payload), self.assertRaisesRegex(ValueError, error):
                self.mutate("set_compute_pool", **payload)
            self.assertEqual(self.config_path.read_bytes(), before)

        self.mutate("set_compute_pool", verify_host="")
        self.assertEqual(json.loads(self.config_path.read_text(encoding="utf-8"))["compute_pool"]["verify_host"], "")
        with patch.dict(os.environ, {"HFLOW_COMPUTE_POOL": "off"}):
            overridden = config_ui.get_config_state(**self.options)["compute_pool"]
        self.assertFalse(overridden["enabled"])
        self.assertEqual(overridden["mode"], "off")
        self.assertTrue(json.loads(self.config_path.read_text(encoding="utf-8"))["compute_pool"]["enabled"])

        html = config_ui.render_config_html(initial_state=config_ui.get_config_state(**self.options))
        self.assertIn("function computePool()", html)
        self.assertIn("computePool()", html)
        self.assertIn("mutate('set_compute_pool',changes)", html)
        self.assertIn("计算池", html)
        self.assertIn("const tabs=['执行器与可用模型','逻辑槽位与档位池','仓库 Rules 插件','视觉验证'];", html)
        bootstrap = json.loads(html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0])
        self.assertIn("compute_pool", bootstrap["state"])
        self.assertEqual(bootstrap["state"]["compute_pool"]["hosts"], ["alpha"])


if __name__ == "__main__":
    unittest.main()
