import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
MOD = ROOT / "mods" / "hflow-graph"

# Exercise the JavaScript callbacks without installing a mod in the user's Herdr
# config. The native check below separately validates the real GPUI primitives.
JS_HOST = r"""
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { SourceTextModule, SyntheticModule } from "node:vm";

const calls = [];
const paths = [];
const timers = [];
const watchers = [];
const files = new Map();
let isChecking = false;
let isVisible = true;
let terminals = [];
let panes = [];
let notifications = 0;
let cliResult;
let readOverride;

function element(kind) {
  const properties = { kind, contents: [] };
  return new Proxy(properties, {
    get(target, key) {
      if (key in target) return target[key];
      return (...values) => {
        if (key === "child") target.contents.push(values[0]);
        else if (key === "children") target.contents.push(...values[0]);
        else if (key === "when" && values[0]) values[1](target.el);
        else if (key !== "when") target[key + "Value"] = values[0];
        return target.el;
      };
    },
    set(target, key, value) {
      target[key] = value;
      return true;
    },
  });
}
function ui(kind) {
  const value = element(kind);
  value.el = value;
  return value;
}
function path(kind) {
  const value = { kind, operations: [] };
  for (const method of ["move_to", "cubic_bezier_to", "dash_array", "add_polygon"]) {
    value[method] = (...args) => { value.operations.push([method, ...args]); return value; };
  }
  value.build = () => value;
  return value;
}
globalThis.window = {
  paint_path(value) { paths.push(value); return ui("path"); },
};

function sideEffect(...args) {
  assert.equal(isChecking, false, args[0] + " during Herdr check");
  calls.push(args);
}
function timer(kind, ms, callback) {
  sideEffect("timer", kind, ms);
  const handle = { kind, ms, fire: () => callback(cx), cancel() { this.cancelled = true; } };
  timers.push(handle);
  return handle;
}
const cx = {
  notify() { notifications++; },
  spawn(fn) {
    sideEffect("spawn");
    const task = { cancel() { this.cancelled = true; }, is_done() { return this.done; } };
    Promise.resolve().then(() => { if (!task.cancelled) return fn(cx); }).finally(() => { task.done = true; });
    return task;
  },
  timer: {
    every: (ms, callback) => timer("every", ms, callback),
    after: (ms, callback) => timer("after", ms, callback),
  },
};
const herdr = {
  checking: () => isChecking,
  home() { sideEffect("home"); return "/test/home"; },
  exec(command, args) { sideEffect("exec", command, args); return cliResult; },
  readTextFile(name) {
    sideEffect("read", name);
    return readOverride?.(name) ?? files.get(name) ?? null;
  },
  run: (command, args) => sideEffect(command, args),
  watchFolder(dir) {
    sideEffect("watch", dir);
    let resolve;
    const promise = new Promise(done => { resolve = done; });
    promise.resolve = resolve;
    promise.cancel = () => { promise.cancelled = true; resolve([]); };
    watchers.push(promise);
    return promise;
  },
  focused: () => ({ cwd: "/repo with spaces", terminal: "t5" }),
  panes: () => panes,
  spaces: () => [],
  terminals: () => terminals,
  theme: () => new Proxy({}, { get: (_, key) => key }),
  window: () => ({ visible: isVisible }),
};
const bindings = {
  "gpui-kit": {
    View: class {},
    div: () => ui("div"),
    PathBuilder: { stroke: () => path("stroke"), fill: () => path("fill") },
  },
  "gpui-base": {
    Button: { new: id => ui("button").id(id) },
    h_flex: () => ui("row"),
    v_flex: () => ui("column"),
  },
  herdr,
};
const source = new SourceTextModule(readFileSync(process.argv[2], "utf8"));
await source.link(name => new SyntheticModule(Object.keys(bindings[name]), function () {
  for (const [key, value] of Object.entries(bindings[name])) this.setExport(key, value);
}));
await source.evaluate();
const Graph = source.namespace.default;
const flush = () => new Promise(resolve => setImmediate(resolve));
const flatten = value => typeof value === "string" ? [value] : [value, ...value.contents.flatMap(flatten)];
const find = (tree, id) => flatten(tree).find(el => typeof el !== "string" && el.idValue === id);
const viz = "/test/home/.herdr/hflow/viz";
const node = (id, kind, owner, data = {}) => ({ id, kind, owner, data, label: id, status: "running" });
const edge = (kind, from, to) => ({ id: from + "→" + to, kind, from, to });
const snapshot = (kind, id, revision, nodes, edges = []) => ({
  schema_version: 1, scope: { kind, id }, revision, nodes, edges, event_cursors: {},
});
"""


class HerdrModTest(unittest.TestCase):
    def test_manifest_opens_on_demand(self):
        manifest = json.loads((MOD / "mod.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["place"], "none")
        self.assertEqual(manifest["title"], "Herdr Flow")
        self.assertEqual(manifest["palette"][0]["args"]["mod"], MOD.name)

    def test_source_limits_host_actions(self):
        source = (MOD / "main.js").read_text(encoding="utf-8")
        for api in ("checking()", "PathBuilder", "window.paint_path", "window as herdrWindow"):
            self.assertIn(api, source)
        self.assertEqual(set(re.findall(r'\brun\("([^"]+)"', source)), {"mod.open", "pane.focus", "terminal.peek"})
        self.assertEqual(re.findall(r'\bexec\("([^"]+)"', source), ["hflow"])
        self.assertIn('exec("hflow", ["graph", "--repo", cwd, "--json"]', source)
        self.assertNotRegex(source, r"\b(?:writeTextFile|hc\s*\(|hflow (?:retry|closeout)|hc kill)\b")

    @unittest.skipUnless(shutil.which("herdr-app"), "herdr-app is unavailable")
    def test_native_check(self):
        # The checker emits SDK files beside the mod. Keep those out of the shared checkout.
        with tempfile.TemporaryDirectory() as root:
            relative = Path("mods") / MOD.name
            target = Path(root) / relative
            target.mkdir(parents=True)
            for filename in ("mod.json", "main.js"):
                shutil.copyfile(MOD / filename, target / filename)
            result = subprocess.run(
                ["herdr-app", "check", str(relative)], cwd=root,
                capture_output=True, text=True, timeout=30,
            )
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertNotRegex(output, r"(?im)\bwarn(?:ing)?\b")

    def run_js(self, code):
        node_binary = shutil.which("node")
        if not node_binary:
            self.skipTest("Node.js is unavailable for the JavaScript behavior tests")
        result = subprocess.run(
            [node_binary, "--experimental-vm-modules", "--no-warnings", "--input-type=module", "-", str(MOD / "main.js")],
            input=JS_HOST + code, capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_check_fixture_renders_paths_and_responsive_details_without_side_effects(self):
        self.run_js(r"""
isChecking = true;
const view = new Graph();
view.init({}, cx);
const wide = view.render();
assert.equal(calls.length, 0);
assert.ok(find(wide, "canvas"));
assert.ok(find(wide, "inspector"));
assert.ok(flatten(wide).includes("W1 ✓ race"));
assert.ok(flatten(wide).includes("W2 ● decompose"));
assert.ok(flatten(wide).includes("W3 ○ audit"));
assert.ok(paths.some(path => path.kind === "stroke" && path.operations.some(op => op[0] === "dash_array")));
assert.ok(paths.some(path => path.kind === "fill"));
const originalLayout = view.layout;
view.snapshot = { ...view.snapshot, revision: "updated",
  nodes: view.snapshot.nodes.map(node => node.id === "task/mod" ? { ...node, status: "verified" } : node) };
const updated = view.render();
assert.equal(view.layout, originalLayout);
updated.on_size_changeValue({ width: 679 }, cx);
const narrow = view.render();
assert.ok(find(narrow, "timeline"));
assert.ok(!find(narrow, "canvas"));
assert.ok(find(narrow, "inspector"));
find(narrow, "node:task/check").on_clickValue({ click_count: 1 }, cx);
assert.ok(flatten(find(view.render(), "inspector")).includes("task/mod · task/cli"));
find(wide, "run/audit").on_clickValue({}, cx);
assert.ok(find(view.render(), "node:run/audit"));
find(wide, "refresh").on_clickValue({}, cx);
view.close();
assert.equal(calls.length, 0);
""")

    def test_formation_layouts(self):
        self.run_js(r"""
const view = new Graph();
view.init({}, cx);
function positions(mode, nodes, edges) {
  const root = node("run/r", "run", null, { formation: mode });
  if (mode === "batch") {
    root.id = "batch/r";
    root.kind = "batch";
  }
  view.snapshot = snapshot(root.kind, "r", mode + "/" + nodes.length, [root, ...nodes], edges);
  view.render();
  return view.layout.positions;
}
const race = positions("race", [
  node("base", "snapshot", "run/r"), node("a", "attempt", "run/r"),
  node("b", "attempt", "run/r"), node("pick", "selection", "run/r"),
], [edge("from_base", "base", "a"), edge("from_base", "base", "b"),
    edge("candidate_result", "a", "pick"), edge("candidate_result", "b", "pick")]);
assert.ok(race.get("base").x < race.get("a").x);
assert.equal(race.get("a").x, race.get("b").x);
assert.ok(race.get("a").x < race.get("pick").x);
const relay = positions("relay", [
  node("run/prior", "run", null), node("checkpoint/prior", "checkpoint", "run/prior"),
  node("first", "attempt", "run/r"), node("next", "checkpoint", "run/r"), node("second", "attempt", "run/r"),
], [edge("consumes", "checkpoint/prior", "first"), edge("produces", "first", "next"), edge("consumes", "next", "second")]);
assert.ok(relay.get("checkpoint/prior").x < relay.get("first").x);
assert.ok(relay.get("first").x < relay.get("next").x && relay.get("next").x < relay.get("second").x);
const pair = positions("pair", [
  node("driver", "attempt", "run/r", { role: "driver" }),
  node("navigator", "attempt", "run/r", { role: "navigator" }),
], [edge("mention", "driver", "navigator"), edge("mention", "navigator", "driver")]);
assert.equal(pair.get("driver").x, pair.get("navigator").x);
assert.ok(pair.get("driver").y < pair.get("navigator").y);
const audit = positions("audit", [
  node("run/prior", "run", null),
  node("frozen", "snapshot", "run/r"), node("audit", "attempt", "run/r"),
  node("mainline", "verdict", "run/prior", { verdict_id: "v1" }),
  node("result", "comparison", "run/r", { mainline_verdict_id: "v1" }),
], [edge("audits", "frozen", "audit"), edge("compares", "mainline", "result")]);
assert.equal(audit.get("mainline").x, audit.get("audit").x);
assert.ok(audit.get("frozen").x < audit.get("audit").x && audit.get("audit").x < audit.get("result").x);
const batch = positions("batch", [
  node("task/a", "task", "batch/r"), node("task/b", "task", "batch/r"),
  node("attempt/a", "attempt", "task/a"), node("attempt/b", "attempt", "task/b"),
], []);
assert.equal(batch.get("attempt/a").x, batch.get("attempt/b").x);
assert.ok(batch.get("batch/r").x < batch.get("attempt/a").x);
assert.equal(view.layout.paths.length, 2);
view.close();
await flush();
""")

    def test_terminal_jump_targets_only_the_exact_live_local_terminal(self):
        self.run_js(r"""
const view = new Graph();
terminals = [
  { address: "t1", state: "running" }, { address: "t10", state: "running" },
  { address: "t2", state: "finished" }, { address: "ssh/t1", state: "running" },
];
panes = [{ terminal: "t10", pane: "active-pane" }, { terminal: "t1", pane: "exact-pane" }];
view.jump({ terminal_id: "t1", host: "local", adapter: "herdr" }, cx);
assert.deepEqual(calls.pop(), ["pane.focus", { pane: "exact-pane" }]);
panes.pop();
view.jump({ terminal_id: "t1" }, cx);
assert.deepEqual(calls.pop(), ["terminal.peek", { terminal: "t1" }]);
for (const data of [{}, { terminal_id: "t" }, { terminal_id: "t2" }, { terminal_id: "ssh/t1" },
    { terminal_id: "t1", host: "remote" }, { terminal_id: "t1", adapter: "headless" }]) {
  view.jump(data, cx);
  assert.equal(calls.length, 0);
  assert.equal(view.warning, "当前节点无可用本机 Herdr 终端（仅只读查看）");
}

const live = new Graph();
live.items = [];
live.snapshot = snapshot("run", "r", "live", [
  node("run/r", "run", null, { formation: "decompose" }),
  node("task/a", "task", "run/r", { layer: 0, terminal_id: "t1", host: "local", adapter: "herdr" }),
  node("task/done", "task", "run/r", { layer: 1, terminal_id: "t2", host: "local", adapter: "herdr" }),
], []);
terminals = [
  { address: "t1", state: "live" },
  { address: "t2", state: "finished" },
];
panes = [{ terminal: "t1", pane: "live-pane" }];
const rendered = live.render();
assert.ok(flatten(rendered).includes("▸ t1"));
assert.ok(flatten(rendered).some(value => typeof value === "string" && value.includes("○ 终端")));
assert.ok(!flatten(rendered).some(value => typeof value === "string" && value.includes("▸ t2")));
live.jump({ terminal_id: "t1", host: "local", adapter: "herdr" }, cx);
assert.deepEqual(calls.pop(), ["pane.focus", { pane: "live-pane" }]);
panes = [];
live.jump({ terminal_id: "t1" }, cx);
assert.deepEqual(calls.pop(), ["terminal.peek", { terminal: "t1" }]);
live.jump({ terminal_id: "t2", host: "local", adapter: "herdr" }, cx);
assert.equal(calls.length, 0);
assert.equal(live.warning, "当前节点无可用本机 Herdr 终端（仅只读查看）");

isChecking = true;
const checked = live.render();
assert.ok(!flatten(checked).some(value => typeof value === "string" && value.includes("▸ t1")));
const before = calls.length;
find(checked, "workers-panel").on_clickValue({}, cx);
assert.equal(calls.length, before);
isChecking = false;
find(live.render(), "workers-panel").on_clickValue({}, cx);
assert.deepEqual(calls.pop(), ["mod.open", { name: "hflow-workers" }]);
assert.ok(flatten(live.render()).includes("▸ t1"));
""")

    def test_refresh_watcher_follow_and_stale_reads(self):
        self.run_js(r"""
const view = new Graph();
const a = { kind: "run", id: "a/slash!" };
const b = { kind: "batch", id: "b" };
const runA = snapshot("run", a.id, "a", [node("run/a%2Fslash%21", "run", null)]);
const batchB = snapshot("batch", b.id, "b", [node("batch/b", "batch", null)]);
const indexName = viz + "/index.json";
const index = JSON.stringify({ items: [a, b], active_run_id: a.id, active_batch_id: b.id });
files.set(indexName, index);
files.set(viz + "/runs/a%2Fslash%21.json", JSON.stringify(runA));
files.set(viz + "/batches/b.json", JSON.stringify(batchB));

view.init({}, cx);
await flush();
assert.equal(view.snapshot.revision, "a");
assert.equal(view.sync, "LIVE");
const poll = timers.find(timer => timer.kind === "every");
assert.equal(poll.ms, 5000);
const prior = notifications;
poll.fire();
await flush();
assert.equal(notifications, prior);
isVisible = false;
const priorCalls = calls.length;
poll.fire();
assert.equal(calls.length, priorCalls);
isVisible = true;

watchers.at(-1).resolve([indexName, viz + "/batches/b.json"]);
await flush();
const firstDebounce = timers.at(-1);
assert.equal(firstDebounce.ms, 200);
watchers.at(-1).resolve([indexName]);
await flush();
assert.equal(firstDebounce.cancelled, true);
timers.at(-1).fire();
await flush();
assert.equal(view.snapshot.revision, "b");

let releaseOldRead;
readOverride = name => name === indexName ? new Promise(resolve => { releaseOldRead = resolve; }) : undefined;
poll.fire();
await flush();
readOverride = null;
view.selectScope(a, cx);
await flush();
assert.equal(view.snapshot.revision, "a");
assert.equal(view.follow, false);
releaseOldRead(index);
await flush();
assert.equal(view.snapshot.revision, "a");
view.toggleFollow(cx);
await flush();
assert.equal(view.snapshot.revision, "b");

files.clear();
poll.fire();
await flush();
assert.equal(view.sync, "STALE");
assert.equal(calls.filter(([name]) => name === "exec").length, 0);
cliResult = { code: 0, stdout: JSON.stringify(snapshot("repo", "/repo with spaces", "repo", runA.nodes)) };
view.reload(cx, { manual: true });
await flush();
assert.equal(view.snapshot.revision, "repo");
assert.deepEqual(calls.filter(([name]) => name === "exec"),
  [["exec", "hflow", ["graph", "--repo", "/repo with spaces", "--json"]]]);
watchers.at(-1).resolve([indexName]);
await flush();
const pendingDebounce = timers.at(-1);
const pendingWatch = watchers.at(-1);
view.close();
assert.equal(poll.cancelled, true);
assert.equal(pendingDebounce.cancelled, true);
assert.equal(pendingWatch.cancelled, true);
""")


if __name__ == "__main__":
    unittest.main()
