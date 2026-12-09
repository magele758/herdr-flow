import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
MOD = ROOT / "mods" / "hflow-workers"

# Exercise the JavaScript callbacks in Node VM without mutating ~/.config/herdr-app.
# Native GPUI validation runs separately via `herdr-app check` in a temp directory.
JS_HOST = r"""
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { SourceTextModule, SyntheticModule } from "node:vm";

const calls = [];
let isChecking = false;
let currentProps = {};
let mockSpaces = [];
let mockPanes = [];
let mockAgents = [];
let mockTerminals = [];
let mockFocused = null;
let notifications = 0;

function element(kind) {
  const properties = { kind, contents: [], mouseDown: {}, extra: {} };
  return new Proxy(properties, {
    get(target, key) {
      if (key in target) return target[key];
      return (...values) => {
        if (key === "child") target.contents.push(values[0]);
        else if (key === "children") target.contents.push(...values[0]);
        else if (key === "when") {
          if (values[0]) values[1](target.el);
        } else if (key === "on_mouse_down") {
          target.mouseDown[values[0]] = values[1];
        } else if (key === "frames") {
          target.framesArgs = values;
        } else {
          target[key + "Value"] = values[0];
        }
        return target.el;
      };
    },
    set(target, key, value) {
      target[key] = value;
      return true;
    },
  });
}

function ui(kind, meta = {}) {
  const value = element(kind);
  Object.assign(value, meta);
  value.el = value;
  return value;
}

function sideEffect(...args) {
  assert.equal(isChecking, false, args[0] + " during Herdr check");
  calls.push(args);
}

function makeCx() {
  return {
    stopped: false,
    notify() { notifications++; },
    stop_propagation() { this.stopped = true; },
  };
}

const cx = makeCx();

const herdr = {
  agents: () => mockAgents,
  checking: () => isChecking,
  closeOverlay: (id) => { sideEffect("closeOverlay", id); return null; },
  focused: () => mockFocused,
  openOverlay: (spec) => { sideEffect("openOverlay", spec); return "ov-opened"; },
  panes: () => mockPanes,
  props: () => currentProps,
  run: (command, args) => { sideEffect("run", command, args); return null; },
  spaces: () => mockSpaces,
  terminals: () => mockTerminals,
  theme: () => new Proxy({}, { get: (_, key) => ({
    blocked: "#ef4444",
    working: "#3b82f6",
    done: "#22c55e",
    idle: "#94a3b8",
    accent: "#60a5fa",
  }[key] ?? String(key)) }),
};

const bindings = {
  "gpui-kit": {
    View: class {},
    div: () => ui("div"),
    image: (src) => ui("image", { src }),
    svg: (src) => ui("svg", { src }),
  },
  "gpui-base": {
    Button: { new: (id) => ui("button").id(id) },
    h_flex: () => ui("row"),
    v_flex: () => ui("column"),
  },
  herdr,
};

const source = new SourceTextModule(readFileSync(process.argv[2], "utf8"));
await source.link((name) => {
  assert.ok(name in bindings, "Unexpected module import: " + name);
  return new SyntheticModule(Object.keys(bindings[name]), function () {
    for (const [key, value] of Object.entries(bindings[name])) this.setExport(key, value);
  });
});
await source.evaluate();
const WorkersView = source.namespace.default;

const flatten = (node) => {
  if (node == null) return [];
  if (typeof node === "string") return [node];
  return [node, ...(node.contents ?? []).flatMap(flatten)];
};
const find = (tree, id) => flatten(tree).find((el) => typeof el !== "string" && el.idValue === id);
const findAll = (tree, pred) => flatten(tree).filter((el) => typeof el !== "string" && pred(el));
const click = (el, event = {}) => {
  assert.ok(el, "Expected element to click");
  assert.equal(typeof el.on_clickValue, "function", "Expected clickable element: " + el.idValue);
  const localCx = makeCx();
  el.on_clickValue(event, localCx);
  return localCx;
};
const mouseDownLeft = (el, event = {}) => {
  assert.ok(el, "Expected element for left mouse down");
  const handler = el.mouseDown?.left;
  assert.equal(typeof handler, "function", "Expected on_mouse_down('left') on " + el.idValue);
  const localCx = makeCx();
  handler(event, localCx);
  return localCx;
};
"""


class HerdrWorkersModTest(unittest.TestCase):
    def test_manifest_schema(self):
        manifest = json.loads((MOD / "mod.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["place"], "none")
        self.assertEqual(manifest["title"], "HFlow Workers")
        self.assertEqual(manifest["overlay"], {"kind": "window", "width": 380, "height": 520})
        self.assertEqual(len(manifest["palette"]), 1)
        entry = manifest["palette"][0]
        self.assertEqual(entry["title"], "HFlow Workers (隐藏子 Agent 面板)")
        self.assertEqual(entry["command"], "mod.open")
        self.assertEqual(entry["args"], {"name": "hflow-workers"})
        for word in ("hflow", "workers", "subagent", "hidden", "panel", "terminal"):
            self.assertIn(word, entry["words"].split())

    def test_source_imports_and_safety_constraints(self):
        source = (MOD / "main.js").read_text(encoding="utf-8")
        allowed_imports = {
            "gpui-kit": {"View", "div", "image", "svg"},
            "gpui-base": {"Button", "h_flex", "v_flex"},
            "herdr": {
                "agents", "checking", "closeOverlay", "focused", "openOverlay",
                "panes", "props", "run", "spaces", "terminals", "theme",
            },
        }
        found_imports = re.findall(r'import\s*\{([^}]+)\}\s*from\s*"([^"]+)"', source)
        self.assertEqual({mod for _, mod in found_imports}, set(allowed_imports))
        for symbols, mod in found_imports:
            names = {s.strip() for s in symbols.split(",") if s.strip()}
            self.assertEqual(names, allowed_imports[mod])

        self.assertIn("checking()", source)
        self.assertIn('on_mouse_down("left"', source)
        self.assertIn("stop_propagation()", source)
        self.assertEqual(
            set(re.findall(r'\brun\("([^"]+)"', source)),
            {"terminal.peek", "terminal.keep", "pane.focus", "space.select"},
        )
        self.assertNotRegex(source, r"\b(?:exec|hc|writeTextFile|setTimeout|setInterval|timer\.every)\b")

    @unittest.skipUnless(shutil.which("herdr-app"), "herdr-app is unavailable")
    def test_native_check(self):
        # Keep SDK files generated by `herdr-app check` out of the repo checkout.
        with tempfile.TemporaryDirectory() as root:
            relative = Path("mods") / MOD.name
            target = Path(root) / relative
            target.mkdir(parents=True)
            for filename in ("mod.json", "main.js"):
                shutil.copyfile(MOD / filename, target / filename)
            result = subprocess.run(
                ["herdr-app", "check", str(relative)],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=30,
            )
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertNotRegex(output, r"(?im)\bwarn(?:ing)?\b")

    def run_js(self, code):
        node_binary = shutil.which("node")
        if not node_binary:
            self.skipTest("Node.js is unavailable for JavaScript behavior tests")
        result = subprocess.run(
            [
                node_binary,
                "--experimental-vm-modules",
                "--no-warnings",
                "--input-type=module",
                "-",
                str(MOD / "main.js"),
            ],
            input=JS_HOST + code,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_check_fixture_renders_all_modes_with_zero_side_effects(self):
        self.run_js(r"""
isChecking = true;

// 1. Default dock mode renders rich deterministic fixture with urgency order & zero side effects.
currentProps = { overlay: "ov-check-dock" };
const dockView = new WorkersView();
dockView.init(currentProps, cx);
const dockTree = dockView.render();
assert.equal(calls.length, 0);
assert.ok(find(dockTree, "hflow-workers-dock"));
assert.ok(find(dockTree, "dock-open-stage"));
assert.ok(find(dockTree, "dock-open-quad"));

const dockRowIds = findAll(dockTree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue);
assert.deepEqual(dockRowIds, ["worker-t2", "worker-t3", "worker-t4", "worker-t5"]);
assert.equal(find(dockTree, "worker-t1"), undefined);
assert.equal(find(dockTree, "worker-t99"), undefined);

// Clicking every action in checking() mode triggers zero host side effects.
click(find(dockTree, "worker-t2"));
click(find(dockTree, "peek-t2"));
click(find(dockTree, "keep-t2"));
click(find(dockTree, "dock-open-stage"));
click(find(dockTree, "dock-open-quad"));
click(find(dockTree, "dock-close"));
assert.equal(calls.length, 0);

// 2. Sidebar mode in checking().
currentProps = { mode: "sidebar", active: "t2", terminals: ["t2", "t3"], grid: "quad", overlay: "ov-check-stage" };
const sidebarView = new WorkersView();
sidebarView.init(currentProps, cx);
const sidebarTree = sidebarView.render();
assert.ok(find(sidebarTree, "hflow-workers-sidebar"));
click(find(sidebarTree, "sidebar-worker-t3"));
click(find(sidebarTree, "sidebar-grid-single"));
click(find(sidebarTree, "sidebar-close"));
assert.equal(calls.length, 0);

// 3. Topbar single & tile modes in checking().
currentProps = { mode: "topbar", terminal: "t2", grid: "single", tile: false, overlay: "ov-check-stage" };
const topbarView = new WorkersView();
topbarView.init(currentProps, cx);
const topbarTree = topbarView.render();
assert.ok(find(topbarTree, "hflow-workers-topbar"));
click(find(topbarTree, "topbar-grid-toggle"));
click(find(topbarTree, "topbar-peek-t2"));
click(find(topbarTree, "topbar-keep-t2"));
click(find(topbarTree, "topbar-close"));
assert.equal(calls.length, 0);

currentProps = { mode: "topbar", terminal: "t3", grid: "quad", tile: true, overlay: "ov-check-stage" };
const tileView = new WorkersView();
tileView.init(currentProps, cx);
const tileTree = tileView.render();
assert.ok(find(tileTree, "hflow-workers-tile-topbar-t3"));
click(find(tileTree, "topbar-expand-t3"));
assert.equal(calls.length, 0);
""")

    def test_worker_discovery_status_ancestor_space_and_urgency_sorting(self):
        self.run_js(r"""
mockSpaces = [
  { id: "sp-a", name: "alpha", active: true, machine: null, tabs: [{ id: "tab-a" }] },
  { id: "sp-b", name: "beta", active: false, machine: null, tabs: [{ id: "tab-b" }] },
];
mockPanes = [
  { pane: "p-lead", terminal: "t-lead", tab: "tab-a" },
  { pane: "p-kept", terminal: "t-done", tab: "tab-a" },
];
mockAgents = [
  { address: "t-done", pane: "p-kept", space: "sp-a", status: "done" },
  { address: "t-agent-blocked", pane: "p-ab", space: "sp-a", status: "blocked" },
];
mockTerminals = [
  // Non-worker root terminal (should be ignored)
  { address: "t-lead", name: "orchestrator", state: "live", status: "working", parent: null },
  // Dead workers (should be ignored)
  { address: "t-dead-1", name: "hf-exited", state: "exited", status: "blocked", parent: "t-lead" },
  { address: "t-dead-2", name: "hf-finished", state: "finished", status: "done", parent: "t-lead" },
  // Live workers across state='live' and state='running'
  { address: "t-idle", name: "idle-worker", state: "live", status: "idle", parent: "t-lead" },
  { address: "t-done", name: "done-worker", state: "running", status: "idle", parent: "t-lead" },
  {
    address: "t-work-b",
    name: "work-b",
    state: "running",
    status: "working",
    parent: "t-lead",
    program: { key: "claude", name: "Claude", icon: "icons/claude.svg", tint: true },
  },
  // Multi-hop grandchild worker: t-grand -> t-work-b -> t-lead -> p-lead -> tab-a -> sp-a
  {
    address: "t-grand",
    name: "grandchild",
    state: "live",
    status: "working",
    parent: "t-work-b",
    program: { key: "codex", name: "Codex", icon: "icons/codex.png", tint: false },
  },
  // Agent reports blocked while raw terminal reports working
  { address: "t-agent-blocked", name: "agent-blocked", state: "live", status: "working", parent: "t-lead" },
  // Raw terminal status='error' normalizes to blocked
  { address: "t-err", name: "err-worker", state: "live", status: "error", parent: "t-lead" },
  // Detached hf-* worker without parent (included via /^hf-/)
  { address: "t-hf", name: "hf-detached", state: "live", status: "idle", parent: null },
  // Cyclic parents must not hang
  { address: "t-cyc-1", name: "cyc-1", state: "live", status: "idle", parent: "t-cyc-2" },
  { address: "t-cyc-2", name: "cyc-2", state: "live", status: "idle", parent: "t-cyc-1" },
];
mockFocused = { space: "sp-a", tab: "tab-a", pane: "p-lead", terminal: "t-lead" };
currentProps = { scope: "all", overlay: "ov-1" };

const view = new WorkersView();
view.init(currentProps, cx);
const tree = view.render();

const rowIds = findAll(tree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue);
assert.deepEqual(rowIds, [
  "worker-t-agent-blocked",
  "worker-t-err",
  "worker-t-grand",
  "worker-t-work-b",
  "worker-t-done",
  "worker-t-cyc-1",
  "worker-t-cyc-2",
  "worker-t-hf",
  "worker-t-idle",
]);

// Verify both svg (tint=true) and image (tint=false) icon branches were rendered.
const svgs = findAll(tree, (el) => el.kind === "svg").map((el) => el.src);
const imgs = findAll(tree, (el) => el.kind === "image").map((el) => el.src);
assert.deepEqual(svgs, ["icons/claude.svg"]);
assert.deepEqual(imgs, ["icons/codex.png"]);

// Verify grandchild resolved ancestor space 'alpha' and parent name 'work-b'.
const grandText = flatten(find(tree, "worker-t-grand")).filter((v) => typeof v === "string").join(" ");
assert.ok(grandText.includes("alpha"), "Expected ancestor space alpha in: " + grandText);
assert.ok(grandText.includes("from work-b"), "Expected parent name in: " + grandText);

// Verify hidden vs kept labels.
assert.ok(flatten(find(tree, "keep-t-work-b")).includes("↗ Tab"));
assert.ok(flatten(find(tree, "keep-t-done")).includes("↗ 聚焦"));
""")

    def test_scope_filtering_defaults_and_toggle(self):
        self.run_js(r"""
mockSpaces = [
  { id: "sp-1", name: "repo-one", active: true, machine: null, tabs: [{ id: "tab-1" }] },
  { id: "sp-2", name: "repo-two", active: false, machine: null, tabs: [{ id: "tab-2" }] },
];
mockPanes = [
  { pane: "p1", terminal: "t1", tab: "tab-1" },
  { pane: "p2", terminal: "t2", tab: "tab-2" },
];
mockTerminals = [
  { address: "t1", name: "lead-1", state: "live", parent: null },
  { address: "t2", name: "lead-2", state: "live", parent: null },
  { address: "w1", name: "hf-one", state: "live", status: "working", parent: "t1" },
  { address: "w2", name: "hf-two", state: "live", status: "blocked", parent: "t2" },
];
mockFocused = { space: "sp-1", tab: "tab-1" };
currentProps = { overlay: "ov-dock" };

// Active space has w1 -> defaults to 'space', showing only w1.
const view = new WorkersView();
view.init(currentProps, cx);
let tree = view.render();
assert.deepEqual(
  findAll(tree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue),
  ["worker-w1"],
);
// Only 1 worker in active space -> 2x2 button not shown yet.
assert.equal(find(tree, "dock-open-quad"), undefined);

// Toggle to 'all' -> shows w2 (blocked) then w1 (working), and enables 2x2 button.
click(find(tree, "dock-scope-all"));
tree = view.render();
assert.deepEqual(
  findAll(tree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue),
  ["worker-w2", "worker-w1"],
);
assert.ok(find(tree, "dock-open-quad"));

// Toggle back to 'space'.
click(find(tree, "dock-scope-space"));
tree = view.render();
assert.deepEqual(
  findAll(tree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue),
  ["worker-w1"],
);

// When active space has NO workers, default auto scope falls back to 'all'.
mockTerminals = [
  { address: "t1", name: "lead-1", state: "live", parent: null },
  { address: "t2", name: "lead-2", state: "live", parent: null },
  { address: "w2", name: "hf-two", state: "live", status: "working", parent: "t2" },
];
const viewAuto = new WorkersView();
viewAuto.init({}, cx);
tree = viewAuto.render();
assert.deepEqual(
  findAll(tree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue),
  ["worker-w2"],
);

// Explicit scope='space' with 0 workers in active space shows empty state + '查看全部' recovery button.
currentProps = { scope: "space" };
const viewExplicit = new WorkersView();
viewExplicit.init(currentProps, cx);
tree = viewExplicit.render();
assert.ok(find(tree, "dock-empty"));
click(find(tree, "dock-show-all"));
tree = viewExplicit.render();
assert.deepEqual(
  findAll(tree, (el) => /^worker-/.test(el.idValue ?? "")).map((el) => el.idValue),
  ["worker-w2"],
);
""")

    def test_dock_stage_opening_and_drag_stop_propagation(self):
        self.run_js(r"""
mockSpaces = [{ id: "sp-1", name: "main", active: true, machine: null, tabs: [{ id: "tab-1" }] }];
mockPanes = [{ pane: "p1", terminal: "t1", tab: "tab-1" }];
mockTerminals = [
  { address: "t1", name: "lead", state: "live", parent: null },
  { address: "t2", name: "hf-a", state: "live", status: "blocked", parent: "t1" },
  { address: "t3", name: "hf-b", state: "live", status: "working", parent: "t1" },
];
mockFocused = { space: "sp-1", tab: "tab-1" };
currentProps = { overlay: "ov-dock" };

const view = new WorkersView();
view.init(currentProps, cx);
const tree = view.render();

// Header container itself does NOT stop left mouse-down so dragging the header moves the window.
assert.equal(find(tree, "dock-header").mouseDown.left, undefined);

// Every control button & row stops left mouse-down propagation.
for (const id of ["dock-close", "dock-scope-space", "dock-scope-all", "dock-open-stage", "dock-open-quad", "worker-t3", "peek-t3", "keep-t3"]) {
  const mcx = mouseDownLeft(find(tree, id));
  assert.equal(mcx.stopped, true, "Expected stop_propagation on " + id);
}

// Clicking worker-t3 opens Stage Live Window on t3.
click(find(tree, "worker-t3"));
assert.equal(calls.length, 1);
const [kind, spec] = calls.pop();
assert.equal(kind, "openOverlay");
assert.equal(spec.kind, "window");
assert.equal(spec.key, "hflow-workers-stage");
assert.equal(spec.width, 980);
assert.equal(spec.height, 600);
assert.equal(spec.layout.type, "row");
assert.deepEqual(spec.layout.divider, { width: 1, color: "border" });
const [sidebar, stage] = spec.layout.children;
assert.equal(sidebar.size.px, 240);
assert.equal(sidebar.content.mod, "hflow-workers");
assert.equal(sidebar.content.props.mode, "sidebar");
assert.equal(sidebar.content.props.active, "t3");
assert.equal(sidebar.content.props.grid, "single");
assert.equal(stage.type, "column");
assert.equal(stage.children[0].size.px, 34);
assert.equal(stage.children[0].content.mod, "hflow-workers");
assert.equal(stage.children[0].content.props.mode, "topbar");
assert.equal(stage.children[0].content.props.terminal, "t3");
assert.equal(stage.children[0].content.props.tile, false);
assert.deepEqual(stage.children[1].content, { terminal: "t3" });

// Clicking '实况分栏' opens stage on first (most urgent: t2) worker.
click(find(tree, "dock-open-stage"));
const [, stageFirst] = calls.pop();
assert.equal(stageFirst.key, "hflow-workers-stage");
assert.deepEqual(stageFirst.layout.children[1].children[1].content, { terminal: "t2" });
""")

    def test_sidebar_switches_workers_in_place_and_closes(self):
        self.run_js(r"""
mockSpaces = [
  { id: "sp-1", name: "main", active: true, machine: null, tabs: [{ id: "tab-1" }] },
  { id: "sp-2", name: "other", active: false, machine: null, tabs: [{ id: "tab-2" }] },
];
mockPanes = [
  { pane: "p1", terminal: "t1", tab: "tab-1" },
  { pane: "p2", terminal: "t9", tab: "tab-2" },
];
mockTerminals = [
  { address: "t1", name: "lead-1", state: "live", parent: null },
  { address: "t9", name: "lead-2", state: "live", parent: null },
  { address: "t2", name: "hf-alpha", state: "live", status: "blocked", parent: "t1" },
  { address: "t3", name: "hf-beta", state: "live", status: "working", parent: "t1" },
  { address: "t10", name: "hf-other", state: "live", status: "working", parent: "t9" },
];
mockFocused = { space: "sp-1", tab: "tab-1" };
currentProps = { mode: "sidebar", active: "t2", terminals: ["t2"], grid: "single", overlay: "ov-stage-42" };

const view = new WorkersView();
view.init(currentProps, cx);
let tree = view.render();

// Active worker row uses selected highlight.
assert.equal(find(tree, "sidebar-worker-t2").bgValue, "selected");
assert.notEqual(find(tree, "sidebar-worker-t3").bgValue, "selected");

// Clicking t3 replaces the same stage window key IN PLACE with { terminal: 't3' }.
click(find(tree, "sidebar-worker-t3"));
const [callName, spec] = calls.pop();
assert.equal(callName, "openOverlay");
assert.equal(spec.kind, "window");
assert.equal(spec.key, "hflow-workers-stage");
assert.equal(spec.layout.children[0].content.props.active, "t3");
assert.deepEqual(spec.layout.children[1].children[1].content, { terminal: "t3" });

// Switching scope to 'all' inside sidebar and clicking t10 carries scope='all' to replacement overlay.
click(find(tree, "sidebar-scope-all"));
tree = view.render();
assert.ok(find(tree, "sidebar-worker-t10"));
click(find(tree, "sidebar-worker-t10"));
const [, otherSpec] = calls.pop();
assert.equal(otherSpec.key, "hflow-workers-stage");
assert.equal(otherSpec.layout.children[0].content.props.scope, "all");
assert.equal(otherSpec.layout.children[1].children[0].content.props.scope, "all");
assert.deepEqual(otherSpec.layout.children[1].children[1].content, { terminal: "t10" });

// Clicking '✕ 隐藏' closes the stage overlay.
assert.equal(mouseDownLeft(find(tree, "sidebar-close")).stopped, true);
click(find(tree, "sidebar-close"));
assert.deepEqual(calls.pop(), ["closeOverlay", "ov-stage-42"]);
""")

    def test_quad_2x2_grid_layout_and_tile_expand(self):
        self.run_js(r"""
mockSpaces = [{ id: "sp-1", name: "main", active: true, machine: null, tabs: [{ id: "tab-1" }] }];
mockPanes = [{ pane: "p1", terminal: "t1", tab: "tab-1" }];
mockTerminals = [
  { address: "t1", name: "lead", state: "live", parent: null },
  { address: "t2", name: "hf-1", state: "live", status: "blocked", parent: "t1" },
  { address: "t3", name: "hf-2", state: "live", status: "working", parent: "t1" },
  { address: "t4", name: "hf-3", state: "live", status: "working", parent: "t1" },
  { address: "t5", name: "hf-4", state: "live", status: "done", parent: "t1" },
  { address: "t6", name: "hf-5", state: "live", status: "idle", parent: "t1" },
];
mockFocused = { space: "sp-1", tab: "tab-1" };

// 1. Open 2x2 quad from sidebar with active='t5' -> puts t5 FIRST, caps at 4 cells in column of 2 rows.
currentProps = { mode: "sidebar", active: "t5", terminals: ["t5"], grid: "single", overlay: "ov-stage" };
const sidebar = new WorkersView();
sidebar.init(currentProps, cx);
click(find(sidebar.render(), "sidebar-grid-quad"));

const [callName, spec] = calls.pop();
assert.equal(callName, "openOverlay");
assert.equal(spec.kind, "window");
assert.equal(spec.key, "hflow-workers-stage");
const [sideBlock, quadBlock] = spec.layout.children;
assert.equal(sideBlock.content.props.grid, "quad");
assert.deepEqual(sideBlock.content.props.terminals, ["t5", "t2", "t3", "t4"]);

assert.equal(quadBlock.type, "column");
assert.equal(quadBlock.children.length, 2);
assert.equal(quadBlock.children[0].type, "row");
assert.equal(quadBlock.children[1].type, "row");

const cells = [...quadBlock.children[0].children, ...quadBlock.children[1].children];
assert.equal(cells.length, 4);
const cellTerminals = cells.map((cell) => {
  assert.equal(cell.type, "column");
  assert.equal(cell.children[0].size.px, 30);
  assert.equal(cell.children[0].content.mod, "hflow-workers");
  assert.equal(cell.children[0].content.props.mode, "topbar");
  assert.equal(cell.children[0].content.props.tile, true);
  assert.equal(cell.children[0].content.props.grid, "quad");
  assert.equal(cell.children[0].content.props.terminal, cell.children[1].content.terminal);
  return cell.children[1].content.terminal;
});
assert.deepEqual(cellTerminals, ["t5", "t2", "t3", "t4"]);

// 2. Test 2-worker quad layout: still a column of 2 rows with 1 cell each.
mockTerminals = [
  { address: "t1", name: "lead", state: "live", parent: null },
  { address: "t2", name: "hf-1", state: "live", status: "working", parent: "t1" },
  { address: "t3", name: "hf-2", state: "live", status: "working", parent: "t1" },
];
currentProps = { overlay: "ov-dock" };
const dock = new WorkersView();
dock.init(currentProps, cx);
click(find(dock.render(), "dock-open-quad"));
const [, quad2] = calls.pop();
const q2 = quad2.layout.children[1];
assert.equal(q2.type, "column");
assert.equal(q2.children.length, 2);
assert.equal(q2.children[0].type, "row");
assert.equal(q2.children[1].type, "row");
assert.equal(q2.children[0].children.length, 1);
assert.equal(q2.children[1].children.length, 1);

// 3. Topbar tile mode '放大' focuses that worker in 1-pane stage.
currentProps = { mode: "topbar", terminal: "t3", grid: "quad", tile: true, overlay: "ov-stage" };
const tileBar = new WorkersView();
tileBar.init(currentProps, cx);
const tileTree = tileBar.render();
assert.equal(find(tileTree, "topbar-close"), undefined);
assert.equal(mouseDownLeft(find(tileTree, "topbar-expand-t3")).stopped, true);
click(find(tileTree, "topbar-expand-t3"));
const [, expanded] = calls.pop();
assert.equal(expanded.key, "hflow-workers-stage");
assert.equal(expanded.layout.children[0].content.props.grid, "single");
assert.equal(expanded.layout.children[0].content.props.active, "t3");
assert.deepEqual(expanded.layout.children[1].children[1].content, { terminal: "t3" });

// 4. Main topbar (tile=false) switches to 2x2 and has close button.
currentProps = { mode: "topbar", terminal: "t3", grid: "single", tile: false, overlay: "ov-stage-main" };
const mainBar = new WorkersView();
mainBar.init(currentProps, cx);
const mainTree = mainBar.render();
click(find(mainTree, "topbar-grid-toggle"));
const [, toQuad] = calls.pop();
assert.equal(toQuad.layout.children[0].content.props.grid, "quad");
click(find(mainTree, "topbar-close"));
assert.deepEqual(calls.pop(), ["closeOverlay", "ov-stage-main"]);
""")

    def test_peek_keep_focus_remote_space_and_close_actions(self):
        self.run_js(r"""
mockSpaces = [
  { id: "sp-local", name: "local", active: true, machine: null, tabs: [{ id: "tab-local" }] },
  { id: "vps/sp-remote", name: "remote-work", active: false, machine: "vps", tabs: [{ id: "vps/tab-1" }] },
];
mockPanes = [
  { pane: "p-lead", terminal: "t1", tab: "tab-local" },
  { pane: "p-kept", terminal: "t3", tab: "tab-local" },
  { pane: "vps/p-lead", terminal: "vps/t1", tab: "vps/tab-1" },
];
mockTerminals = [
  { address: "t1", name: "lead", state: "live", parent: null },
  { address: "t2", name: "hf-hidden", state: "live", status: "working", parent: "t1" },
  { address: "t3", name: "hf-kept", state: "live", status: "done", parent: "t1" },
  { address: "vps/t1", name: "remote-lead", state: "live", parent: null },
  { address: "vps/t9", name: "hf-remote", state: "live", status: "blocked", parent: "vps/t1" },
];
mockFocused = { space: "sp-local", tab: "tab-local" };
currentProps = { scope: "all", overlay: "ov-dock-9" };

const dock = new WorkersView();
dock.init(currentProps, cx);
const tree = dock.render();

// Peek stops click propagation and calls terminal.peek.
const peekCx = click(find(tree, "peek-t2"));
assert.equal(peekCx.stopped, true);
assert.deepEqual(calls.pop(), ["run", "terminal.peek", { terminal: "t2" }]);

// Keep on local hidden worker calls terminal.keep with place='tab' (no unnecessary space.select).
const keepCx = click(find(tree, "keep-t2"));
assert.equal(keepCx.stopped, true);
assert.deepEqual(calls.pop(), ["run", "terminal.keep", { terminal: "t2", place: "tab" }]);
assert.equal(calls.length, 0);

// Focus on worker with an existing pane calls pane.focus with its pane id.
click(find(tree, "keep-t3"));
assert.deepEqual(calls.pop(), ["run", "pane.focus", { pane: "p-kept" }]);

// Keep on remote hidden worker selects matching remote machine space first, then calls terminal.keep.
click(find(tree, "keep-vps/t9"));
assert.deepEqual(calls, [
  ["run", "space.select", { id: "vps/sp-remote" }],
  ["run", "terminal.keep", { terminal: "vps/t9", place: "tab" }],
]);
calls.length = 0;

// Dock close calls closeOverlay with props().overlay.
click(find(tree, "dock-close"));
assert.deepEqual(calls.pop(), ["closeOverlay", "ov-dock-9"]);

// Topbar Peek & Keep work identically.
currentProps = { mode: "topbar", terminal: "t2", grid: "single", tile: false, overlay: "ov-stage-9" };
const bar = new WorkersView();
bar.init(currentProps, cx);
const barTree = bar.render();
click(find(barTree, "topbar-peek-t2"));
assert.deepEqual(calls.pop(), ["run", "terminal.peek", { terminal: "t2" }]);
click(find(barTree, "topbar-keep-t2"));
assert.deepEqual(calls.pop(), ["run", "terminal.keep", { terminal: "t2", place: "tab" }]);
""")


if __name__ == "__main__":
    unittest.main()
