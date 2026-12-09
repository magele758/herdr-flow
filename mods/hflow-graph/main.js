import { View, div, PathBuilder } from "gpui-kit";
import { Button, h_flex, v_flex } from "gpui-base";
import {
  checking, exec, focused, home, panes, readTextFile, run, spaces, terminals,
  theme, watchFolder, window as herdrWindow,
} from "herdr";

const NARROW = 680;
const CARD = { width: 186, height: 80, stepX: 244, stepY: 104, margin: 24 };
const DASHED = new Set(["mention", "consumes", "compares"]);
const UNAVAILABLE = "当前节点无可用本机 Herdr 终端（仅只读查看）";
const MISSING = "暂无可读快照。启动 Herdr Flow 后会自动同步，也可以点击「刷新」读取当前仓库。";

const FIXTURE = {
  schema_version: 1,
  scope: { kind: "run", id: "build" },
  revision: "fixture",
  event_cursors: { build: 2 },
  nodes: [
    { id: "run/race", kind: "run", label: "探索路线", status: "completed", data: { formation: "race" } },
    { id: "run/build", kind: "run", label: "实现与联调", status: "running", data: {
      formation: "decompose", recent_events: [{ seq: 2, type: "job.started", summary: "客户端实现开始" }],
    } },
    { id: "run/audit", kind: "run", label: "最终审计", status: "planned", data: { formation: "audit" } },
    { id: "task/schema", owner: "run/build", kind: "task", label: "快照契约", status: "verified", data: { layer: 0 } },
    { id: "task/mod", owner: "run/build", kind: "task", label: "原生客户端", status: "running", data: {
      layer: 1, runner: "codex", host: "local", branch: "feature/viz", allowed_paths: ["mods/hflow-graph/**"], verify_status: "not_run",
    } },
    { id: "task/cli", owner: "run/build", kind: "task", label: "终端客户端", status: "running", data: { layer: 1, runner: "claude" } },
    { id: "task/check", owner: "run/build", kind: "task", label: "联调校验", status: "blocked", data: { layer: 2, blocked_by: ["task/mod", "task/cli"] } },
  ],
  edges: [
    { id: "handoff/1", kind: "continues", from: "run/race", to: "run/build", data: { provenance: "sha_handoff", subject_sha: "a1b2c3d4" } },
    { id: "handoff/2", kind: "continues", from: "run/build", to: "run/audit", data: { provenance: "verdict", ref_id: "build-verified" } },
    { id: "e/1", kind: "depends_on", from: "task/schema", to: "task/mod" },
    { id: "e/2", kind: "depends_on", from: "task/schema", to: "task/cli" },
    { id: "e/3", kind: "depends_on", from: "task/mod", to: "task/check" },
    { id: "e/4", kind: "depends_on", from: "task/cli", to: "task/check" },
    { id: "e/5", kind: "mention", from: "task/mod", to: "task/cli" },
  ],
};

function statusTone(status) {
  if (/^(completed|delivered|verified|accepted|integrated|pass|match_pass|best|unique_pass|ready|done)$/i.test(status)) return "done";
  if (/^(running|working|preflight|claimed)$/i.test(status)) return "working";
  if (/^(blocked|failed|error|timeout|mismatch|match_fail|fail|stale)/i.test(status)) return "blocked";
  return "muted";
}

function scopeKey(scope) {
  return scope ? JSON.stringify([scope.kind, scope.id]) : "";
}

function encodedId(id) {
  return encodeURIComponent(id).replace(/[!'()*]/g, char => "%" + char.charCodeAt(0).toString(16).toUpperCase());
}

function snapshotPath(scope) {
  return `${scope.kind === "batch" ? "batches" : "runs"}/${encodedId(scope.id)}.json`;
}

function indexItems(index) {
  return (Array.isArray(index?.items) ? index.items : []).filter(item =>
    (item?.kind === "run" || item?.kind === "batch") && typeof item.id === "string" && item.id.length &&
    item.id !== "." && item.id !== "..");
}

function graphSnapshot(snapshot) {
  if (snapshot?.schema_version !== 1 || typeof snapshot.revision !== "string" ||
      !["run", "batch", "repo"].includes(snapshot.scope?.kind) || typeof snapshot.scope.id !== "string" ||
      !Array.isArray(snapshot.nodes) || !Array.isArray(snapshot.edges) ||
      snapshot.nodes.some(node => typeof node?.id !== "string" || typeof node.kind !== "string" ||
        typeof node.label !== "string" || typeof node.status !== "string") ||
      snapshot.edges.some(edge => typeof edge?.id !== "string" || typeof edge.kind !== "string" ||
        typeof edge.from !== "string" || typeof edge.to !== "string")) {
    throw new Error("快照不是有效的 GraphSnapshot v1");
  }
  return snapshot;
}

function modeOf(node) {
  return node?.data?.formation ?? node?.data?.mode ?? (node?.kind === "batch" ? "batch" : "solo");
}

function orderGraph(nodes, edges) {
  const byId = new Map(nodes.map(node => [node.id, node]));
  const successors = new Map(nodes.map(node => [node.id, []]));
  const incoming = new Map(nodes.map(node => [node.id, 0]));
  const ranks = new Map(nodes.map(node => [node.id, 0]));
  for (const edge of edges) {
    if (!byId.has(edge.from) || !byId.has(edge.to)) continue;
    successors.get(edge.from).push(edge.to);
    incoming.set(edge.to, incoming.get(edge.to) + 1);
  }
  const queue = [...byId.keys()].filter(id => incoming.get(id) === 0).sort();
  for (const source of queue) {
    for (const target of successors.get(source).sort()) {
      ranks.set(target, Math.max(ranks.get(target), ranks.get(source) + 1));
      incoming.set(target, incoming.get(target) - 1);
      if (incoming.get(target) === 0) queue.push(target);
    }
  }
  const ordered = new Set(queue);
  for (const id of [...byId.keys()].sort()) if (!ordered.has(id)) queue.push(id);
  return { nodes: queue.map(id => byId.get(id)), ranks };
}

function rootOf(node, byId) {
  const seen = new Set();
  while (node && !seen.has(node.id)) {
    if (node.kind === "run" || node.kind === "batch") return node;
    seen.add(node.id);
    node = byId.get(node.owner);
  }
  return null;
}

function waveGraph(snapshot, waveId, selectedScope) {
  const byId = new Map(snapshot.nodes.map(node => [node.id, node]));
  const waves = snapshot.nodes.filter(node => node.kind === "run");
  const handoffs = snapshot.edges.filter(edge => edge.kind === "continues");
  const wave = byId.get(waveId);
  const scope = snapshot.scope.kind === "repo" ? selectedScope : snapshot.scope;
  const scoped = scope && byId.get(`${scope.kind}/${encodedId(scope.id)}`);
  const root = wave?.kind === "run" ? wave : scoped ??
    [...waves].sort((a, b) => (b.data?.created_at ?? "").localeCompare(a.data?.created_at ?? ""))[0] ??
    snapshot.nodes.find(node => node.kind === "batch");
  const mode = modeOf(root);
  let nodes = snapshot.nodes.filter(node => !root || rootOf(node, byId)?.id === root.id);
  const ids = new Set(nodes.map(node => node.id));
  const contextIds = new Set(snapshot.edges.filter(edge => !ids.has(edge.from) && ids.has(edge.to) &&
    (mode === "audit" && edge.kind === "compares" || mode === "relay" && edge.kind === "consumes"))
    .map(edge => edge.from));
  const contextNodes = [...contextIds].map(id => byId.get(id)).filter(Boolean);
  for (const node of contextNodes) ids.add(node.id);
  nodes.push(...contextNodes);
  let edges = snapshot.edges.filter(edge => edge.kind !== "continues" && ids.has(edge.from) && ids.has(edge.to));
  if (root?.kind === "batch") {
    // The projector includes both each legacy worker and its current round.
    const represented = new Set(nodes.filter(node => node.kind === "attempt").map(node => node.owner));
    nodes = nodes.filter(node => node.kind !== "task" || !represented.has(node.id));
    edges = nodes.filter(node => node.id !== root.id).map(node => ({
      id: `worker:${node.id}`, kind: "owns", from: root.id, to: node.id,
    }));
  }
  if (nodes.length > 1 && root?.kind === "run" && !edges.some(edge => edge.from === root.id || edge.to === root.id)) {
    nodes = nodes.filter(node => node.id !== root.id);
  }
  return { root, nodes, edges, waves: orderGraph(waves, handoffs).nodes, handoffs };
}

function layoutGraph(mode, nodes, edges) {
  const { nodes: ordered, ranks } = orderGraph(nodes, edges.filter(edge => edge.kind !== "mention"));
  const byId = new Map(nodes.map(node => [node.id, node]));
  const mainline = new Set(nodes.filter(node => node.kind === "comparison").map(node => node.data?.mainline_verdict_id).filter(Boolean));
  const pairRoles = new Map();
  if (mode === "pair") {
    for (const node of nodes) {
      if (node.kind === "attempt" && node.data?.role) pairRoles.set(node.owner, node.data.role);
    }
    for (const edge of edges) {
      const producer = byId.get(edge.from);
      if (edge.kind === "produces" && producer?.data?.role) pairRoles.set(edge.to, producer.data.role);
    }
  }
  if (mode === "decompose") {
    ordered.sort((a, b) => Number(b.kind === "task") - Number(a.kind === "task"));
  }
  const groups = new Map();
  const positions = new Map();
  for (const node of ordered) {
    const rank = ranks.get(node.id);
    let column = rank;
    if (mode === "decompose") {
      const task = node.kind === "task" ? node : byId.get(node.owner);
      const layer = task?.data?.layer;
      if (Number.isSafeInteger(layer) && layer >= 0) column = Math.min(layer, nodes.length);
    } else if (mode === "race") {
      column = node.kind === "snapshot" ? 0 : node.kind === "selection" ? 2 : node.kind === "verdict" ? 3 : 1;
    } else if (mode === "audit") {
      const isMainline = node.data?.kind === "mainline" || mainline.has(node.data?.verdict_id);
      column = node.kind === "snapshot" ? 0 : node.kind === "comparison" ? 3 : node.kind === "verdict" && !isMainline ? 2 : 1;
    } else if (mode === "batch") {
      column = node.kind === "batch" ? 0 : 1;
    }

    const group = mode === "pair" ? (/nav/i.test(node.data?.role ?? pairRoles.get(node.id) ?? "") ? 1 : 0) : column;
    const members = groups.get(group) ?? [];
    const row = mode === "pair" ? group : members.length;
    if (mode === "pair") column = members.length;
    positions.set(node.id, {
      x: CARD.margin + column * CARD.stepX,
      y: CARD.margin + (mode === "pair" ? 22 : 0) + row * CARD.stepY,
    });
    members.push(node.id);
    groups.set(group, members);
  }
  const points = [...positions.values()];
  return {
    positions, groups: [...groups].sort(([a], [b]) => a - b),
    width: Math.max(0, ...points.map(p => p.x + CARD.width + CARD.margin)),
    height: Math.max(0, ...points.map(p => p.y + CARD.height + CARD.margin)),
    paths: edges.map(edge => {
      const source = positions.get(edge.from);
      const target = positions.get(edge.to);
      return source && target ? { id: edge.id, ...edgePaths(source, target, edge.kind) } : null;
    }).filter(Boolean),
  };
}

function edgePaths(source, target, kind) {
  const vertical = source.x === target.x || (kind === "mention" && source.y !== target.y);
  const direction = (vertical ? target.y - source.y : target.x - source.x) < 0 ? -1 : 1;
  const startX = source.x + (vertical ? CARD.width / 2 : direction > 0 ? CARD.width : 0);
  const startY = source.y + (vertical ? direction > 0 ? CARD.height : 0 : CARD.height / 2);
  const endX = target.x + (vertical ? CARD.width / 2 : direction > 0 ? 0 : CARD.width);
  const endY = target.y + (vertical ? direction > 0 ? 0 : CARD.height : CARD.height / 2);
  const bend = vertical && kind === "mention" && startX === endX ? 28 * direction : 0;
  const midX = (startX + endX) / 2;
  const midY = (startY + endY) / 2;
  const line = PathBuilder.stroke(kind === "mention" ? 1.25 : 1.6).move_to(startX, startY);
  if (DASHED.has(kind)) line.dash_array([5, 4]);
  line.cubic_bezier_to(endX, endY,
    vertical ? startX + bend : midX, vertical ? midY : startY,
    vertical ? endX + bend : midX, vertical ? midY : endY);

  const backX = vertical ? 0 : 8 * direction;
  const backY = vertical ? 8 * direction : 0;
  const wingX = vertical ? 4 : 0;
  const wingY = vertical ? 0 : 4;
  const arrow = PathBuilder.fill().add_polygon([
    [endX, endY],
    [endX - backX + wingX, endY - backY + wingY],
    [endX - backX - wingX, endY - backY - wingY],
  ], true);
  return { line: line.build(), arrow: arrow.build() };
}

function button(t, id, label, action, selected = false) {
  return Button.new(id).flex_none().px(9).py(5).rounded(6)
    .bg(selected ? t.selected : t.raised).text_color(selected ? t.foreground : t.muted)
    .cursor_pointer().hover(s => s.bg(t.hover).text_color(t.foreground))
    .on_click(action).child(label);
}

function text(t, value, size = 12, color = t.foreground) {
  return div().text_size(size).text_color(color).child(value);
}

function display(value) {
  if (value == null || value === "") return "—";
  if (Array.isArray(value)) return value.length ? value.map(display).join(" · ") : "—";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function progress(data) {
  if (data.progress != null) return typeof data.progress === "number" && data.progress >= 0 && data.progress <= 1
    ? `${Math.round(data.progress * 100)}%` : display(data.progress);
  if (data.ready_exists) return "READY";
  if (data.round != null) return `R${data.round}`;
  return data.verify_status ? `Verify ${data.verify_status}` : "";
}

function handoffLabel(edge) {
  const { provenance, ref_id, snapshot_sha, subject_sha } = edge.data ?? {};
  const label = provenance === "sha_handoff" ? "sha" : provenance ?? "";
  return [label, ref_id, snapshot_sha || subject_sha].filter(Boolean).join(" · ");
}

function terminalAddress(data) {
  const address = data.terminal_id;
  const host = data.host ?? data.host_id;
  const adapter = data.adapter ?? data.runner_adapter;
  if (typeof address !== "string" || !address || address.includes("/") ||
      (host && host !== "local") || (adapter && adapter !== "herdr")) return null;
  return address;
}

function isLiveTerminal(terminal) {
  return terminal?.state === "live" || terminal?.state === "running";
}

function localCwd() {
  const space = spaces().find(candidate => candidate.active);
  const target = focused();
  if (space?.machine || target?.terminal?.includes("/")) return null;
  if (target?.cwd) return target.cwd;
  const tabs = new Set(space?.tabs?.map(tab => tab.id));
  return panes().find(pane => tabs.has(pane.tab) && pane.terminal && !pane.terminal.includes("/") && pane.cwd)?.cwd ||
    space?.folder || null;
}

export default class HflowGraph extends View {
  init(props, cx) {
    this.narrow = false;
    this.generation = 0;
    this.items = [];
    this.selected = null;
    this.waveId = null;
    this.warning = "";
    this.sync = "STALE";
    this.message = "正在读取快照…";
    this.pinned = props?.run_id ? { kind: "run", id: props.run_id } :
      props?.batch_id ? { kind: "batch", id: props.batch_id } : null;
    this.follow = !this.pinned;
    this.cwd = props?.repo_path;
    if (checking()) {
      this.snapshot = FIXTURE;
      this.selected = "task/mod";
      this.sync = "FIXTURE";
      this.message = "";
      return;
    }
    this.dir = `${home()}/.herdr/hflow/viz`;
    this.reload(cx);
    this.watch(cx);
    this.poll = cx.timer.every(5000, timerCx => {
      if (herdrWindow()?.visible === false) return;
      this.watch(timerCx);
      this.reload(timerCx);
    });
  }

  watch(cx) {
    if (this.closed || (this.watchTask && !this.watchTask.is_done())) return;
    this.watchTask = cx.spawn(async watchCx => {
      try {
        while (!this.closed) {
          this.pendingWatch = watchFolder(this.dir);
          const changes = await this.pendingWatch;
          if (this.closed || !changes.length) break;
          this.changedPaths = [...(this.changedPaths ?? []), ...changes].slice(-64);
          this.debounce?.cancel();
          this.debounce = watchCx.timer.after(200, timerCx => {
            this.debounce = null;
            if (herdrWindow()?.visible !== false) this.reload(timerCx, { supersede: true });
          });
        }
      } catch {
        // The directory may not exist yet. The poll retries the watcher.
      } finally {
        this.pendingWatch = null;
        this.watchTask = null;
      }
    });
  }

  async readSnapshot(scope) {
    if (!scope || typeof scope.id !== "string" || !scope.id || scope.id === "." || scope.id === "..") return null;
    const raw = await readTextFile(`${this.dir}/${snapshotPath(scope)}`);
    if (raw == null) return null;
    const snapshot = graphSnapshot(JSON.parse(raw));
    if (scopeKey(snapshot.scope) !== scopeKey(scope)) throw new Error("快照范围与所选条目不匹配");
    return snapshot;
  }

  reload(cx, { manual = false, supersede = false } = {}) {
    if (checking() || this.closed || (this.loading && !manual && !supersede)) return;
    const generation = ++this.generation;
    const current = () => !this.closed && generation === this.generation;
    this.loading = true;
    cx.spawn(async taskCx => {
      let items = this.items;
      let scope = this.pinned ?? this.scope;
      let activeKeys = [];
      let newest;
      let changedPaths;
      let snapshot = null;
      let message = MISSING;
      let sync = "STALE";
      try {
        const raw = await readTextFile(`${this.dir}/index.json`);
        if (!current()) return;
        const index = raw == null ? null : JSON.parse(raw);
        items = indexItems(index);
        const active = items.filter(item => item.id === (item.kind === "run" ? index.active_run_id : index.active_batch_id));
        activeKeys = active.map(scopeKey);
        changedPaths = this.changedPaths;
        const expected = new Map(active.map(item => [`${this.dir}/${snapshotPath(item)}`.replaceAll("\\", "/"), item]));
        const updated = (changedPaths ?? []).slice().reverse().map(path => expected.get(path.replaceAll("\\", "/"))).find(Boolean);
        newest = updated ?? active.find(item => this.activeKeys && !this.activeKeys.includes(scopeKey(item)))
          ?? active.find(item => scopeKey(item) === this.newestKey) ?? active[0] ?? items[0] ?? null;
        if (this.follow) scope = newest;
        if (scope) snapshot = await this.readSnapshot(scope);
        if (!current()) return;

        if (!snapshot && manual) {
          const cwd = scope?.repo_path || this.cwd || localCwd();
          if (cwd) {
            const result = await exec("hflow", ["graph", "--repo", cwd, "--json"], { timeout: 5000 });
            if (!current()) return;
            if (result.code === 0) {
              const repo = graphSnapshot(JSON.parse(result.stdout));
              if (!scope || repo.nodes.some(node => node.id === `${scope.kind}/${encodedId(scope.id)}`)) snapshot = repo;
            } else {
              message = "读取当前仓库失败。请确认 Herdr Flow 已安装且当前仓库有运行记录。";
            }
          } else {
            message = "请从本机仓库所在的 Herdr 空间打开 Herdr Flow，再点击「刷新」。";
          }
        }
        if (snapshot) sync = snapshot.live?.status === "unavailable" ? "STALE" : "LIVE";
      } catch {
        message = "快照暂时无法读取。请点击「刷新」重试。";
      } finally {
        if (current()) {
          const sameScope = scopeKey(this.scope) === scopeKey(scope);
          const next = snapshot ?? (sameScope ? this.snapshot : null);
          if (!sameScope || scopeKey(next?.scope) !== scopeKey(this.snapshot?.scope)) {
            this.waveId = null;
            this.selected = null;
            this.warning = "";
          }
          const nextMessage = snapshot ? "" : message;
          const changed = this.snapshot?.revision !== next?.revision ||
            this.sync !== sync || this.message !== nextMessage || !sameScope ||
            JSON.stringify(items) !== JSON.stringify(this.items);
          this.scope = scope;
          this.activeKeys = activeKeys;
          this.newestKey = scopeKey(newest);
          if (this.changedPaths === changedPaths) this.changedPaths = [];
          this.snapshot = next;
          this.items = items;
          this.sync = sync;
          this.message = nextMessage;
          this.loading = false;
          if (changed) taskCx.notify();
        }
      }
    });
  }

  close() {
    this.closed = true;
    ++this.generation;
    this.poll?.cancel();
    this.debounce?.cancel();
    this.pendingWatch?.cancel();
    this.watchTask?.cancel();
  }

  selectScope(scope, cx) {
    if (checking()) return;
    this.pinned = scope;
    this.follow = false;
    this.reload(cx, { supersede: true });
    cx.notify();
  }

  toggleFollow(cx) {
    if (checking()) return;
    this.follow = !this.follow;
    this.pinned = this.follow ? null : this.scope;
    this.reload(cx, { supersede: true });
    cx.notify();
  }

  jump(data, cx) {
    if (checking()) return;
    const address = terminalAddress(data);
    const terminal = address && terminals().find(candidate => candidate.address === address && isLiveTerminal(candidate));
    if (terminal) {
      const pane = panes().find(candidate => candidate.terminal === terminal.address && candidate.pane);
      if (pane) run("pane.focus", { pane: pane.pane });
      else run("terminal.peek", { terminal: terminal.address });
      this.warning = "";
    } else {
      this.warning = UNAVAILABLE;
    }
    cx.notify();
  }

  renderHeader(t, graph) {
    const header = v_flex().flex_none().gap(8).p(12).bg(t.surface).border_b(1).border_color(t.border)
      .child(h_flex().items_center().flex_wrap().gap(8)
        .child(text(t, "Herdr Flow", 18).font_semibold())
        .when(Boolean(graph.root), row => row.child(text(t, modeOf(graph.root), 11, t.accent).px(6).py(3).rounded(4).bg(t.raised)))
        .child(text(t, `● ${this.sync}`, 11, t[this.sync === "LIVE" ? "done" : this.sync === "STALE" ? "blocked" : "accent"]))
        .child(div().flex_1())
        .child(button(t, "refresh", "刷新", (_event, cx) => this.reload(cx, { manual: true })))
        .child(button(t, "follow", this.follow ? "✓ 跟随最新" : "跟随最新", (_event, cx) => this.toggleFollow(cx), this.follow))
        .child(button(t, "workers-panel", "隐藏面板", () => {
          if (!checking()) run("mod.open", { name: "hflow-workers" });
        })));
    if (graph.waves.length > 1) {
      const strip = h_flex().id("waves").w_full().overflow_x_scroll().gap(5).items_center();
      const waveNumbers = new Map(graph.waves.map((wave, index) => [wave.id, index + 1]));
      graph.waves.forEach((wave, index) => {
        const incoming = graph.handoffs.find(edge => edge.to === wave.id);
        if (incoming) {
          const label = handoffLabel(incoming);
          const source = waveNumbers.get(incoming.from);
          strip.child(text(t, `${source === index ? "" : `W${source} · `}${label.split(" · ")[0]} →`, 11, t.muted)
            .flex_none().tooltip(label));
        }
        const tone = statusTone(wave.status);
        const mark = tone === "done" ? "✓" : tone === "muted" ? "○" : "●";
        strip.child(button(t, wave.id, `W${index + 1} ${mark} ${modeOf(wave)}`, (_event, cx) => {
          this.waveId = wave.id;
          this.selected = null;
          this.warning = "";
          cx.notify();
        }, wave.id === graph.root?.id).tooltip(`${wave.label} · ${wave.status}`));
      });
      header.child(strip);
    }
    if (this.items.length) {
      header.child(h_flex().id("recent").w_full().overflow_x_scroll().gap(5).children(this.items.map(item => {
        const raw = String(item.label ?? item.formation ?? item.title ?? item.id ?? "");
        const compact = raw.length > 28 ? `${raw.slice(0, 27)}…` : raw;
        return button(t, scopeKey(item), `${item.kind === "batch" ? "Batch" : "Run"} · ${compact}`,
          (_event, cx) => this.selectScope(item, cx), scopeKey(this.scope) === scopeKey(item))
          .tooltip(`${raw} (${item.id})`);
      })));
    }
    return header;
  }

  nodeData(node, graph) {
    if (node.kind === "attempt") {
      const task = graph.nodes.find(candidate => candidate.id === node.owner && candidate.kind === "task");
      return { ...task?.data, ...node.data };
    }
    // Task cards inherit runtime fields from the explicitly active attempt.
    const active = node.data?.active_attempt_id;
    const attempt = active && graph.nodes.find(candidate => candidate.kind === "attempt" && candidate.owner === node.id &&
      (candidate.id === active || candidate.data?.attempt_id === active));
    return { ...node.data, ...attempt?.data };
  }

  card(t, node, data, selected, liveTerminals) {
    const isSelected = node.id === selected;
    const address = terminalAddress(data);
    const terminal = address && liveTerminals.has(address);
    const color = t[statusTone(node.status)];
    return v_flex().id(`node:${node.id}`).flex_none().min_w(0).px(10).py(7).gap(3)
      .bg(isSelected ? t.selected : t.surface).border(1).border_color(isSelected ? t.accent : t.border)
      .rounded(8).cursor_pointer().hover(s => s.bg(t.hover))
      .on_click((event, cx) => {
        this.selected = node.id;
        this.warning = "";
        if (event.click_count === 2) this.jump(data, cx);
        else cx.notify();
      })
      .child(h_flex().gap(6).items_center()
        .child(div().size(7).rounded_full().flex_none().bg(color))
        .child(text(t, node.label || node.id, 13).min_w(0).truncate().font_semibold()))
      .child(text(t, [node.data?.role ?? node.kind, node.status, data.runner || data.runner_hint].filter(Boolean).join(" · "), 11, color).truncate())
      .child(text(t, [terminal ? `▸ ${address}` : data.terminal_id ? "○ 终端" : "", progress(data)].filter(Boolean).join(" · "), 11, t.muted).truncate());
  }

  inspector(t, node, data, graph, wide) {
    const panel = v_flex().id("inspector").gap(9).p(12).min_h(0).bg(t.surface);
    if (wide) panel.w(296).flex_none().overflow_y_scrollbar().border_l(1).border_color(t.border);
    else panel.rounded(8).border(1).border_color(t.border);
    if (!node) return panel.child(text(t, "选择节点查看详情", 12, t.muted));
    const fields = [
      ["状态", node.status], ["Runner", data.runner || data.runner_hint], ["Host", data.host ?? data.host_id],
      ["Branch", data.branch], ["SHA", data.accepted_sha || data.subject_sha || data.snapshot_sha || data.base_sha || data.sha],
      ["Allowed Paths", data.allowed_paths ?? data.owned_paths], ["Verify", data.verify_status ?? data.verify ?? data.verify_passed],
      ["Verdict", data.verdict ?? data.decision ?? data.verdict_id], ["Blocked By", data.blocked_by],
    ];
    const events = node.data?.recent_events ?? data.recent_events ?? graph.root?.data?.recent_events ??
      graph.edges.filter(edge => typeof edge.data?.seq === "number" && edge.data.event_id)
        .map(edge => ({ seq: edge.data.seq, type: edge.kind === "mention" ? "mention.sent" : edge.kind }))
        .sort((a, b) => a.seq - b.seq);
    return panel
      .child(text(t, node.label || node.id, 15).font_semibold().whitespace_normal())
      .child(h_flex().child(button(t, "jump", "跳到终端 / Peek", (_event, cx) => this.jump(data, cx))))
      .children(fields.map(([label, value]) => v_flex().gap(2)
        .child(text(t, label, 10, t.muted)).child(text(t, display(value)).whitespace_normal())))
      .child(v_flex().gap(4).pt(8).border_t(1).border_color(t.border)
        .child(text(t, "最近事件", 11, t.muted).font_semibold())
        .children(Array.isArray(events) && events.length ? events.slice(-8).reverse().map(event =>
          text(t, typeof event === "string" ? event : [
            event.seq != null ? `#${event.seq}` : "", event.type ?? event.event_type ?? event.kind, event.summary ?? event.message,
          ].filter(Boolean).join(" · ") || display(event), 11).whitespace_normal()) : [text(t, "—", 11, t.muted)]));
  }

  geometry(mode, graph) {
    if (this.geometryRevision !== this.snapshot.revision || this.geometryRoot !== graph.root?.id) {
      // Core revisions also include status, so reuse coordinates and native Paths
      // when only status or inspector data changed.
      const topology = JSON.stringify([mode, graph.root?.id,
        graph.nodes.map(node => [node.id, node.kind, node.owner, node.data?.layer, node.data?.role,
          node.data?.kind, node.data?.verdict_id, node.data?.mainline_verdict_id]),
        graph.edges.map(edge => [edge.id, edge.kind, edge.from, edge.to])]);
      if (topology !== this.topology) {
        this.topology = topology;
        this.layout = layoutGraph(mode, graph.nodes, graph.edges);
      }
      this.geometryRevision = this.snapshot.revision;
      this.geometryRoot = graph.root?.id;
    }
    return this.layout;
  }

  timeline(t, mode, graph, layout, card, selected, data) {
    const byId = new Map(graph.nodes.map(node => [node.id, node]));
    const groups = layout.groups.map(([group, ids]) => {
      const heading = mode === "pair" ? ["Driver", "Navigator"][group] :
        `${mode === "decompose" ? "层" : "阶段"} ${group + 1}`;
      return v_flex().gap(6).flex_none().child(text(t, heading, 11, t.muted))
        .children(ids.map(id => v_flex().gap(4).pl(8).min_w(0).border_l(1).border_color(t.border)
          .child(card(byId.get(id)))
          .when(id === selected?.id, item => item.child(this.inspector(t, selected, data, graph, false)))));
    });
    return v_flex().id("timeline").flex_1().min_h(0).min_w(0).overflow_y_scrollbar().p(12).gap(10).children(groups);
  }

  canvas(t, mode, graph, layout, card) {
    const plane = div().relative().flex_none().w(layout.width).h(layout.height);
    const paths = div().absolute().left(0).top(0).size_full();
    const edges = new Map(graph.edges.map(edge => [edge.id, edge]));
    for (const path of layout.paths) {
      const edge = edges.get(path.id);
      const color = edge.kind === "mention" ? t.accent : DASHED.has(edge.kind) ? t.muted : t.border;
      paths.child(window.paint_path(path.line, color).absolute().left(0).top(0).size_full());
      paths.child(window.paint_path(path.arrow, color).absolute().left(0).top(0).size_full());
    }
    plane.child(paths);
    if (mode === "pair") {
      for (const [lane] of layout.groups) {
        plane.child(text(t, lane === 0 ? "Driver" : "Navigator", 11, t.muted).absolute()
          .left(CARD.margin).top(CARD.margin + lane * CARD.stepY));
      }
    }
    plane.children(graph.nodes.map(node => {
      const position = layout.positions.get(node.id);
      return card(node).absolute().left(position.x).top(position.y).w(CARD.width).h(CARD.height);
    }));
    return div().id("canvas").flex_1().min_h(0).min_w(0).overflow_scroll().bg(t.canvas).child(plane);
  }

  render() {
    const t = theme();
    const graph = this.snapshot ? waveGraph(this.snapshot, this.waveId, this.scope) : { nodes: [], waves: [], handoffs: [] };
    const root = v_flex().id("hflow-graph").size_full().min_h(0).min_w(0).bg(t.canvas).text_size(12)
      .on_size_change(({ width }, cx) => {
        const narrow = width < NARROW;
        if (this.narrow !== narrow) {
          this.narrow = narrow;
          cx.notify();
        }
      })
      .child(this.renderHeader(t, graph));
    const notice = this.warning || this.message;
    if (notice) root.child(text(t, notice, 12, t.muted).flex_none().px(12).py(7).bg(t.raised).whitespace_normal());
    if (!graph.nodes.length) {
      return root.child(v_flex().flex_1().items_center().justify_center().p(16)
        .child(text(t, "暂无运行节点", 15, t.muted)));
    }

    const selected = graph.nodes.find(node => node.id === this.selected) ?? graph.nodes[0];
    const mode = modeOf(graph.root);
    const layout = this.geometry(mode, graph);
    const liveTerminals = new Set(checking() ? [] : terminals().filter(isLiveTerminal).map(terminal => terminal.address));
    const card = node => this.card(t, node, this.nodeData(node, graph), selected.id, liveTerminals);
    const data = this.nodeData(selected, graph);
    if (this.narrow) return root.child(this.timeline(t, mode, graph, layout, card, selected, data));
    return root.child(h_flex().flex_1().min_h(0).min_w(0).items_stretch()
      .child(this.canvas(t, mode, graph, layout, card)).child(this.inspector(t, selected, data, graph, true)));
  }
}
