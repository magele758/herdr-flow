import { View, div, image, svg } from "gpui-kit";
import { Button, h_flex, v_flex } from "gpui-base";
import {
  agents, checking, closeOverlay, focused, openOverlay, panes, props, run, spaces, terminals, theme,
} from "herdr";

const MOD_NAME = "hflow-workers";
const STAGE_KEY = "hflow-workers-stage";
const STAGE_WIDTH = 980;
const STAGE_HEIGHT = 600;
const SIDEBAR_WIDTH = 240;
const TOPBAR_HEIGHT = 34;
const TILE_TOPBAR_HEIGHT = 30;

const SPIN = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
const STATUS_RANK = { blocked: 4, working: 3, done: 2, idle: 1 };
const STATUS_LABEL = {
  blocked: "待介入",
  working: "运行中",
  done: "已完成",
  idle: "空闲",
};

const FIXTURE = {
  spaces: [
    {
      id: "sp-main",
      index: 1,
      name: "herdr-flow",
      named: true,
      folder: "/workspace/herdr-flow",
      machine: null,
      branch: "main",
      active: true,
      status: "blocked",
      tabs: [
        {
          id: "tab-main",
          index: 1,
          name: "orchestrator",
          named: true,
          active: true,
          status: "blocked",
          panes: 2,
          zoomed: false,
        },
      ],
    },
    {
      id: "sp-other",
      index: 2,
      name: "sandbox",
      named: true,
      folder: "/workspace/sandbox",
      machine: null,
      branch: "dev",
      active: false,
      status: "working",
      tabs: [
        {
          id: "tab-other",
          index: 1,
          name: "runner",
          named: true,
          active: true,
          status: "working",
          panes: 1,
          zoomed: false,
        },
      ],
    },
  ],
  panes: [
    {
      pane: "pane-lead",
      terminal: "t1",
      tab: "tab-main",
      title: "orchestrator",
      name: "lead",
      cwd: "/workspace/herdr-flow",
      branch: "main",
      status: "working",
      focused: true,
      zoomed: false,
    },
    {
      pane: "pane-kept",
      terminal: "t4",
      tab: "tab-main",
      title: "hf-docs",
      name: "hf-docs",
      cwd: "/workspace/herdr-flow",
      branch: "main",
      status: "done",
      focused: false,
      zoomed: false,
    },
    {
      pane: "pane-other",
      terminal: "t20",
      tab: "tab-other",
      title: "sandbox",
      name: "sandbox",
      cwd: "/workspace/sandbox",
      branch: "dev",
      status: "idle",
      focused: false,
      zoomed: false,
    },
  ],
  agents: [
    {
      address: "t4",
      pane: "pane-kept",
      space: "sp-main",
      space_name: "herdr-flow",
      tab: "tab-main",
      status: "done",
      title: "hf-docs",
      program: { key: "codex", name: "Codex", icon: null, tint: true },
      focused: false,
    },
  ],
  terminals: [
    {
      address: "t1",
      name: "orchestrator",
      state: "live",
      status: "working",
      parent: null,
      program: { key: "claude", name: "Claude Code", icon: null, tint: true },
    },
    {
      address: "t2",
      name: "hf-workers-mod",
      state: "live",
      status: "blocked",
      parent: "t1",
      program: { key: "codex", name: "Codex", icon: null, tint: true },
    },
    {
      address: "t3",
      name: "hf-view-default",
      state: "live",
      status: "working",
      parent: "t1",
      program: { key: "claude", name: "Claude Code", icon: null, tint: true },
    },
    {
      address: "t4",
      name: "hf-docs",
      state: "running",
      status: "done",
      parent: "t1",
      program: { key: "codex", name: "Codex", icon: null, tint: true },
    },
    {
      address: "t5",
      name: "hf-audit-idle",
      state: "live",
      status: "idle",
      parent: "t1",
      program: { key: "agent", name: "Agent", icon: null, tint: true },
    },
    {
      address: "t20",
      name: "sandbox-lead",
      state: "live",
      status: "idle",
      parent: null,
      program: { key: "shell", name: "zsh", icon: null, tint: true },
    },
    {
      address: "t21",
      name: "hf-sandbox-worker",
      state: "live",
      status: "working",
      parent: "t20",
      program: { key: "claude", name: "Claude Code", icon: null, tint: true },
    },
    {
      address: "t99",
      name: "hf-finished",
      state: "exited",
      status: "done",
      parent: "t1",
      program: { key: "agent", name: "Agent", icon: null, tint: true },
    },
  ],
  focused: {
    space: "sp-main",
    tab: "tab-main",
    pane: "pane-lead",
    terminal: "t1",
    shown: null,
    agent: null,
    cwd: "/workspace/herdr-flow",
  },
};

function stopProp(_event, cx) {
  cx.stop_propagation();
}

function alpha(color, hexAlpha) {
  return typeof color === "string" && /^#[0-9a-f]{6}$/i.test(color) ? `${color}${hexAlpha}` : color;
}

function isLive(terminal) {
  return terminal?.state === "live" || terminal?.state === "running";
}

function isWorkerTerminal(terminal) {
  return Boolean(terminal?.address) && isLive(terminal) && (
    Boolean(terminal.parent) || /^hf-/.test(terminal.name || "")
  );
}

function normalizeStatus(raw) {
  if (!raw) return "idle";
  const value = String(raw).toLowerCase();
  if (value === "blocked" || value === "error" || value === "failed") return "blocked";
  if (value === "working" || value === "running") return "working";
  if (value === "done" || value === "completed") return "done";
  return "idle";
}

function resolveStatus(terminal, agent) {
  const fromAgent = agent?.status ? normalizeStatus(agent.status) : null;
  const fromTerminal = terminal?.status ? normalizeStatus(terminal.status) : null;
  if (fromAgent && fromTerminal) {
    // Prefer agent status when Herdr tracks it, unless raw terminal status is blocked.
    if (fromTerminal === "blocked" && fromAgent !== "blocked") return "blocked";
    return fromAgent;
  }
  return fromAgent ?? fromTerminal ?? "idle";
}

function programIcon(program, size, color) {
  if (!program?.icon) return null;
  return program.tint
    ? svg(program.icon).size(size).flex_none().text_color(color)
    : image(program.icon).w(size).h(size).flex_none();
}

function statusIndicator(t, status, compact = false) {
  const color = t[status] ?? t.dim;
  if (status === "working") {
    return div()
      .w(12)
      .flex_none()
      .text_color(t.working)
      .frames(SPIN, 90)
      .child(SPIN[0]);
  }
  if (status === "blocked") {
    return h_flex()
      .flex_none()
      .h(compact ? 15 : 17)
      .px(compact ? 4 : 5)
      .rounded(4)
      .items_center()
      .justify_center()
      .bg(alpha(t.blocked, "26"))
      .text_size(10)
      .font_semibold()
      .text_color(t.blocked)
      .child(compact ? "!" : STATUS_LABEL.blocked);
  }
  if (status === "done") {
    return div().size(7).mx(2).flex_none().rounded_full().bg(color);
  }
  return div().size(7).mx(2).flex_none().rounded_full().border(1.5).border_color(t.idle ?? t.dim);
}

function button(t, id, label, onClick, {
  selected = false,
  disabled = false,
  compact = false,
  danger = false,
  tooltip = null,
} = {}) {
  const el = Button.new(id)
    .flex_none()
    .px(compact ? 6 : 8)
    .py(compact ? 2 : 4)
    .rounded(5)
    .text_size(compact ? 11 : 11.5)
    .bg(selected ? t.selected : t.raised)
    .text_color(disabled ? t.dim : selected ? t.foreground : t.muted)
    .on_mouse_down("left", stopProp);

  if (tooltip) el.tooltip(tooltip);
  if (!disabled) {
    el.cursor_pointer()
      .hover((s) => s
        .bg(danger ? alpha(t.blocked, "26") : t.hover)
        .text_color(danger ? t.blocked : t.foreground))
      .on_click((event, cx) => {
        cx.stop_propagation();
        onClick(event, cx);
      });
  }
  return el.child(label);
}

function terminalMachine(address) {
  return typeof address === "string" && address.includes("/") ? address.split("/")[0] : null;
}

function spaceByLabel(terminal, spacesById) {
  const raw = terminal?.labels?.["herdr.space"];
  if (!raw || typeof raw !== "string") return null;
  const machine = terminalMachine(terminal.address);
  return spacesById.get(machine ? `${machine}/${raw}` : raw) ?? spacesById.get(raw) ?? null;
}

function resolveAncestorSpace(terminal, agent, pane, terminalsByAddress, panesByTerminal, agentsByAddress, tabToSpace, spacesById) {
  if (agent?.space && spacesById.has(agent.space)) return spacesById.get(agent.space);
  if (pane?.tab && tabToSpace.has(pane.tab)) return tabToSpace.get(pane.tab);
  const directLabelSpace = spaceByLabel(terminal, spacesById);
  if (directLabelSpace) return directLabelSpace;

  const seen = new Set([terminal.address]);
  let cur = terminal.parent;
  while (cur && !seen.has(cur)) {
    seen.add(cur);
    const parentPane = panesByTerminal.get(cur);
    if (parentPane?.tab && tabToSpace.has(parentPane.tab)) return tabToSpace.get(parentPane.tab);
    const parentAgent = agentsByAddress.get(cur);
    if (parentAgent?.space && spacesById.has(parentAgent.space)) return spacesById.get(parentAgent.space);
    const parentTerm = terminalsByAddress.get(cur);
    const parentLabelSpace = spaceByLabel(parentTerm, spacesById);
    if (parentLabelSpace) return parentLabelSpace;
    cur = parentTerm?.parent;
  }
  return null;
}

function keepSpace(terminal, parent, allSpaces, panesByTerminal, terminalsByAddress) {
  const machine = terminalMachine(terminal);
  const shown = allSpaces.find((s) => s.active) ?? allSpaces[0] ?? null;
  if (!shown) return null;
  if ((shown.machine ?? null) === machine) return shown;
  const sameMachine = allSpaces.filter((s) => (s.machine ?? null) === machine);
  if (sameMachine.length < 2) return sameMachine[0] ?? null;
  const seen = new Set();
  let cur = parent;
  while (cur && !seen.has(cur)) {
    seen.add(cur);
    const tab = panesByTerminal.get(cur)?.tab;
    const found = sameMachine.find((s) => (s.tabs ?? []).some((c) => c.id === tab));
    if (found) return found;
    cur = terminalsByAddress.get(cur)?.parent;
  }
  return sameMachine[0] ?? null;
}

function collectSnapshot() {
  const inCheck = checking();
  const allSpaces = inCheck ? FIXTURE.spaces : (spaces() ?? []);
  const allPanes = inCheck ? FIXTURE.panes : (panes() ?? []);
  const allAgents = inCheck ? FIXTURE.agents : (agents() ?? []);
  const allTerminals = inCheck ? FIXTURE.terminals : (terminals() ?? []);
  const focusedInfo = inCheck ? FIXTURE.focused : focused();

  const spacesById = new Map();
  const tabToSpace = new Map();
  for (const space of allSpaces) {
    if (!space?.id) continue;
    spacesById.set(space.id, space);
    for (const tab of space.tabs ?? []) {
      if (tab?.id) tabToSpace.set(tab.id, space);
    }
  }

  const panesByTerminal = new Map();
  for (const pane of allPanes) {
    if (pane?.terminal) panesByTerminal.set(pane.terminal, pane);
  }

  const agentsByAddress = new Map();
  for (const agent of allAgents) {
    if (agent?.address) agentsByAddress.set(agent.address, agent);
  }

  const terminalsByAddress = new Map();
  for (const terminal of allTerminals) {
    if (terminal?.address) terminalsByAddress.set(terminal.address, terminal);
  }

  const activeSpace = allSpaces.find((s) => s.active)
    ?? (focusedInfo?.space ? spacesById.get(focusedInfo.space) : null)
    ?? null;

  const workers = allTerminals
    .filter(isWorkerTerminal)
    .map((terminal) => {
      const agent = agentsByAddress.get(terminal.address) ?? null;
      const pane = panesByTerminal.get(terminal.address) ?? null;
      const parentTerminal = terminal.parent ? (terminalsByAddress.get(terminal.parent) ?? null) : null;
      const space = resolveAncestorSpace(
        terminal,
        agent,
        pane,
        terminalsByAddress,
        panesByTerminal,
        agentsByAddress,
        tabToSpace,
        spacesById,
      );
      const status = resolveStatus(terminal, agent);
      const name = terminal.name || terminal.template || terminal.program?.name || terminal.address;
      const parentName = parentTerminal
        ? (parentTerminal.name || parentTerminal.template || parentTerminal.program?.name || parentTerminal.address)
        : (terminal.parent || null);
      return {
        address: terminal.address,
        name,
        status,
        parent: terminal.parent || null,
        parentName,
        spaceId: space?.id ?? null,
        spaceName: space?.name ?? null,
        pane: pane?.pane ?? null,
        hidden: !pane,
        program: terminal.program ?? agent?.program ?? pane?.program ?? null,
        terminal,
      };
    })
    .sort((a, b) => {
      const rankDiff = (STATUS_RANK[b.status] ?? 0) - (STATUS_RANK[a.status] ?? 0);
      if (rankDiff !== 0) return rankDiff;
      const addrDiff = String(a.address).localeCompare(String(b.address));
      if (addrDiff !== 0) return addrDiff;
      return String(a.name).localeCompare(String(b.name));
    });

  const workersByAddress = new Map(workers.map((w) => [w.address, w]));
  const spaceWorkers = activeSpace ? workers.filter((w) => w.spaceId === activeSpace.id) : [];

  return {
    spaces: allSpaces,
    panes: allPanes,
    agents: allAgents,
    terminals: allTerminals,
    focused: focusedInfo,
    activeSpace,
    allWorkers: workers,
    spaceWorkers,
    workersByAddress,
    panesByTerminal,
    terminalsByAddress,
    agentsByAddress,
  };
}

function buildQuadStage(quadTids, scopeForProps) {
  const splitAt = quadTids.length <= 2 ? 1 : 2;
  const rows = [quadTids.slice(0, splitAt), quadTids.slice(splitAt)];
  let cellIdx = 0;
  return {
    id: "hflow-stage-quad",
    type: "column",
    divider: { width: 1, color: "border" },
    children: rows.map((slice, rowIdx) => ({
      id: `hflow-quad-row-${rowIdx}`,
      type: "row",
      divider: { width: 1, color: "border" },
      children: slice.map((tid) => {
        const idx = cellIdx++;
        return {
          id: `hflow-quad-cell-${idx}`,
          type: "column",
          divider: { width: 1, color: "border" },
          resizable: false,
          children: [
            {
              id: `hflow-quad-topbar-${idx}`,
              type: "block",
              size: { px: TILE_TOPBAR_HEIGHT },
              content: {
                mod: MOD_NAME,
                props: {
                  mode: "topbar",
                  terminal: tid,
                  grid: "quad",
                  scope: scopeForProps,
                  tile: true,
                },
              },
            },
            {
              id: `hflow-quad-terminal-${idx}`,
              type: "block",
              content: { terminal: tid },
            },
          ],
        };
      }),
    })),
  };
}

function buildSingleStage(activeTid, scopeForProps) {
  return {
    id: "hflow-stage-main",
    type: "column",
    divider: { width: 1, color: "border" },
    resizable: false,
    children: [
      {
        id: "hflow-stage-topbar",
        type: "block",
        size: { px: TOPBAR_HEIGHT },
        content: {
          mod: MOD_NAME,
          props: {
            mode: "topbar",
            terminal: activeTid,
            grid: "single",
            scope: scopeForProps,
            tile: false,
          },
        },
      },
      {
        id: "hflow-stage-terminal",
        type: "block",
        content: { terminal: activeTid },
      },
    ],
  };
}

export default class HflowWorkers extends View {
  init(initProps) {
    this.initialProps = initProps ?? {};
    this.scopeChoice = null;
    if (checking()) return;
  }

  viewProps() {
    const live = props();
    return live && typeof live === "object" ? { ...this.initialProps, ...live } : this.initialProps;
  }

  explicitScope(p) {
    if (this.scopeChoice === "space" || this.scopeChoice === "all") return this.scopeChoice;
    if (p?.scope === "space" || p?.scope === "all") return p.scope;
    return null;
  }

  effectiveScope(p, snap) {
    const chosen = this.explicitScope(p);
    if (chosen === "space") return snap.activeSpace ? "space" : "all";
    if (chosen === "all") return "all";
    return snap.activeSpace && snap.spaceWorkers.length > 0 ? "space" : "all";
  }

  filteredWorkers(scope, snap) {
    return scope === "space" ? snap.spaceWorkers : snap.allWorkers;
  }

  closeSelf() {
    if (checking()) return;
    const overlay = this.viewProps()?.overlay;
    if (overlay) closeOverlay(overlay);
  }

  peekWorker(address) {
    if (checking() || !address) return;
    run("terminal.peek", { terminal: address });
  }

  keepOrFocus(worker, snap) {
    if (checking() || !worker?.address) return;
    if (worker.pane) {
      run("pane.focus", { pane: worker.pane });
      return;
    }
    const space = keepSpace(worker.address, worker.parent, snap.spaces, snap.panesByTerminal, snap.terminalsByAddress);
    if (space && !space.active) run("space.select", { id: space.id });
    run("terminal.keep", { terminal: worker.address, place: "tab" });
  }

  openStage(targetTid, requestedGrid, p, snap) {
    if (checking()) return;
    const scope = this.effectiveScope(p, snap);
    const scopeForProps = this.explicitScope(p);
    const list = this.filteredWorkers(scope, snap);
    const fallbackList = list.length ? list : snap.allWorkers;

    let activeTid = targetTid && snap.workersByAddress.has(targetTid)
      ? targetTid
      : fallbackList[0]?.address ?? null;
    if (!activeTid) return;

    const pool = list.some((w) => w.address === activeTid) ? list : snap.allWorkers;
    const quadTids = [activeTid, ...pool.map((w) => w.address).filter((addr) => addr !== activeTid)].slice(0, 4);
    const grid = requestedGrid === "quad" && quadTids.length >= 2 ? "quad" : "single";

    const sidebarBlock = {
      id: "hflow-stage-sidebar",
      type: "block",
      size: { px: SIDEBAR_WIDTH },
      min: 180,
      max: 360,
      content: {
        mod: MOD_NAME,
        props: {
          mode: "sidebar",
          active: activeTid,
          terminals: grid === "quad" ? quadTids : [activeTid],
          grid,
          scope: scopeForProps,
        },
      },
    };

    const rightStageBlock = grid === "quad"
      ? buildQuadStage(quadTids, scopeForProps)
      : buildSingleStage(activeTid, scopeForProps);

    openOverlay({
      kind: "window",
      key: STAGE_KEY,
      width: STAGE_WIDTH,
      height: STAGE_HEIGHT,
      layout: {
        id: "hflow-stage-root",
        type: "row",
        divider: { width: 1, color: "border" },
        children: [sidebarBlock, rightStageBlock],
      },
    });
  }

  renderScopeControls(t, prefix, scope, snap) {
    const hasSpace = Boolean(snap.activeSpace);
    return h_flex()
      .gap(4)
      .items_center()
      .child(
        button(
          t,
          `${prefix}-scope-space`,
          `当前 Space (${snap.spaceWorkers.length})`,
          (_e, cx) => {
            this.scopeChoice = "space";
            cx.notify();
          },
          {
            selected: scope === "space",
            disabled: !hasSpace,
            compact: true,
            tooltip: hasSpace ? `仅显示 ${snap.activeSpace.name} 下的子 Agent` : "当前无活动 Space",
          },
        ),
      )
      .child(
        button(
          t,
          `${prefix}-scope-all`,
          `全部 (${snap.allWorkers.length})`,
          (_e, cx) => {
            this.scopeChoice = "all";
            cx.notify();
          },
          {
            selected: scope === "all",
            compact: true,
            tooltip: "显示全部 Space 的子 Agent",
          },
        ),
      );
  }

  renderDockRow(t, worker, p, snap) {
    const pic = programIcon(worker.program, 14, t.foreground);
    const meta = [
      worker.spaceName,
      worker.parentName ? `from ${worker.parentName}` : null,
      STATUS_LABEL[worker.status] ?? worker.status,
    ].filter(Boolean).join(" · ");

    return v_flex()
      .id(`worker-${worker.address}`)
      .flex_none()
      .px(10)
      .py(8)
      .gap(6)
      .rounded(8)
      .bg(t.surface)
      .border(1)
      .border_color(worker.status === "blocked" ? alpha(t.blocked, "66") : t.border)
      .cursor_pointer()
      .hover((s) => s.bg(t.hover))
      .on_mouse_down("left", stopProp)
      .on_click(() => this.openStage(worker.address, "single", p, snap))
      .child(
        h_flex()
          .items_center()
          .gap(6)
          .min_w(0)
          .child(statusIndicator(t, worker.status, true))
          .when(Boolean(pic), (el) => el.child(pic))
          .child(div().flex_1().min_w(0).truncate().font_semibold().text_size(12.5).text_color(t.foreground).child(worker.name))
          .child(div().flex_none().text_size(10.5).text_color(t.dim).child(worker.address))
          .child(
            div()
              .flex_none()
              .px(5)
              .py(1)
              .rounded(4)
              .text_size(10)
              .bg(worker.hidden ? t.raised : alpha(t.accent, "22"))
              .text_color(worker.hidden ? t.muted : t.accent)
              .child(worker.hidden ? "隐藏" : "Tab"),
          ),
      )
      .child(
        h_flex()
          .items_center()
          .gap(6)
          .min_w(0)
          .child(div().flex_1().min_w(0).truncate().text_size(11).text_color(t.muted).child(meta))
          .child(
            button(
              t,
              `peek-${worker.address}`,
              "Peek",
              () => this.peekWorker(worker.address),
              { compact: true, tooltip: `快速预览 ${worker.address}` },
            ),
          )
          .child(
            button(
              t,
              `keep-${worker.address}`,
              worker.hidden ? "↗ Tab" : "↗ 聚焦",
              () => this.keepOrFocus(worker, snap),
              {
                compact: true,
                tooltip: worker.hidden ? `在 Tab 中保留 ${worker.address}` : `聚焦 ${worker.address} 所在窗格`,
              },
            ),
          ),
      );
  }

  renderDock(t, p, snap) {
    const scope = this.effectiveScope(p, snap);
    const workers = this.filteredWorkers(scope, snap);
    const blockedCount = workers.filter((w) => w.status === "blocked").length;
    const workingCount = workers.filter((w) => w.status === "working").length;
    const hiddenCount = workers.filter((w) => w.hidden).length;
    const canStage = workers.length > 0;
    const canQuad = workers.length >= 2;

    const header = v_flex()
      .id("dock-header")
      .flex_none()
      .px(12)
      .py(10)
      .gap(8)
      .bg(t.chrome)
      .border_b(1)
      .border_color(t.border)
      .child(
        h_flex()
          .items_center()
          .gap(6)
          .child(div().font_semibold().text_size(13.5).text_color(t.foreground).child("HFlow Workers"))
          .when(blockedCount > 0, (el) =>
            el.child(
              div()
                .flex_none()
                .px(5)
                .py(1)
                .rounded(4)
                .bg(alpha(t.blocked, "26"))
                .text_size(10.5)
                .font_semibold()
                .text_color(t.blocked)
                .child(`${blockedCount} 待介入`),
            ),
          )
          .when(workingCount > 0, (el) =>
            el.child(
              div()
                .flex_none()
                .px(5)
                .py(1)
                .rounded(4)
                .bg(alpha(t.working, "22"))
                .text_size(10.5)
                .text_color(t.working)
                .child(`${workingCount} 运行`),
            ),
          )
          .child(div().flex_1())
          .child(
            button(t, "dock-close", "✕", () => this.closeSelf(), {
              compact: true,
              danger: true,
              tooltip: "关闭面板",
            }),
          ),
      )
      .child(
        h_flex()
          .items_center()
          .gap(6)
          .child(this.renderScopeControls(t, "dock", scope, snap))
          .child(div().flex_1())
          .child(
            button(
              t,
              "dock-open-stage",
              "实况分栏",
              () => this.openStage(workers[0]?.address, "single", p, snap),
              { compact: true, disabled: !canStage, tooltip: "在悬浮实况窗口中查看首个 Worker" },
            ),
          )
          .when(canQuad, (el) =>
            el.child(
              button(
                t,
                "dock-open-quad",
                "2×2 墙",
                () => this.openStage(workers[0]?.address, "quad", p, snap),
                { compact: true, tooltip: "以 2×2 实况墙同时查看最多 4 个 Worker" },
              ),
            ),
          ),
      );

    const subbar = h_flex()
      .flex_none()
      .px(12)
      .py(5)
      .gap(6)
      .items_center()
      .bg(t.surface)
      .border_b(1)
      .border_color(t.border)
      .text_size(11)
      .text_color(t.muted)
      .child(
        div()
          .flex_1()
          .min_w(0)
          .truncate()
          .child(scope === "space" && snap.activeSpace ? `Space · ${snap.activeSpace.name}` : "全部 Space"),
      )
      .child(div().flex_none().text_color(t.dim).child(`${workers.length} 活跃 · ${hiddenCount} 隐藏`));

    const body = workers.length > 0
      ? v_flex()
          .id("dock-list")
          .flex_1()
          .min_h(0)
          .overflow_y_scrollbar()
          .p(8)
          .gap(6)
          .children(workers.map((w) => this.renderDockRow(t, w, p, snap)))
      : v_flex()
          .id("dock-empty")
          .flex_1()
          .min_h(0)
          .items_center()
          .justify_center()
          .p(16)
          .gap(8)
          .child(
            div()
              .text_size(12.5)
              .text_color(t.muted)
              .child(scope === "space" && snap.allWorkers.length > 0 ? "当前 Space 暂无运行中的子 Agent" : "暂无运行中的隐藏子 Agent"),
          )
          .when(scope === "space" && snap.allWorkers.length > 0, (el) =>
            el.child(
              button(
                t,
                "dock-show-all",
                `查看全部 (${snap.allWorkers.length})`,
                (_e, cx) => {
                  this.scopeChoice = "all";
                  cx.notify();
                },
              ),
            ),
          );

    return v_flex()
      .id("hflow-workers-dock")
      .size_full()
      .min_h(0)
      .min_w(0)
      .bg(t.canvas)
      .text_size(12)
      .child(header)
      .child(subbar)
      .child(body);
  }

  renderSidebar(t, p, snap) {
    const scope = this.effectiveScope(p, snap);
    const workers = this.filteredWorkers(scope, snap);
    const grid = p.grid === "quad" ? "quad" : "single";
    const activeTid = p.active ?? workers[0]?.address ?? null;
    const activeSet = new Set(Array.isArray(p.terminals) && p.terminals.length ? p.terminals : (activeTid ? [activeTid] : []));
    const canQuad = workers.length >= 2;
    const blockedCount = workers.filter((w) => w.status === "blocked").length;

    const header = v_flex()
      .id("sidebar-header")
      .flex_none()
      .p(10)
      .gap(8)
      .bg(t.chrome)
      .border_b(1)
      .border_color(t.border)
      .child(
        h_flex()
          .items_center()
          .gap(6)
          .child(div().font_semibold().text_size(12.5).text_color(t.foreground).child("Workers"))
          .child(div().flex_none().text_size(11).text_color(t.dim).child(String(workers.length)))
          .when(blockedCount > 0, (el) =>
            el.child(
              div()
                .flex_none()
                .px(4)
                .py(1)
                .rounded(4)
                .bg(alpha(t.blocked, "26"))
                .text_size(10)
                .font_semibold()
                .text_color(t.blocked)
                .child(`! ${blockedCount}`),
            ),
          )
          .child(div().flex_1())
          .child(
            button(t, "sidebar-close", "✕ 隐藏", () => this.closeSelf(), {
              compact: true,
              danger: true,
              tooltip: "隐藏悬浮实况窗口",
            }),
          ),
      )
      .child(this.renderScopeControls(t, "sidebar", scope, snap))
      .child(
        h_flex()
          .items_center()
          .gap(4)
          .child(
            button(
              t,
              "sidebar-grid-single",
              "1格",
              () => this.openStage(activeTid ?? workers[0]?.address, "single", p, snap),
              { selected: grid === "single", compact: true, disabled: workers.length === 0 },
            ),
          )
          .child(
            button(
              t,
              "sidebar-grid-quad",
              "2×2",
              () => this.openStage(activeTid ?? workers[0]?.address, "quad", p, snap),
              {
                selected: grid === "quad",
                compact: true,
                disabled: !canQuad,
                tooltip: canQuad ? "切换为 2×2 实况墙" : "至少需要 2 个运行中 Worker",
              },
            ),
          ),
      );

    const list = workers.length > 0
      ? v_flex()
          .id("sidebar-list")
          .flex_1()
          .min_h(0)
          .overflow_y_scrollbar()
          .p(6)
          .gap(4)
          .children(
            workers.map((worker) => {
              const isPrimary = worker.address === activeTid;
              const isShown = activeSet.has(worker.address);
              const pic = programIcon(worker.program, 13, t.foreground);
              const subtitle = [worker.address, worker.spaceName || worker.parentName].filter(Boolean).join(" · ");
              return v_flex()
                .id(`sidebar-worker-${worker.address}`)
                .flex_none()
                .px(8)
                .py(6)
                .gap(3)
                .rounded(7)
                .bg(isPrimary ? t.selected : isShown ? t.raised : t.chrome)
                .border(1)
                .border_color(isPrimary ? t.accent : isShown ? t.input : t.border)
                .cursor_pointer()
                .hover((s) => s.bg(t.hover))
                .on_mouse_down("left", stopProp)
                .on_click(() => this.openStage(worker.address, grid, p, snap))
                .child(
                  h_flex()
                    .items_center()
                    .gap(5)
                    .min_w(0)
                    .child(statusIndicator(t, worker.status, true))
                    .when(Boolean(pic), (el) => el.child(pic))
                    .child(
                      div()
                        .flex_1()
                        .min_w(0)
                        .truncate()
                        .font_semibold()
                        .text_size(12)
                        .text_color(isShown ? t.foreground : t.muted)
                        .child(worker.name),
                    ),
                )
                .child(
                  h_flex()
                    .items_center()
                    .gap(4)
                    .min_w(0)
                    .child(div().flex_1().min_w(0).truncate().text_size(10.5).text_color(t.dim).child(subtitle))
                    .when(worker.hidden, (el) =>
                      el.child(div().flex_none().text_size(10).text_color(t.muted).child("隐藏")),
                    ),
                );
            }),
          )
      : v_flex()
          .id("sidebar-empty")
          .flex_1()
          .min_h(0)
          .items_center()
          .justify_center()
          .p(12)
          .gap(6)
          .child(div().text_size(11.5).text_color(t.muted).child("暂无运行中 Worker"))
          .when(scope === "space" && snap.allWorkers.length > 0, (el) =>
            el.child(
              button(
                t,
                "sidebar-show-all",
                `查看全部 (${snap.allWorkers.length})`,
                (_e, cx) => {
                  this.scopeChoice = "all";
                  cx.notify();
                },
                { compact: true },
              ),
            ),
          );

    return v_flex()
      .id("hflow-workers-sidebar")
      .size_full()
      .min_h(0)
      .min_w(0)
      .bg(t.chrome)
      .text_size(12)
      .child(header)
      .child(list);
  }

  renderTopbar(t, p, snap) {
    const tid = p.terminal ?? "";
    const tile = Boolean(p.tile);
    const grid = p.grid === "quad" ? "quad" : "single";
    const scope = this.effectiveScope(p, snap);
    const filtered = this.filteredWorkers(scope, snap);
    const canQuad = filtered.length >= 2;

    const rawTerm = snap.terminalsByAddress.get(tid) ?? null;
    const rawAgent = snap.agentsByAddress.get(tid) ?? null;
    const rawPane = snap.panesByTerminal.get(tid) ?? null;
    const worker = snap.workersByAddress.get(tid) ?? {
      address: tid,
      name: rawTerm?.name || rawTerm?.template || rawTerm?.program?.name || tid || "Worker",
      status: resolveStatus(rawTerm, rawAgent),
      parent: rawTerm?.parent || null,
      parentName: rawTerm?.parent || null,
      spaceId: null,
      spaceName: null,
      pane: rawPane?.pane ?? null,
      hidden: !rawPane,
      program: rawTerm?.program ?? rawAgent?.program ?? rawPane?.program ?? null,
    };

    const pic = programIcon(worker.program, tile ? 13 : 14, t.foreground);
    const nextGrid = grid === "quad" ? "single" : "quad";

    return h_flex()
      .id(tile ? `hflow-workers-tile-topbar-${tid}` : "hflow-workers-topbar")
      .size_full()
      .px(tile ? 8 : 10)
      .gap(6)
      .items_center()
      .bg(t.surface)
      .border_b(1)
      .border_color(t.border)
      .text_size(tile ? 11.5 : 12)
      .child(statusIndicator(t, worker.status, true))
      .when(Boolean(pic), (el) => el.child(pic))
      .child(div().min_w(0).truncate().font_semibold().text_color(t.foreground).child(worker.name))
      .when(Boolean(tid), (el) => el.child(div().flex_none().text_size(11).text_color(t.dim).child(tid)))
      .when(Boolean(worker.spaceName), (el) =>
        el.child(div().flex_none().max_w(tile ? 84 : 130).truncate().text_size(11).text_color(t.muted).child(worker.spaceName)),
      )
      .when(!tile, (el) =>
        el.child(div().flex_none().text_size(11).text_color(t[worker.status] ?? t.dim).child(STATUS_LABEL[worker.status] ?? worker.status)),
      )
      .child(div().flex_1())
      .when(tile, (el) =>
        el.child(
          button(
            t,
            `topbar-expand-${tid}`,
            "放大",
            () => this.openStage(tid, "single", p, snap),
            { compact: true, tooltip: `单独聚焦查看 ${worker.name}` },
          ),
        ),
      )
      .when(!tile, (el) =>
        el.child(
          button(
            t,
            "topbar-grid-toggle",
            grid === "quad" ? "1格" : "2×2",
            () => this.openStage(tid, nextGrid, p, snap),
            {
              compact: true,
              disabled: nextGrid === "quad" && !canQuad,
              tooltip: nextGrid === "quad" ? (canQuad ? "切换为 2×2 实况墙" : "至少需要 2 个运行中 Worker") : "切换为 1格 视图",
            },
          ),
        ),
      )
      .child(
        button(
          t,
          `topbar-peek-${tid}`,
          "Peek",
          () => this.peekWorker(tid),
          { compact: true, disabled: !tid },
        ),
      )
      .child(
        button(
          t,
          `topbar-keep-${tid}`,
          worker.hidden ? "↗ 转Tab" : "↗ 聚焦",
          () => this.keepOrFocus(worker, snap),
          { compact: true, disabled: !tid },
        ),
      )
      .when(!tile, (el) =>
        el.child(
          button(t, "topbar-close", "✕", () => this.closeSelf(), {
            compact: true,
            danger: true,
            tooltip: "关闭实况窗口",
          }),
        ),
      );
  }

  render() {
    const t = theme();
    const p = this.viewProps();
    const snap = collectSnapshot();
    if (p?.mode === "sidebar") return this.renderSidebar(t, p, snap);
    if (p?.mode === "topbar") return this.renderTopbar(t, p, snap);
    return this.renderDock(t, p, snap);
  }
}
