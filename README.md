# Herdr Flow (`hflow`)

**Zero-dependency multi-agent orchestration substrate with 5 composable formations (`race`, `relay`, `pair`, `decompose`, `audit`), controlled Worker data-plane boundaries, and multi-surface real-time Pipe & DAG visualization.**

> 面向异构 Coding Agent 集群的零依赖单文件编排底座：统一三层机制（事件通信 / 共享记忆 / 运行资源）支撑 **赛马、接力、结对、拆解、审计** 五种原子队形，由外层 Skill 灵活串联多 Wave，并在执行期间通过 **Herdr 原生 GPUI 面板 / 终端 TUI / 本地 Web SVG+SSE** 实时展示 Pipe 与 DAG 拓扑。

---

## Architecture Overview / 架构总览

All five formations run on one shared 3-layer substrate and publish a single read-only `GraphSnapshot v1` projection:

```mermaid
flowchart TB
    Skill["Outer Coordinator & Skill (Multi-Wave Strategy)<br/>Handoff via frozen SHA / Next / Verdict — zero rigid wave DSL"]

    subgraph Formations["5 Atomic Execution Formations"]
        Race["race · 赛马择优<br/>Same base, heterogeneous candidates -> Best"]
        Relay["relay · 跨会话接力<br/>Structured Next checkpoints"]
        Pair["pair · 双会话结对<br/>Driver + Navigator @mention loop"]
        Decompose["decompose · DAG 拆解<br/>Contract stubs + disjoint paths (up to 16-way)"]
        Audit["audit · 独立盲审<br/>Frozen SHA read-only verdicts + compare"]
    end

    subgraph Substrate["Unified 3-Layer Substrate (Python 3.10+ Stdlib Only)"]
        L1["L1 Event Comms: Briefings · @mention · cursor/quorum wait · merge/PR announcements"]
        L2["L2 Shared Memory: SQLite WAL Ledger · DAG TaskBoard · Claims · Next · Manifests · Verdicts"]
        L3["L3 Compute Resources: Runner health & failure-domain backoff · Herdr local + SSH/tmux fleet · Verification-first QA"]
    end

    subgraph Viz["Unified Read-Only Pipe & DAG Visualization (GraphSnapshot v1)"]
        Proj["graph.py (SQLite mode=ro) + Atomic viz/*.json cache"]
        Mod["Herdr Desktop Native GPUI Mod<br/>Vector Bezier DAG + click-to-focus/peek"]
        TUI["Terminal CLI & TUI<br/>hflow graph (unicode/mermaid/json/html) & hflow watch"]
        Web["Local Loopback Web UI<br/>hflow ui (Interactive SVG + SSE + offline export)"]
    end

    Skill --> Formations
    Formations --> Substrate
    Substrate --> Proj
    Proj --> Mod
    Proj --> TUI
    Proj --> Web
```

---

## Core Design Principles / 核心特性

1. **Five Formations, One Substrate / 五种队形共用同一套三层底座**
   - `hflow race` — Fan out heterogeneous candidates from a frozen baseline in isolated worktrees, enforce verification-first gating + blind scoring, select `Best` / `unique_pass` / `no_best`.
   - `hflow relay` — Publish structured `Next` checkpoints (`snapshot_sha`, completed/remaining work, next verify command) and resume seamlessly across sessions (`hflow run --from-next <id>`).
   - `hflow pair` — Persistent Driver (write-scoped) + Navigator (read-only) sessions communicating via durable `@mention` events, bounded cycles, and deadlock detection.
   - `hflow decompose` — Contract-first DAG task board scheduling up to 16 concurrent shards with path-overlap checks and isolated/shared workspace verification.
   - `hflow audit` — Freeze an exact `subject_sha`, run independent read-only auditors, and compare structured verdicts (`match_pass`, `match_fail`, `mismatch`, `stale`, `inconclusive`).

2. **Skill-Driven Multi-Wave Orchestration / 策略留给主控与 Skill**
   - `hflow` intentionally avoids rigid `wave` or `pipeline` CLI DSLs. Complex multi-Wave flows (`Wave 1 race → Wave 2 decompose → Wave 3 pair → Wave 4 audit`) are orchestrated by the coordinator following [`skill/SKILL.md`](skill/SKILL.md) and [`rules/AGENTS.md`](rules/AGENTS.md).
   - Cross-Wave Pipe edges are automatically derived from immutable handoff evidence (`Next` checkpoint consumption, `Verdict` references, and frozen `SHA` handoffs) without extra CLI flags.

3. **Strict Worker Boundary / 受控 Worker 数据面**
   - Worker processes run with `HFLOW_WORKER=1` and bound identity (`HFLOW_RUN_ID`, `HFLOW_TASK_ID`, `HFLOW_ATTEMPT_ID`).
   - All control-plane commands (`run`, `race`, `relay`, `pair`, `decompose`, `audit`, `spawn`, `closeout`, `prune`, `graph`, `watch`, `ui`, etc.) are rejected before argument parsing with exit code `3`.
   - Workers may only call the explicit data-plane allowlist when instructed by their briefing: `mention`, `note add/next`, `wait --for`, `artifact add/list`, `verdict submit/show`, `board show`, `status`.

4. **Multi-Surface Real-Time Pipe & DAG Visualization (Read-Only + Jump to Terminal)**
   - **Auto-Open in Herdr Desktop**: When running inside Herdr, `hflow` atomically publishes `~/.herdr/hflow/viz/*.json` and idempotently prepares a background `Herdr Flow` GPUI Mod tab (`focus: false`, never stealing keyboard focus; opt out with `--no-viz` or `HFLOW_VIZ=0`).
   - **Herdr Native GPUI Mod (`mods/hflow-graph/`)**: Native Rust/GPUI vector Bezier DAG (`PathBuilder` + `window.paint_path`), live `watchFolder` updates, narrow timeline mode, read-only inspector, and click-to-jump (`pane.focus` / `terminal.peek`).
   - **Terminal CLI & TUI**: `hflow graph` (`unicode` / `ascii` / `mermaid` / `json` / standalone `html`) and interactive `hflow watch` (zero-dep ANSI alternate-screen observer with `↑↓/jk`, `Enter` peek, `f` focus, `v` evidence, `m` Mermaid).
   - **Local Web UI (`hflow ui`)**: Stdlib `ThreadingHTTPServer` bound strictly to `127.0.0.1` with SQLite `PRAGMA data_version` SSE streaming, interactive zoomable SVG, offline HTML/SVG export, and token-authenticated loopback jump-to-terminal.

5. **Zero External Dependencies / 零依赖单文件分发**
   - Pure Python 3.10+ standard library.
   - `scripts/build.py` bundles all modules into one self-contained executable (`dist/hflow` -> `~/.local/bin/hflow`) with SHA-256 build manifest, atomic replacement, automatic backup (`hflow.prev`), and optional Herdr Mod check + installation.

---

## Quick Start / 快速开始

### 1. Build & Install (CLI + Skill/Rules + Herdr Mod)

```bash
git clone https://github.com/magele758/herdr-flow.git
cd herdr-flow

# Run the full test suite
PYTHONPATH=src python3 -m unittest discover -s tests

# Build standalone executable, verify, install ~/.local/bin/hflow,
# sync Skill/Rules, and check + install ~/.config/herdr-app/mods/hflow-graph
./scripts/install.sh
```

> Use `--no-install-mod` or `--no-sync-rules` with `python3 scripts/build.py --install --verify` if you only want the CLI binary.

### 2. Health Check, Staircase Selftest & Adaptive Models

```bash
# Quick live host/CLI/model diagnostics (text or JSON)
hflow doctor
hflow doctor --json

# Staircase selftest (L0 contract, L1 sandbox E2E, L2 live CLI/catalog, L3 incident audit)
hflow selftest --tier all-offline --json
hflow selftest --tier l2 --json
hflow selftest --tier all

# Repo staircase test runner (L0 <5s fail-fast, L1 parallel + standalone bundle verify)
python3 scripts/check.py --tier l0 --json
python3 scripts/check.py --tier l1 --jobs 4 --build-verify
```

---

## Staircase Testing & Self-Strengthening Loop / 阶梯自检与自进化（L0–L3）

`herdr-flow` enforces a 4-tier zero-dependency testing staircase (`scripts/check.py`, `Makefile`, `.github/workflows/ci.yml`) and a local incident feedback loop (`hflow selftest` / `hflow evolve`):

| Tier | Entrypoint | Scope & SLA |
| --- | --- | --- |
| **L0** | `python3 scripts/check.py --tier l0` / `hflow selftest --tier l0` | Fast unit tests, frozen contracts, worker guard, privacy/generalization guard, stdlib-only AST check, bundle completeness, and auto-replay of `tests/fixtures/incidents/*.json` (`<5s`). |
| **L1** | `python3 scripts/check.py --tier l1 --jobs 4 --build-verify` / `hflow selftest --tier l1` | Parallel integration tests (formations, git snapshots/closeout, fleet, Herdr Mod, web/PTY) + standalone `dist/hflow` offline selftest in an isolated temp sandbox. |
| **L2** | `hflow selftest --tier l2 [--require-cli ...] [--live-smoke]` | Deduplicated parallel host probes (`hc`, `herdr-app`, coding CLIs interactive+headless token-exact flags), live model catalog sanity, heterogeneity check, and opt-in `--live-smoke`. Exits `5` (`EXIT_COMPAT_ERROR`) on CLI flag or model drift. |
| **L3** | `hflow selftest --tier l3` / `hflow evolve ...` | Reviews deduplicated, strictly redacted local incidents (`hflow evolve status|recommend`), safely heals local state (`hflow evolve apply`), or exports privacy-gated L0 regression fixtures (`hflow evolve export-fixture --id <id>`). |

---

## Declarative Adaptive Model Stack / 声明式自适应模型栈

Logical runner slots (`codex`, `claude`, `agy`, `cursor-high`, `grok`, `cursor-mid`, `cursor-sonnet`, `omp`, `omp-glm`, `cursor-low`, `cursor-glm`) resolve dynamically from live multi-CLI discovery, user pins, and rolling empirical telemetry instead of brittle hardcoded model version strings:

```bash
# Inspect resolved slots, sources, and empirical reliability
hflow models show --verbose
hflow models show --tier high --json

# Concurrently discover live models across installed CLIs and show slot diffs
hflow models refresh
hflow models list --cli omp --family glm

# Pin / unpin a logical slot atomically in $HFLOW_HOME/config.json
hflow models pin cursor-high <model-id>
hflow models unpin cursor-high

# Inspect rolling reliability stats & cross-family stack diagnostics
hflow models stats --days 7 --by runner
hflow models doctor
```

### 3. Run Formations

```bash
# Dry-run plan preview (zero side effects)
hflow race --spec-file spec.json --dry-run

# Five atomic formations
hflow race --spec-file race.json
hflow decompose --spec-file decompose.json
hflow pair --spec-file pair.json
hflow relay --spec-file relay.json
hflow audit --spec-file audit.json

# Resume from a relay Next checkpoint
hflow run --from-next <checkpoint-id>

# Plan-first closeout (preview first, apply only with explicit --apply)
hflow closeout --run <run-id>
hflow closeout --run <run-id> --apply

# UI video gate: repeatable acceptance criteria and a second keyframe reviewer.
# The same flags work on run, decompose, race, pair, relay, audit, and ui-verify.
# Keyframe review accepts the grok slot (alongside agy and codex).
hflow run --ui-criteria "primary button is visible" --ui-criteria "no overflow" --ui-dual-review
hflow ui-verify --run <run-id> --reviewer grok --review-mode keyframes --ui-dual-review

# Disk GC is a dry-run plan until --apply. The summary lists reclaimable items and total MB.
hflow prune
hflow prune --days 7 --max-mb 500 --json
hflow prune --apply
```

### 4. Inspect Pipe & DAG Graphs

```bash
# Static Unicode / Mermaid / JSON / offline HTML graph
hflow graph --run <run-id>
hflow graph --run <run-id> --format mermaid
hflow graph --run <run-id> --format html > report.html
hflow graph --batch <batch-id>

# Interactive terminal observer (SSH / tmux / Herdr)
hflow watch --run <run-id>

# Local loopback interactive SVG + SSE web UI
hflow ui --run <run-id>
```

---

## Configuration / 通用配置

`herdr-flow` keeps personal machine details out of source control. Configure optional overrides via environment variables or `~/.herdr/hflow/config.json`:

```json
{
  "git_hub_host": "your-ssh-git-hub",
  "git_hub_base": "~/hflow-git-hub",
  "cursor_models": {
    "cursor-high": "claude-opus-5-5-high",
    "cursor-mid": "grok-4.7-xhigh"
  }
}
```

Supported environment variables:
- `HFLOW_HOME`: Override state/ledger/viz directory (default `~/.herdr/hflow`).
- `HFLOW_LEDGER_DB`: Override SQLite ledger path (default `$HFLOW_HOME/ledger.db`).
- `HFLOW_VIZ=0`: Disable automatic viz cache publishing and background Herdr tab opening.
- `HFLOW_GIT_HUB_HOST` / `HFLOW_GIT_HUB_BASE`: Optional SSH bare-repo hub for multi-machine fleets (falls back to `origin` when unset).
- `HFLOW_CURSOR_MODELS_JSON` / `HFLOW_CURSOR_UNIFIED_MODELS_JSON`: JSON override map for Cursor tier models.
- `HERDR_APP_HOME`: Override Herdr Desktop config directory (default `~/.config/herdr-app`).

---

## Repository Layout / 目录结构

```text
src/hflow/
  contracts.py     # Frozen v3 dataclasses, exit codes, GraphSnapshot v1, user config
  model_stack.py   # Declarative adaptive model discovery, ranking, pinning & catalog cache
  ledger.py        # SQLite WAL authoritative store, telemetry & redacted incident ledger
  comms.py         # L1 Event Comms (briefings, mentions, cursor/quorum wait)
  memory.py        # L2 Shared Memory (DAG board, claims, Next, manifests, verdicts)
  resources.py     # L3 Compute Resources (runner probes, failure-domain backoff, verify)
  fleet.py         # SSH/tmux multi-machine fleet & optional Git branch hub
  qa_closeout.py   # Verification-first QA loop & plan-first Git closeout
  prune.py         # Disk GC for UI scratch, expired media, and orphaned temp dirs
  formations.py    # 5 formations orchestrator (race, relay, pair, decompose, audit, solo)
  executor.py      # Herdr / headless / remote SSH-tmux worker execution
  v1_driver.py     # Interactive Herdr terminal launcher, wait guard & v1 batch compat
  graph.py         # SQLite mode=ro GraphSnapshot v1 projector & automatic Pipe lineage
  viz_auto.py      # Idempotent background Herdr tab opener & atomic viz publisher
  viz_tui.py       # Zero-dep Unicode/ASCII/Mermaid renderer & ANSI alternate-screen TUI
  viz_web.py       # Loopback HTTP + SSE interactive SVG viewer & standalone HTML export
  selftest.py      # Staircase selftest (L0-L3), privacy redactor & local evolution engine
  cli.py           # Unified CLI entrypoint & global HFLOW_WORKER=1 guard
mods/hflow-graph/  # Herdr Desktop Native GPUI Mod (PathBuilder vector DAG)
scripts/           # Zero-dep bundler (build.py), staircase test runner (check.py) & install.sh
skill/ & rules/    # Coordinator Skill playbook (SKILL.md) & auto-routing rules (AGENTS.md)
tests/             # Comprehensive stdlib unittest suite + redacted incident fixtures
```

---

## License

[MIT](LICENSE)
