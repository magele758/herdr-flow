<p align="center"><strong>English</strong> | <a href="README.zh-CN.md">简体中文</a></p>

<h1 align="center">herdr-flow (<code>hflow</code>)</h1>

<p align="center">
  <strong>Run a herd of heterogeneous coding agents like one disciplined engineering team.</strong><br/>
  Codex, Claude, Cursor, Grok, OMP, and AGY — racing, relaying, pairing, decomposing, and auditing<br/>
  on one durable SQLite WAL substrate, with every handoff pinned to a frozen SHA and run-scoped closeout planned first.
</p>

<p align="center">
  <a href="https://github.com/magele758/herdr-flow/actions/workflows/ci.yml"><img alt="Staircase CI" src="https://github.com/magele758/herdr-flow/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Version 3.0.0" src="https://img.shields.io/badge/version-3.0.0-2f81f7">
  <img alt="Python 3.10+ POSIX" src="https://img.shields.io/badge/python-3.10%2B%20(macOS%2FLinux)-3776ab">
  <img alt="Zero runtime dependencies" src="https://img.shields.io/badge/runtime%20deps-0-2ea043">
  <img alt="Single-file binary" src="https://img.shields.io/badge/ships%20as-one%20file-8957e5">
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-eab308"></a>
</p>

<p align="center">
  <a href="#why">Why</a> ·
  <a href="#sixty-seconds">60-second tour</a> ·
  <a href="#formations">5 Formations</a> ·
  <a href="#substrate">Substrate &amp; Airlock</a> ·
  <a href="#surfaces">Live Surfaces</a> ·
  <a href="#platform">Platform</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#reference">Reference</a>
</p>

---

`hflow` is a local-first orchestration control plane for heterogeneous coding-agent CLIs on macOS and Linux. You (or your coordinating agent) choose a **formation**; `hflow` freezes the baseline commit, dispatches workers with written briefings and scoped workspaces (isolated git worktrees by default, or disjoint shared paths when requested), runs your hard `verifyCommand`, brings in a **different model family** for read-only review, records all state in a SQLite WAL ledger, and projects the Pipe and DAG live — in Herdr Desktop, in your terminal, or in a loopback browser tab. In v3, `closeoutPolicy.mode` defaults to `manual`, so run-scoped `hflow closeout --run "$RUN_ID"` previews the landing plan first and mutates Git/PRs only when you pass `--apply` (unless automatic landing is explicitly configured).

Built exclusively on the **Python 3.10+ standard library** (zero third-party runtime dependencies; uses POSIX `fcntl` locking) and bundled into **one standalone executable** (`~/.local/bin/hflow`).

<a id="why"></a>

## Why herdr-flow

One agent grades its own homework. Ad-hoc terminals give you colliding diffs, forgotten baselines, and vanished scrollback. Single-vendor swarms still share one model family's blind spots. `hflow` turns multi-agent work into a repeatable, auditable engineering process:

| Capability | Single Agent | Ad-Hoc Terminals | Single-Vendor Swarm | **herdr-flow (`hflow`)** |
| :--- | :--- | :--- | :--- | :--- |
| **Model & CLI diversity** | 1 CLI, 1 family | Manual switching | Vendor-locked pool | **6 coding CLIs** (`codex`, `claude`, `cursor-agent`, `grok`, `omp`, `agy`) — true cross-family racing & blind auditing |
| **Exploring approaches** | One guess at a time | N windows, manual diffing | Flat queue | `race`: **2–16** heterogeneous candidates from one frozen SHA → `Best` / `unique_pass` / `no_best` |
| **Who judges the work** | The author | Whoever reads scrollback | Same model family | Hard `verifyCommand` first, then an independent read-only auditor from a **different model family** |
| **Parallel implementation** | — | Merge collisions | Soft prompt boundaries | Contract-first DAG with `FIRST_COMPLETED` worktree merges and automatic upstream handoffs. Quota-balanced runner reuse across **4–16** parallel shards. The per-host limit defaults to **16**, or **32** locally under Turbo, and is clamped to **1–64**. Native multi-agent guidance also covers `simple` tasks and all audit depths in Turbo. |
| **Recovering from stalls** | Retry and hope | Restart from scratch | Global retries | Same-error fingerprinting emits `escalation.triggered`; coordinator pivots **only the stuck shard** to `pair` or `race` |
| **Session & quota limits** | Start over | Copy-paste summaries | Ephemeral state | Quota/credit exhaustion is detected at startup and mid-run (`quota_exhausted`) and the shard automatically fails over to another healthy runner (ranking **different quota buckets** first — same tier, then adjacent tiers — before same-bucket fallback; strict cross-family heterogeneity kept, workspace progress preserved); `relay` publishes immutable `Next` checkpoints (single-consumer CAS) and `hflow run --from-next` resumes cleanly |
| **Authoritative state** | Chat context | Terminal screen | Proprietary cloud | **20 tables** in one SQLite WAL ledger (events, boards, claims, checkpoints, SHA-256 manifests, verify cache, verdicts, telemetry, deliveries) |
| **Worker CLI boundary** | Full CLI access | Unbounded recursion | Prompt-only guardrails | `HFLOW_WORKER=1` CLI airlock: **8-command data plane**, 37 control-plane commands and 5 data-plane subcommands rejected **pre-argparse** with exit `3` |
| **Landing changes** | Manual | Manual | Often auto-commits | Plan-first `hflow closeout` and opt-in autonomous `hflow deliver` with a Release Judge and deterministic release gates |

<a id="sixty-seconds"></a>

## See a full multi-wave run in 60 seconds

Here is an illustrative multi-wave arc showing how a coordinator drives a real subsystem across waves without losing control. Every wave is one atomic `hflow` formation; waves hand off **only** through immutable evidence (a frozen `SHA`, a `Next` checkpoint ID, or a `Verdict` ID), and `GraphSnapshot v1` links the Pipe automatically.

```mermaid
flowchart LR
    W0["Wave 0 · coordinator<br/>contract stubs<br/>green baseline"]
    W1["Wave 1 · race<br/>3 heterogeneous candidates<br/>verify + cross-family audit"]
    W2["Wave 2 · decompose (worktree)<br/>16 DAG shards in parallel"]
    ESC{{"escalation.triggered<br/>shard-07 fails retry<br/>with same fingerprint"}}
    W3["Wave 3 · pair<br/>Driver + Navigator<br/>on shard-07 only"]
    REINT["Reintegrate &amp; verify<br/>merge healthy shards + shard-07<br/>(+ optional integrated uiVerify)"]
    W4["Wave 4 · audit<br/>detached cross-family<br/>blind audit"]
    CO["closeout<br/>plan first, then --apply"]

    W0 -- "baseline SHA" --> W1
    W1 -- "verified Best SHA" --> W2
    W2 -.-> ESC
    ESC -.-> W3
    W3 -- "fixed shard SHA" --> REINT
    W2 -- "15 accepted shards" --> REINT
    REINT -- "integration SHA" --> W4
    W4 -- "pass Verdict" --> CO
```

```bash
# Illustrative coordinator script (assumes spec files prepared outside the repo under /tmp/).
set -euo pipefail

# Wave 0 — coordinator lands compilable contract stubs on a clean, green baseline.

# Wave 1 — race: 3 heterogeneous candidates from the same frozen baseline.
# Use the run's top-level subject_sha (captures any post-QA update) after checking ok == true.
RACE_OUT=$(hflow race --spec-file /tmp/race.json --json)
BEST_SHA=$(printf '%s' "$RACE_OUT" | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d.get("ok") and d.get("subject_sha"), d.get("reason")
print(d["subject_sha"])
')

# Wave 2 — decompose (isolation: "worktree") across a 16-shard contract-first DAG.
# If 15 shards accept and shard-07 hits the same error twice after retry, the run exits 1
# with status=failed while preserving the 15 merged shards at PARTIAL_SHA.
DECOMPOSE_RC=0
DECOMPOSE_OUT=$(hflow decompose --spec-file /tmp/decompose.json --target-sha "$BEST_SHA" --json) || DECOMPOSE_RC=$?
PARTIAL_SHA=$(printf '%s' "$DECOMPOSE_OUT" | python3 -c '
import json, sys
d = json.load(sys.stdin)
if not d.get("ok"):
    assert d.get("reason") == "shards_failed" and "shard-07" in (d.get("failed_tasks") or {}), d
print(d["subject_sha"])
')

# Wave 3 — pivot ONLY the stuck shard to pair on PARTIAL_SHA (with integrated uiVerify
# configured in /tmp/shard-07-pair.json if UI verification is desired on the delivery worktree).
PAIR_OUT=$(hflow pair --spec-file /tmp/shard-07-pair.json --target-sha "$PARTIAL_SHA" --json)
read -r LAND_RUN INTEGRATION_SHA < <(printf '%s' "$PAIR_OUT" | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d.get("ok") and d.get("status") == "awaiting_closeout", d
print(d["run_id"], d["subject_sha"])
')

# Wave 4 — independent cross-family blind audit on the frozen integration SHA.
# Exits non-zero under set -e if verification or the audit fails, blocking closeout below.
hflow audit --spec-file /tmp/audit.json --target-sha "$INTEGRATION_SHA" --json >/dev/null

# Closeout — preview plan on the deliverable run, then land explicitly.
hflow closeout --run "$LAND_RUN"
hflow closeout --run "$LAND_RUN" --apply
```

Meanwhile, `hflow graph` (as well as the Herdr Desktop tab and `hflow ui`) derives the cross-wave Pipe automatically from `--target-sha`, `--from-next`, and `--mainline-verdict` — zero `--pipe` flag needed (manual-closeout runs awaiting landing display `awaiting_closeout`):

```text
Pipe
  [W1 + race · awaiting_closeout] ──▶ sha [W2 ! decompose · failed (15/16 accepted)]
  ──▶ sha [W3 + pair · awaiting_closeout] ──▶ sha [W4 + audit · completed]
  ! failed W2 decompose · Wave 2 · decompose 16-way
  Layer 0 (width 2)
  + accepted ├─ task · shard-01
  + accepted ├─ task · shard-02
  Layer 1 (width 14)
  + accepted ├─ task · shard-03
  ! failed   ├─ task · shard-07  (escalation.triggered -> pair)
  + accepted ├─ task · shard-16
```

There is **intentionally no `wave` command and no static pipeline DSL**. Multi-wave strategy lives with the outer coordinator (a human or an agent following [`skill/SKILL.md`](skill/SKILL.md)); `hflow` supplies the atomic formations and durable handoff substrate.

<a id="formations"></a>

## Five formations, one decision

Choose by the **primary deliverable**. Only these five have dedicated top-level shortcut commands; `auto` (automatic routing) and `solo` (single-worker run) are modes on the universal front door `hflow run --mode auto|solo` (not top-level commands).

| When you need to… | Formation | Shortcut | Core mechanism | Proof of done |
| :--- | :--- | :--- | :--- | :--- |
| Explore competing designs & keep the best | **race** | `hflow race` | Frozen base, isolated worktrees, heterogeneous candidates, identical verify + cross-family audit | `Best` / `unique_pass` + runner-up reference note |
| Continue work across sessions or days | **relay** | `hflow relay` | Immutable `NextCheckpoint` records, single-consumer CAS resume | Checkpoint consumed + verified continuation (or `paused` at `max_relays`) |
| Crack one stubborn bottleneck with tight review | **pair** | `hflow pair` | Write-scoped Driver + cross-family read-only Navigator over durable `@mention` | Consensus pass or deadlock `Next` checkpoint |
| Build modules or research in wide parallel | **decompose** | `hflow decompose` | Contract stubs, DAG `TaskBoard`, streaming `worktree` merges or disjoint `shared` paths | All shards accepted + integration verify |
| Independently verify a specific commit | **audit** | `hflow audit` | Frozen SHA (or clean `HEAD`), isolated read-only verification + audit | Passing verdict & optional `verdict compare` outcome |

<details>
<summary><strong>race</strong> — parallel heterogeneous exploration, verification-first selection</summary>

- Spawns **2–16** candidates (default **3**) from one frozen `base_sha`, each in its own isolated git worktree. Default keeps one candidate per real model family, honors effective `model_stack.tiers` slot priority, and ranks healthy runners ahead of empirically degraded ones in both Balanced and Turbo profiles unless explicitly requested; `--allow-same-family` relaxes candidate deduplication (cross-family auditing still applies).
- Every candidate runs the same hard `verifyCommand`, then a cross-family read-only auditor scores eligible candidates. Qualifying requires **both** a passing hard verification (`verification.passed`) and a passing audit verdict. Passing candidate verdicts retain non-blocking findings. With equal audit scores, fewer findings rank ahead of runner tier and reliability.
- Outcomes: `Best` (2+ qualified candidates, ranked by score), `unique_pass` (1 qualified candidate), or `no_best` (0 qualified). When ranked, a coordinator note records the runner-up's runner, hypothesis, summary, branch, and `git diff <base> <sha>` command.
- Chain directly on the winner with `--post-mode audit` (extra independent audit that prefers a family different from the candidate auditor, reusing it only if no other healthy family is available) or `--subtasks-file` (decompose from the winning workspace).

</details>

<details>
<summary><strong>relay</strong> — structured cross-session baton handoffs</summary>

- Workers publish structured `NextCheckpoint` records (`hflow note next`): `snapshot_sha`, completed work, remaining items, failed dead ends, passing tests, and next instructions.
- Each checkpoint ID is immutable and consumed at most once via compare-and-swap (a duplicate consume raises `LedgerConflictError`, exit `6`).
- Resume from any fresh session with `hflow run --from-next "$CHECKPOINT_ID"`; the next turn cuts a fresh worktree directly from `snapshot_sha`. Reaching `max_relays` without `done=true` exits `0` with `ok=true`, `passed=false`, `status="paused"`, and the latest `Next` checkpoint ID ready for continuation.

</details>

<details>
<summary><strong>pair</strong> — persistent Driver + cross-family read-only Navigator</summary>

- A write-scoped **Driver** owns a dedicated worktree; a **Navigator** from a different model family reviews each snapshot in a detached read-only clone (falling back to headless read-only review when no interactive Navigator session submits a verdict).
- Both communicate through durable `@mention` events (`hflow mention` + `hflow wait --for mention`), bounded by `max_pair_cycles` (default `4`) and `pair_timeout_secs` (default `1200`).
- Same-error fingerprinting stops infinite loops: repeating the same failure fingerprint exits with `pair_deadlock` and publishes an unfinished `Next` checkpoint for coordinator review or escalation to `race`.

</details>

<details>
<summary><strong>decompose</strong> — contract-first DAG with streaming worktree merges (up to 64 concurrent jobs per host)</summary>

- Tasks declare `depends_on`, `allowed_paths`, `runner_hint`, `required_checks`, and `priority`. In `worktree` mode, an event-driven DAG scheduler uses `FIRST_COMPLETED`. Each shard merges as soon as it passes its `required_checks`, freeing its downstream dependents to start while unrelated siblings keep running.
- Downstream briefings include each merged upstream shard's SHA and available `changed_files`, registered `artifacts`, and excerpts from `hflow note add` notes. Briefings also include sibling write-scope boundaries.
- The scheduler reuses runners across concurrent shards, balancing in-flight load across runners and quota buckets with latency-, complexity-, and reliability-weighted routing (`rank_runners_by_latency_and_complexity`), while keeping healthy runners ahead of empirically degraded ones and breaking equal-load ties by configured `model_stack.tiers` slot priority. Plan for **4–16** parallel shards on medium-to-large work, preferably **6–16** where scopes and capacity permit. Concurrency defaults to **16** shards per host (or **32** locally under Turbo) and is clamped to **1–64** via `HFLOW_MAX_CONCURRENT_JOBS`, `default_max_concurrent`, or per-host `machine_concurrency`. Both `balanced` and `turbo` stay local-first by default (`target_host="auto"` does not auto-spill coding agents to remote hosts unless an explicit non-local `--host` or `fleet.allow_remote_spillover=true` is configured); when remote spillover is explicitly enabled, fleet capacity sums available slots across online hosts. In isolated `decompose` with `>= 4` shards, once `>= 75%` of shards are merged, a lone straggler with no local commit exceeding `2×` median shard duration (and `>= HFLOW_STRAGGLER_MIN_SECS`, default `60 s`) can trigger an optional quality-gated cross-family hedge.
- Worker briefings include CLI-specific guidance to use host-native multi-agent or subagent capabilities adaptively by complexity and role: Balanced skips `simple` tasks, while Turbo adapts fan-out (`simple` 0–2, `medium` 2–4, `complex` 3–4 / up to 4–8, and read-only auditors across all audit depths capped at 0–2 so auditors never over-fan-out into timeouts). Set `HFLOW_INTERNAL_MULTI_AGENT=0` to disable the guidance in either profile.
- In `shared` mode, workers write to disjoint paths in the integration checkout. Each wave snapshots the combined tree before running per-shard checks concurrently in verification clones. Failed checks leave the shared edits in place. During `check_shard`, verification clones mirror `.gitignore`d files matching the board's component-scoped `allowed_paths` rules — including whole-repository scopes (`["."]`, `["./"]`, and canonical normalized `[]`) — via `_ScopePattern.matches_path`, preserving raw NUL-delimited Git filenames without whitespace stripping and skipping `.hflow`, `.agent-state`, `__pycache__`, `.pytest_cache`, `node_modules`, `.venv`, `venv`, `.tox`, `.mypy_cache`, `.ruff_cache`, and `.nox` unless explicitly targeted, with path-containment and symlink-escape guards (including `.git` target checks); when mirrored or source-symlinked artifacts are present, checks run locally without `verify_cache` (`force_local=True`, `use_cache=False`). Across sequential `required_checks` (`len > 1`) on the same commit, per-step `verify_cache` is disabled (`use_cache=False`) and all commands run sequentially inside one held compute slot (`ComputePool.run_command_sequence` / `ResourceManager.run_verification_sequence`) without `git clean` between steps, stopping immediately on the first non-passing step (including remote log-save or subject-SHA errors) so overall `verify_passed` never masks an earlier failure, restarting from check #1 on remote failover or local fallback (and running prerequisite checks before targeted fail-first reruns when `index > 1`). With `qaPolicy.enableAutoEscalation` (default `true`), eligible failed shards get one same-runner retry with error feedback. These isolated retries also run concurrently in both modes. A repeated error fingerprint emits `escalation.triggered` (`next_mode=pair`) so the coordinator can pivot just that shard.
- Worker shard briefings in `decompose` are **shard-scoped** (`repo_rules.evaluate_repo_rules(..., shard_scoped=True)`): non-readonly worker shards (excluding `integrator`, `auditor`, and `judge`) keep coding/safety constraints plus `SHARD_SCOPE_TEST_CONSTRAINT`, while pack-level acceptance criteria, extra verify commands, and briefing blocks are stripped so full-repo suites, builds, and evaluations run only at integration/QA/closeout/deliver.
- Isolated worktrees and shard verification clones hydrate gitignored dependencies (including monorepo `node_modules` and symlinked dependency sources) and build artifacts (`dist/`, `build/`, `out/`, `.next/`, `*.tsbuildinfo`) via copy-on-write (APFS clonefile or Linux reflink), rewriting intra-repo relative workspace and `.bin/*` symlinks so monorepo packages resolve cleanly inside the worktree. Filesystems without copy-on-write symlink dependencies and use bounded copies for artifacts. Post-hydration preflight (`preflight_hydrated_workspace`) validates toolchain/workspace links up front and auto-repairs broken links or reports `warnings` before workers start coding. Hydrated paths stay gitignored. Configure hydration with `HFLOW_WORKSPACE_HYDRATION=auto|cow|symlink|copy|off` or `.hflow/hydrate.json`.

</details>

<details>
<summary><strong>audit</strong> — isolated read-only verification on a frozen commit</summary>

- Audits an explicit `targetSha` — or clean committed `HEAD` (excluding dirty working-tree files) when `targetSha` is omitted. Verification runs in a detached clone pinned to `subject_sha`, while the read-only audit agent executes in a separate temporary worktree.
- Overall `ok`/`passed` requires both a passing hard verification (`verify_passed`) and a passing audit verdict (omitting `verifyCommand` still allows an auditor to record a verdict, though `verify_passed` remains `false`).
- Pass `--mainline-verdict` on `hflow audit` for automatic comparison, or compare any two verdicts directly with `hflow verdict compare --run "$RUN_ID" --audit "$AUDIT_ID" --against "$MAINLINE_ID"` on matching `subject_sha` and `criteria_rev` → `match_pass`, `match_fail`, `mismatch`, `stale`, or `inconclusive`.
- Code blind-audit P0 redlines are reserved for default/common production data loss, security escalation, core contract breakage, severe regressions, or test/formal failures. Artificial extreme adversarial environments—such as `HFLOW_HOME` inside a Git repository or exotic filesystem xattr/non-standard-kernel boundaries—are advisory `[P1]`/`[P2]` with modest score deductions and cannot veto `PASS`. Structured verdicts add `correctness`, `architecture`, `edge_cases`, and `tests` subscores while remaining 100% backward compatible with legacy verdict JSON. Oversized diffs (>3,000 total lines or >1,500 lines in one file) receive a non-blocking split-PR notice.

</details>

### Multi-wave playbooks

The five multi-wave playbooks below ship in [`skill/SKILL.md`](skill/SKILL.md) (while [`rules/AGENTS.md`](rules/AGENTS.md) provides concise coordinator routing and worker boundary rules). Workers never start the next wave — between waves, the coordinator inspects the actual frozen SHA, paths, and verification logs before choosing the next formation:

| Scenario | Recommended wave sequence | Immutable handoff evidence |
| :--- | :--- | :--- |
| **Large delivery** | Contract stubs (green baseline) → `race` → `decompose` → `audit` → `closeout --apply` | `Best` SHA → Integration SHA → Audit `Verdict` |
| **Local stall pivot** | `decompose` (`worktree`) → `escalation.triggered` → targeted `pair` or `race` on failed shard → reintegrate & verify | Stuck shard SHA + error fingerprint → Fixed SHA |
| **Research then build** | `decompose` (`shared` read-only research, disjoint report paths) → stubs → `decompose` → `audit` | Report manifest → Baseline SHA → Integration SHA |
| **Cross-session work** | Any verified wave → `relay` `Next` checkpoint → `hflow run --from-next` | Immutable `Next` ID + frozen `snapshot_sha` |
| **UI / workflow loop** | Dev trial + `ui-verify` → `pair` if stuck → integrated `uiVerify` (or worktree-scoped `ui-verify`) → `ui-verify show --open` → `closeout` | Video/telemetry Manifest + `ui_visual` Verdict |

<a id="substrate"></a>

## One substrate, one airlock

Every formation runs on one zero-dependency 3-layer substrate, and every worker calls `hflow` through a strict CLI airlock.

```mermaid
flowchart TB
    C["Coordinator + Skill<br/>chooses formations · writes briefings · owns closeout"]

    subgraph FM["5 Atomic Formations (+ hflow run --mode auto|solo)"]
        direction LR
        F1["race"] --- F2["relay"] --- F3["pair"] --- F4["decompose"] --- F5["audit"]
    end

    subgraph WK["Workers behind HFLOW_WORKER=1 CLI Airlock"]
        direction LR
        K1["codex"] --- K2["claude"] --- K3["cursor-agent"] --- K4["grok · omp · agy"]
    end

    subgraph SB["Unified 3-Layer Substrate · Pure Python 3.10+ Stdlib"]
        L1["L1 Event Comms<br/>Briefings · @mention · cursor/quorum wait · merge/PR notices"]
        L2["L2 Shared Memory<br/>SQLite WAL (20 tables) · DAG board · claims · Next · SHA-256 manifests · verify cache · verdicts · deliveries"]
        L3["L3 Compute Resources<br/>Runner probes · failure-domain backoff · Herdr split grid · headless · SSH + tmux"]
    end

    G["GraphSnapshot v1<br/>SQLite mode=ro projection"]

    C --> FM
    FM --> WK
    WK -- "8-command data plane only" --> SB
    FM --> SB
    SB --> G
    G --> V1["Herdr GPUI Mod"]
    G --> V2["hflow graph · hflow watch"]
    G --> V3["hflow ui"]
```

| Layer | Engineering guarantees |
| :--- | :--- |
| **L1 Event Comms** | SQLite-first durable event log — terminal scrollback is never state. Oversized event payloads (`> 16 KiB` or linked via `payload_ref`) are compacted automatically and `execution_finished` records slim metadata without duplicating large transcripts. Structured `Briefing` delivery, bounded `@mention` messaging (up to 50/attempt, 8,000 chars) with advisory `hc send --if idle` wakeups, `wait --for` with cursor / quorum / `--heterogeneous` filtering, plus `merge.announced` and `pr.opened` announcements. |
| **L2 Shared Memory** | Authoritative SQLite WAL (`PRAGMA journal_mode=WAL`, `BEGIN IMMEDIATE`) across **20 tables** (`runs`, `events`, `boards`, `board_tasks`, `attempts`, `write_claims`, `briefings`, `notes`, `next_checkpoints`, `manifests`, `verify_results`, `verify_cache`, `verdicts`, `runner_health`, `quota_buckets`, `quota_leases`, `event_acks`, `runner_telemetry`, `incidents`, `deliveries`). Symlink-safe SHA-256 Artifact Manifests (`O_NOFOLLOW`, 100 MiB cap) and leased Write Claims. |
| **L3 Compute Resources** | Binary-deduplicated single-flight `--help` / catalog probes with a 300 s disk TTL warm cache (`$HFLOW_HOME/cache/cli-probe-cache.json`, shared across CLI probes, model discovery, Cursor dialect checks, and `herdr-app` checks) and host-specific failure-domain backoff (`cli_compat` / `missing_key` / `quota_exhausted`: blocked 1,800 s; `auth`: blocked 900 s; `rate_limit`: degraded 180 s; `network`: degraded 30 s). Runtime quota/credit exhaustion (`QUOTA_EXHAUSTED`) is detected fast on post-dispatch delta output (ignoring echoed prompts, neutral `[Failover Handoff]` notes, quoted text, and code blocks) — at startup and mid-run — then the exhausted slot enters durable cross-run 30-min `quota_exhausted` cooldown (keeping explicit `cli:model` keys model-scoped) and the worker automatically fails over (redacted `runner.failover` event) to a healthy replacement, ranking cross-bucket candidates ahead of same-bucket candidates (same tier first, then adjacent tiers within each group), continuing in the same workspace (with best-effort remote partial-work salvage) and preserving strict cross-family heterogeneity. Herdr multi-column split grid (`4` rows/column), headless process groups, remote SSH + tmux placement, and `SIGTERM`-safe teardown of process groups, panes, and aborted worktrees. |

### The Worker CLI Airlock (`HFLOW_WORKER=1`)

The airlock enforces **hflow CLI access control** via environment-bound identity — it prevents workers from recursively dispatching Herdr Flow or mutating coordinator state through `hflow` (it is a CLI guard, not an OS-level shell sandbox or cryptographic identity system). v3 worker launches inject `HFLOW_WORKER=1` plus required `HFLOW_RUN_ID`, `HFLOW_TASK_ID`, and `HFLOW_ATTEMPT_ID` (`HFLOW_ACTOR` defaults to `HFLOW_TASK_ID` when unset; `HFLOW_ROLE` is optional; legacy v1 `spawn` sets `HFLOW_WORKER=1` without v3 binding variables).

| 37 blocked control-plane names (rejected **pre-argparse**, exit `3`) | Exhaustive 8-command Worker data-plane allowlist |
| :--- | :--- |
| `agy-switch`, `audit`, `close`, `closeout`, `compute`, `config`, `cursor-models`, `decompose`, `deliver`, `doctor`, `evolve`, `executors`, `fix`, `graph`, `merge`, `models`, `nodes`, `pair`, `prune`, `race`, `relay`, `resume`, `retro`, `retry`, `rules`, `run`, `selftest`, `sound`, `spawn`, `stop`, `switch`, `sync-nodes`, `tail`, `ui`, `ui-verify`, `verify`, `watch`. The subcommands **`board apply`**, **`verdict compare`**, **`research init`**, **`research index`**, and **`research promote`** are also blocked. | • `hflow mention <target> --text ...` — message a participant in the bound run<br/>• `hflow note add` / `hflow note next` — record progress or publish a `Next` checkpoint<br/>• `hflow wait --for <type>` — wait for bound-run events (`--batch` rejected, exit `3`)<br/>• `hflow artifact add` / `hflow artifact list` — register or list SHA-256 manifests<br/>• `hflow verdict submit` / `hflow verdict show` — submit/view verdicts (`ui_visual` blocked, exit `3`)<br/>• `hflow board show` — inspect the bound run's DAG task board<br/>• `hflow status` — inspect the bound run only (`--batch` ignored, foreign `--run` rejected with exit `3`)<br/>• `hflow research list` / `hflow research show` — read project-scoped research topics and documents (`init`, `index`, and `promote` blocked, exit `3`) |

Post-parse runtime identity validation (missing `HFLOW_RUN_ID`/`HFLOW_TASK_ID`/`HFLOW_ATTEMPT_ID`, cross-run `--run`, `wait --batch`, or `verdict submit` with `kind="ui_visual"`) also exits `3` (`EXIT_FORBIDDEN`).

**Standard exit codes (`0`–`6`)**

| `0` | `1` | `2` | `3` | `4` | `5` | `6` |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `OK` | `FAILED` | `INVALID_INPUT` | `FORBIDDEN` | `TIMEOUT` | `COMPAT_ERROR` | `CONFLICT` |
| Success | Run / gate failed | Bad spec or flag | CLI airlock / identity violation | Event wait timed out | L2 CLI or model drift | Ledger conflict (CAS) |

### Verification-first QA & closeout semantics

- **Verification before opinion**: Whenever `verifyCommand` is configured, it runs before any audit (`race` candidates require `verification.passed` to qualify; QA or standalone `audit` with an omitted command can still invoke a read-only auditor). Failures enter a bounded repair loop with a hard ceiling (`max_fix_rounds` default `2`, clamped `1–10` in QA, never unbounded; `trivial` tier capped at `3`) with severity-gated auditing (`classify_audit_defects` blocks on P0 defects and treats explicit P1/P2 findings as non-blocking advisories), same-error fingerprinting, 2-round non-convergence early stop (`qa_non_convergence` with consolidated summary), duration and CLI-reported cost circuit breakers for `high`/`critical` tiers, QA score-plateau detection (`plateau_delta` default `0.05`, `plateau_switch_rounds` default `2`, `plateau_abort_rounds` default `3`; camelCase aliases accepted), and `switch_runner` / `escalate_formation` signals. From round 2 onward, QA re-audits use incremental diff (`incremental_base_sha..HEAD`) plus the prior defect checklist so follow-up audits stay fast and focused. Scored rounds that do not improve over the best score by at least `plateau_delta` increment the streak (unscored rounds leave the streak intact without repeating a switch): hitting `plateau_switch_rounds` emits `switch_runner`, and hitting `plateau_abort_rounds` aborts with `action="abort_plateau"` (`qa_score_plateau`). Round `4`/`7` and 4-round same-error formation escalations also carry a `next_runner`, and the orchestrator selects a healthy alternate runner via `_pick_failover_runner` whenever the suggested runner is missing, empty, exhausted, invalid, same as primary, or during `escalate_formation`. Clean committed trees reuse passing results across isolated worktrees and audit clones via canonical-repo SQLite `verify_cache`, retries prioritize up to 16 extracted `[Fail-First Targets]` before rerunning the full suite, and remote infrastructure failures (`remote_env_error`) are isolated from code failures without triggering worker retries or reliability penalties (see [Remote Compute Pool](#compute-pool)). QA fixers (`role="qa_fix"`) skip internal multi-agent fan-out and full-repo `verify_command` / closeout `repo_rules` duplication, fixing reported defects directly and running only targeted defect tests before outer QA verification.
+ **Verification before opinion**: Whenever `verifyCommand` is configured, it runs before any audit (`race` candidates require `verification.passed` to qualify; QA or standalone `audit` with an omitted command can still invoke a read-only auditor). Failures enter a bounded repair loop with a hard ceiling (`max_fix_rounds` default `2`, clamped `1–10` in QA, never unbounded; `trivial` tier capped at `3`) with severity-gated auditing (`classify_audit_defects` blocks on P0 defects and treats explicit P1/P2 findings as non-blocking advisories), same-error fingerprinting, 2-round non-convergence early stop (`qa_non_convergence` with consolidated summary), duration and CLI-reported cost circuit breakers for `high`/`critical` tiers, QA score-plateau detection (`plateau_delta` default `0.05`, `plateau_switch_rounds` default `2`, `plateau_abort_rounds` default `3`; camelCase aliases accepted), and `switch_runner` / `escalate_formation` signals. From round 2 onward, QA re-audits use incremental diff (`incremental_base_sha..HEAD`) plus the prior defect checklist so follow-up audits stay fast and focused; auditors can also receive `--incremental-from <sha>` and `--prior-verdict <id>`, which automatically loads `prior_defects`. The code blind audit draws a firm P0 redline: P0 defects block, while extreme adversarial-environment cases are advisory [P1]/[P2] with a modest score deduction and do not veto PASS. Audits report four subscores—`correctness`, `architecture`, `edge_cases`, and `tests`—while accepting legacy verdict JSON that has no dimension fields. Oversized diffs (>3,000 total lines or >1,500 lines in one file) produce a non-blocking split-PR notice. Built-in QA uses incremental re-audit for `qa_round>=2`; both built-in QA and repeated outer audit calls stop after 2 consecutive non-converging rounds with structured `needs_human_triage` details. Scored rounds that do not improve over the best score by at least `plateau_delta` increment the streak (unscored rounds leave the streak intact without repeating a switch): hitting `plateau_switch_rounds` emits `switch_runner`, and hitting `plateau_abort_rounds` aborts with `action="abort_plateau"` (`qa_score_plateau`). Round `4`/`7` and 4-round same-error formation escalations also carry a `next_runner`, and the orchestrator selects a healthy alternate runner via `_pick_failover_runner` whenever the suggested runner is missing, empty, exhausted, invalid, same as primary, or during `escalate_formation`. Clean committed trees reuse passing results across isolated worktrees and audit clones via canonical-repo SQLite `verify_cache`, retries prioritize up to 16 extracted `[Fail-First Targets]` before rerunning the full suite, and remote infrastructure failures (`remote_env_error`) are isolated from code failures without triggering worker retries or reliability penalties (see [Remote Compute Pool](#compute-pool)). QA fixers (`role="qa_fix"`) skip internal multi-agent fan-out and full-repo `verify_command` / closeout `repo_rules` duplication, fixing reported defects directly and running only targeted defect tests before outer QA verification.
- **CLI usage cost**: `runner_telemetry` adds nullable `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `cost_usd_micros`, `usage_source` (`cli_json`, `cli_text`, or `absent`), and `run_id`. Worker completion parses structured JSONL and plain-text usage summaries across supported CLIs (codex, claude, cursor, grok, agy/Gemini, omp) from worker logs and tail output without estimating missing tokens. For `high` and `critical`, `max_cost_usd` trips only when summed CLI-reported (`cli_json` / `cli_text`) dollars reach the cap. `usage_source=absent` does not trip it, and duration is never converted into dollars.
- **Prefix affinity**: `relay --from-next` resumes on the checkpoint runner when that runner is still available, otherwise on the same CLI and `model_family`. The same preference is applied only when ranking quota failover for the same attempt, after cross-bucket and tier order. `race` and `audit` keep their hard cross-family exclusion; prefix affinity does not override it.
- **Release pass^N and orthogonal safety**: `qaPolicy.minConsecutivePasses` (default `1`; `min_consecutive_passes` is accepted) replays verification with the cache skipped and a separate scratch directory each time. The first failure stops the series. `qaPolicy.safetyCommand` runs only after every functional pass. A functional pass with `safety_status=fail` blocks ship. Verify log paths are stored on `evidence_files`. If the verify, safety, or rules gate has already failed, the Release Judge is not called.
- **Quota-exhaustion failover**: When a child coding agent runs out of quota or credits (startup or mid-run), hflow detects it, backs the runner off for 30 minutes (`quota_exhausted`), and switches to another healthy runner — ranking cross-bucket candidates first (same tier, then adjacent tiers) and falling back to same-bucket slots only when no cross-bucket candidate is available — preserving strict cross-family heterogeneity and existing workspace progress (best-effort salvage on remote nodes), and emitting a redacted `runner.failover` event (v1 batches also check recorded runner health/backoff in `ledger.db`). Bounded by `qaPolicy.maxQuotaFailovers` (default `2`, clamped `0–8`); disable per run with `--no-quota-failover` (v3) or `--no-auto-failover` (legacy v1), cap with `--max-quota-failovers N`. Same-attempt failover may then prefer the previous CLI and model family. `race` and `audit` do not use that preference.
- **Run-scoped plan-first closeout**: In v3, `closeoutPolicy.mode` defaults to `manual`, so **`hflow closeout --run "$RUN_ID"`** (with a non-empty `--run`) runs in plan-only mode — checking target branch, verified `HEAD`, write scope, Repo Rules (invoking configured `closeout`-stage checks with `HFLOW_RULE_APPLY=0`; hook side effects depend on the hook), UI gate status, and cleanup targets without mutating Git branches, commits, or PRs. Explicit **`--apply`** lands changes (`git merge --ff` locally, which fast-forwards when possible or creates a merge commit when histories diverge, aborting cleanly on conflict; `gh pr create` on `--protected` repos). Commit trailers (`Task-ID`, `Formation`, `Verify-Digest`) are stamped on staged-changes commits created by closeout (not on Git-generated merge commits).
- **When closeout applies without `--apply`**: Unscoped legacy `hflow closeout` (without `--run`) retains `apply=True`; during formation execution, passing `--auto-closeout`, orchestration `--protected`, a v2 spec, or a non-empty `closeoutPolicy` without `"mode": "manual"` can also enable automatic landing.
- **Autonomous delivery**: With manual closeout and delivery set to `judge` or `strict`, passing verification, QA, and any configured UI gate can hand the run to the [Release Judge](#delivery). `hflow deliver --run "$RUN_ID"` exposes plan, approval, and resume, plus listing, status, and dismissal of non-delivered records. The judge timeout defaults to 300 seconds.

<a id="surfaces"></a>

## Watch it live — three surfaces, one snapshot

Runs perform best-effort publishing of one read-only **`GraphSnapshot v1`** (`SQLite mode=ro` projection + atomic `<ledger_dir>/viz/*.json` cache, defaulting to `~/.herdr/hflow/viz/*.json`). Opt out anytime with `--no-viz` or `HFLOW_VIZ=0`. Visualization is coordinator-only.

| Surface | Entry point | Highlights & interactions |
| :--- | :--- | :--- |
| **Herdr Desktop GPUI Mod** | Auto-prepared in Herdr ([`mods/hflow-graph/`](mods/hflow-graph/mod.json)) | Built with Herdr's `gpui-kit` JS API (`mods/hflow-graph/main.js`): cubic Bézier DAG edges via `PathBuilder`, background `Herdr Flow` tab opened with `focus: false` (never steals keyboard focus), `watchFolder` updates + 5 s fallback poll, Wave/Pipe bar, narrow timeline mode (`< 680 px`), click-to-jump (`pane.focus` / `terminal.peek`). Watches the default `~/.herdr/hflow/viz/` cache and can fall back to invoking `hflow graph` on manual refresh. |
| **Terminal CLI & TUI** | `hflow graph` · `hflow watch` | `hflow graph` renders `unicode`, `ascii`, `mermaid`, `json` (`--json` selects JSON format), or standalone offline `html`. `hflow watch` opens a zero-dep ANSI alternate-screen observer over local terminals, tmux, or SSH. |
| **Loopback Web UI** | `hflow ui [--run "$RUN_ID"]` | `127.0.0.1`-only `ThreadingHTTPServer`, live SSE driven by SQLite `PRAGMA data_version` (0.3 s cadence), zoomable SVG (up to 300%), offline HTML/SVG export (tokens stripped), token-authenticated `POST /api/focus` jump-to-terminal, header link to the standalone `/config` **Config Center**, and an embedded **UI-Verify video player inside the node inspector**. |

The **HFlow Workers** GPUI overlay lists live workers, jumps to their terminals, and offers a 2×2 live terminal grid. Open it from the Herdr command palette (`Cmd+Shift+P` → **HFlow Workers**) or run `herdr-app do mod.open --name hflow-workers`. [Mod manifest](mods/hflow-workers/mod.json)

Worker panes default to `hidden` in Herdr. They appear in Herdr's native **Helpers** without stealing focus. Choose `--view hidden|split|tabs` for a run, use `HFLOW_VIEW` to override the local default, or save a preference with `hflow config set-view` or the Config Center.

`hflow watch` keys: `j` / `k` / `↑` / `↓` navigate · `Enter` / `p` peek 40 lines · `f` focus pane · `v` evidence · `m` Mermaid · `r` refresh · `q` quit

```bash
# Pick any recent run ID from `hflow status --runs`
RUN_ID=$(hflow status --runs | head -n 1 | awk '{print $1}')

hflow graph --run "$RUN_ID"                    # Unicode Pipe & DAG in terminal
hflow graph --run "$RUN_ID" --format mermaid   # Paste straight into Markdown / PRs
hflow graph --run "$RUN_ID" --format html > /tmp/run-report.html
hflow watch --run "$RUN_ID"                    # Interactive TUI observer
hflow ui --run "$RUN_ID"                       # Interactive SVG + SSE on 127.0.0.1
```

<a id="platform"></a>

## The platform around the formations

### Adaptive model stack & visual Config Center

Specs typically target **logical slots** (and also accept explicit `cli:model` IDs such as `omp:openrouter/deepseek/deepseek-v4`). Six built-in coding CLIs (`codex`, `claude`, `cursor-agent`, `grok`, `omp`, `agy`) map onto **11 built-in slots** across three tiers plus an audit pool:

| Pool | Built-in logical slots | Typical workload |
| :--- | :--- | :--- |
| `high` | `codex` · `claude` · `agy` · `cursor-high` | Core state machines, architecture, hard bugs, high-risk audits |
| `mid` | `cursor-mid` · `grok` · `agy` · `cursor-sonnet` | Features, integration wiring, everyday code review |
| `low` | `omp` · `omp-glm` · `cursor-low` · `cursor-glm` | Unit tests, docs, boilerplate, glue code |
| `audit` | `cursor-mid` · `codex` · `claude` · `agy` · `cursor-high` · `cursor-sonnet` | Cross-family read-only verdicts |

- **Live discovery + Bayesian telemetry**: Concurrently discovers models across installed CLIs (`$HFLOW_HOME/model-catalog.json`, 6 h TTL) and computes exponentially decayed empirical reliability (7-day window, 3.5-day half-life, prior `0.75`), automatically demoting degrading models while preserving cross-family heterogeneity and tracking quota buckets.
- **Model discovery and registration.** Run `hflow models register --discover` or `hflow models register` with no arguments to list catalog models that are not covered by active slots. The table shows `CLI`, `MODEL`, `FAMILY`, `SUGGESTED_SLOT`, `TIER`, and `COMMAND`, followed by a `一键注册示例：` footer. Use `hflow models register <cli> <model_id>` or `hflow models register <cli>:<model_id>` to create a slot. The shorthand splits on the first colon, so model IDs may contain additional colons. The default policy is `pin`, the slot ID is generated when `--slot` is omitted, the tier is inferred when `--tier` is omitted, the new slot is appended to its tier pool, and the model's include pattern is inferred when `--include-pattern` is omitted. `hflow models diff --json` includes `unregistered_count`, and human output points to `hflow models register --discover` when candidates exist.
- **Registration flags.** `--cli` filters discovery. `--slot` sets the slot ID. `--tier` accepts `high`, `mid`, `low`, or `audit`. Non-readonly models cannot register directly into `audit` without `--force`. Repeat `--extra-tier` to add more pools. `--policy pin|track_family` selects fixed-model pinning or family tracking, with `pin` as the default. `--prepend` inserts the slot at the front of each pool, while append is the default. `--no-tier` creates the slot without adding it to tier pools. Repeat `--include-pattern` to set explicit matching patterns. `--include-fast` includes fast variants during discovery and `--include-disabled` includes configured disabled models. `--overwrite` replaces an existing slot, `--force` bypasses catalog, executor, or policy checks, `--dry-run` previews registration without writing `config.json`, `--refresh` probes the local catalog first, and `--json` emits structured output. Discovery defaults to excluding fast and disabled models. `--discover` cannot be combined with a positional target or model ID, and discovery-only flags `--cli`, `--include-fast`, and `--include-disabled` are rejected for direct registration. Discovery mode also rejects register-only flags `--slot`, `--tier`, `--extra-tier`, `--policy`, `--prepend`, `--no-tier`, `--include-pattern`, `--overwrite`, `--force`, and `--dry-run`. `--overwrite` rewrites the canonical slot key and drops leftover case-variant or alias keys such as `Lab` or `cursor`.
- **Stale auto-refresh on `show` / `diff`**: `hflow models show` and `hflow models diff` reload that catalog and refresh only CLI entries whose 6 h TTL has expired or whose stored `source_mtimes` no longer match the live CLI config/cache files. A missing catalog is not probed. A failed refresh keeps that CLI's cached models and writes a merged snapshot that records the per-CLI failure; it does not replace a usable model list with an empty failure. A failed probe stays stale under the TTL written by that refresh, even when the previous discovery time is missing or invalid or when `catalog_ttl_secs` is lengthened. Catalog probes preserve the caller's CLI auth/config environment while suppressing auto-updates (`NO_UPDATE_NOTIFIER=1` plus manifest `disable_autoupdate_env`) and never modify host CLI homes. That command does not probe again, even when the merged snapshot changes the catalog file, and the next `hflow models show` or `diff` retries. `ResourceManager` uses the same stale-catalog probe on ordinary scheduling and execution unless `HFLOW_WORKER=1`. A refresh applies `model_stack.catalog_ttl_secs` (default 6 h) instead of keeping a stored TTL. `HFLOW_WORKER=1` does not probe. `hflow models show --refresh`, `hflow models list --refresh`, and `hflow models refresh` still run a full probe. Resolved catalogs omit models matching `model_stack.global_exclude_patterns`. When a catalog is already on disk, OMP native defaults overlay the read-only `modelRoles.default` from `OMP_CODING_AGENT_DIR`, `$OMP_HOME/agent`, or `~/.omp/agent` (`config.yml`, `config.yaml`, or `config.json`) and never write `~/.omp`. A `cursor-agent` refresh records `{status: verified, verified: true, dialect: unified|legacy}` in `$HFLOW_HOME/adapt/caps.json` only when `--help` exits 0 and its text identifies that dialect. A model-list success after a help timeout, empty help, or help text that does not advertise a required legacy flag does not verify a dialect or overwrite an existing verified record. An auth prompt that only contains `--login`, or help text that only advertises shared flags such as `--model` and `--permission-mode`, does not qualify. This write is skipped when `HFLOW_WORKER=1`. Pins are never rewritten by show, diff, or this refresh.
- **Pinning & custom extensions**: Pin any slot (`model_stack.pins`), or define custom executors, models, slots, and tier pools without touching source code. Explicit `model_stack.tiers` membership (`high` > `mid` > `low`, ignoring `audit`) determines each slot's effective tier, taking precedence over `model_stack.slots.<slot>.tier`.
- **Visual Local Config Center** opens via `hflow config`, `hflow config ui`, or `/config` in `hflow ui`. Its four tabs cover *Executors & Models*, *Logical Slots & Tier Pools*, read-only *Repo Rules Plugins*, and *Visual Verify*. The *Executors & Models* tab includes Execution Profile (Balanced / Turbo), Worker View, Delivery, Research, and Compute Pool settings, plus a center SRE Webhook card for non-secret settings whose `token_configured` status badge is read-only and never persists or reveals the token. *Logical Slots & Tier Pools* displays effective slot tiers and saves edited pools. The save syncs `tier` on existing `model_stack.slots` entries according to their effective `high` / `mid` / `low` pool tier, restores the slot's default tier if it is removed from every explicit pool, and leaves unrelated slots on their configured fallback tier. The UI and the [16 config CLI subcommands](#reference) share the machine-local `$HFLOW_HOME/config.json`. Updates are atomic.
- **Completion sound notification.** By default, hflow plays the built-in `cow-mooing.wav` (attributed to `hyper-vibekanban`, Apache-2.0, bundled via `scripts/build.py`) only on final delivery triggers (`deliver` with `delivered` and `closeout --apply` with `completed`), so intermediate waves (`run`, `audit`, `awaiting_closeout`, `v1_batch`) stay silent unless opted in via `triggers`. Call `hflow sound play [--sound PRESET] [--file PATH] [--force]` at the end of a multi-Wave workflow. Optional `--on-failure` also plays on failure, abort, or cancel. Playback is suppressed under `HFLOW_WORKER=1`, `CI`, dry-run, or `HFLOW_SOUND=0`. Configure with `hflow config set-sound [--enable|--disable] [--sound cow-mooing] [--file PATH] [--triggers LIST|none] [--on-failure|--no-on-failure] [--test] [--reset]` or the Config Center card. `HFLOW_SOUND_FILE` can point at a custom audio file, and `HFLOW_SOUND_TRIGGERS` overrides the trigger list.
- **Visual Local Config Center model registration.** The *Executors & Models* and *Logical Slots & Tier Pools* tabs show the card `发现的新模型（一键注册 Slot）` for unregistered discovered models. Each row offers suggested slot, tier, and policy controls plus `一键注册 Slot`. The tier selector omits `audit` unless that executor is readonly-capable. Non-readonly models still cannot register directly into `audit` without `--force`. The `+ 注册 Slot` action is offered only on an enabled executor for enabled, unbound models that registration would accept without `--force` (not disabled, not policy-banned Cursor `auto`/`composer` or disallowed Grok, not matching `model_stack.global_exclude_patterns`, and not Claude alias-bound exclusions). `+ 注册 Slot` and `一键注册 Slot` accept configured `custom_models` even when those IDs are absent from the cached CLI catalog. `new_flagship` drift rows offer `注册为新 Slot` only when the target model is present in executor state and registrable. These controls dispatch the `register_model_slot` mutation and update the local model stack configuration.
- **Seamless AGY account switch & local Herdr reload (`hflow agy-switch`)**: Runs the official OAuth account switch (`agy logout` / `agy login --no-browser` / `agy usage`, never touching Keychain), then after successful login gracefully batch-quits and reloads eligible local shell-hosted Herdr `agy` terminals in place (`agy -r <uuid>` when the live process conversation UUID is detected to prevent same-directory multi-tab collisions, falling back to `agy -c`). Safe defaults skip `working`, `blocked`, `hf-*`, self, and remote terminals; tune with `--dry-run`, `--reload-only`, `--include-working`, `--continue-only`, `--no-reload`, `-f`, and `--json`, or add the optional `~/.zshrc` thin wrapper `agy-switch() { hflow agy-switch "$@"; }`.

```bash
hflow models show --verbose                 # Resolved slots; auto-refresh stale TTL/mtime entries
hflow models refresh                        # Concurrently probe all installed CLIs
hflow models diff                           # Drift after the same stale auto-refresh; may persist the catalog and Cursor capability cache, and does not change pins
hflow models doctor                         # Cross-family readiness & degraded-slot diagnostics
hflow models register --discover            # List unregistered catalog models
hflow models register --discover --cli omp --refresh  # Refresh and filter discovery
hflow models register omp openrouter/deepseek/deepseek-v4 --slot omp-deepseek --tier low
hflow models register 'omp:openrouter/deepseek/deepseek-v4' --policy track_family --extra-tier audit --dry-run
hflow config                                # Open the visual Config Center on 127.0.0.1

# Pin a discovered model ID dynamically (zero hardcoded model versions)
MODEL_ID=$(hflow models list --cli cursor-agent --family claude --json \
  | python3 -c 'import json,sys; ms=json.load(sys.stdin)["models"]; assert ms; print(ms[0]["model_id"])')
hflow models pin cursor-high "$MODEL_ID"
```

### Turbo Execution Profile

The default execution profile is `balanced`. Switch to Turbo with `--turbo`, `--profile turbo`, `HFLOW_PROFILE=turbo`, `HFLOW_TURBO=1`, or `hflow config set-profile turbo`. `--profile` accepts `auto`, `balanced`, or `turbo`. For `HFLOW_TURBO`, `true` / `yes` / `on` / `turbo` also enable Turbo, and `0` / `false` / `no` / `off` / `balanced` select Balanced. A valid `HFLOW_PROFILE` wins when both variables are set. `hflow config set-profile` saves `execution_profile` in `$HFLOW_HOME/config.json`. A spec may set `"profile": "turbo"`, or `"turbo": true` when `profile` is `auto`. For `decompose`, `--max-concurrent` overrides the local shard limit for that invocation, including values below the Turbo default. For example, `--turbo --max-concurrent 9` caps local concurrency at 9.

The local concurrency cap is clamped to **1–64**. Turbo raises the local cap to at least `turbo.local_max_concurrent` by default (**32**, configurable from 1 to 64). It runs health probes in parallel, hydrates worktrees in parallel (`parallel_worktree_prep`, default on), runs race verification and audit in parallel, and runs QA verify+audit in parallel (`parallel_qa`, default on). In worktree mode, eligible failed shards race repairs from different model families (`speculative_repair` default on, `speculative_repair_runners` default 2, configurable 2–4). Available slots and eligible families bound the fan-out. Race candidates default to **5** (configurable `2–64`). Inside each worker, native multi-agent fan-out adapts by complexity and role (`simple` 0–2, `medium` 2–4, `complex` 3–4 up to 4–8, and read-only auditors across all audit depths capped at 0–2 to avoid 900 s audit timeouts). `HFLOW_INTERNAL_MULTI_AGENT=0` disables that guidance. The Balanced profile defaults to **16** concurrent jobs per host, with **4–16** shards recommended (**6–16** preferred) and **2–16** race candidates.

**Quality-First Gates** keep speed from outrunning quality. Turbo spreads runners across quota buckets while preserving each slot's effective tier order (`high` → `mid` → `low` → `other`, resolved with `model_stack.tiers` priority `high` > `mid` > `low` over `slots.<slot>.tier`), so low-tier slots (`omp`, `omp-glm`, `cursor-low`, `cursor-glm`) cannot jump ahead of high or mid slots. Non-explicit empirically degraded runners are demoted behind healthy runners (interleaved in a separate trailing group under Turbo, and ranked behind healthy slots in `decompose` balancing and within the same tier in quality-gated admission), so degraded slots cannot jump ahead of healthy candidates. Race and speculative repair exclude `low`-tier runners and low-reliability runners (sample count `n >= 3` and reliability `< min_quality_reliability`, default **0.65**) unless the invocation names explicit runners; if the filter would leave too few candidates, admission falls back gracefully and still prefers the stronger remaining pool. Race and repair candidates must reach `min_race_quality_score` (default **0.70**).

Speculative repair defaults to `speculative_repair_mode` `quality_gated`. When a healthy read-only auditor from a different model family is available, each repair candidate gets a heterogeneous **shard-scoped** strict audit — passing only the current shard's `title`, `description`, `allowed_paths`, `required_checks`, and `shard_base..HEAD` diff so auditors review strictly against that shard's contract without falsely rejecting over unmerged sibling shards. A candidate early-wins and cancels its siblings only when it passes with **0 defects** and a score `>= speculative_repair_min_score` (default **0.85**). Otherwise passing candidates are held until siblings finish, and the highest-scoring pass is selected. The run emits `speculative.audited` and `speculative.rejected`. Mode `best_of_all` waits for every repair candidate and merges the highest-scoring winner. When a shard's `required_checks` is empty, repair falls back to the run `verify_command`. If the failed runner is low-tier or unreliable, repair replaces it with a stronger model. `hflow config set-profile` also accepts `--speculative-repair-mode` (`quality_gated`|`best_of_all`), `--speculative-repair-min-score`, `--min-race-quality-score`, and `--min-quality-reliability`.

Hard guards are not configurable: `local_only` is always true (and Balanced likewise stays local by default when `target_host` is `auto` unless `fleet.allow_remote_spillover=true`), so coding agents stay on this machine and do not auto-spill to remote SSH hosts unless that invocation explicitly passes `--host` (`local_only` governs coding-agent dispatch, while an opt-in [Compute Pool](#compute-pool) can still offload verification and UI capture without moving AI CLIs off the local host). `allow_fast_models` is always false, so Turbo never enables `*-fast` or `build-fast` models (non-fast guard).

### Adaptive executors & the shadow sandbox

- Declarative `ExecutorManifest` specs describe all six CLIs (`codex`, `claude`, `cursor-agent`, `grok`, `omp`, and `agy`). Validated local overrides in `$HFLOW_HOME/executors/*.json` can adapt to CLI changes. Use `hflow executors list` for the registry, `hflow executors show codex` for a manifest, and `hflow executors probe codex` for a read-only probe. `hflow executors events` prints each adapt event's `created_at`, `cli`, `slot`, `kind` (or `signal_kind`), `model_id`, `status`, and `detail` / `reason` / `message` (plus `flags` when present). The Config Center adapt banner shows the same fields. `hflow models diff` reports model catalog and slot drift after the stale-catalog auto-refresh above. It may persist the catalog and Cursor capability cache, and it does not change pins.
- Adaptation performs zero CLI auto-updates. Read-only probes in the default `shadow` mode enforce or verify zero writes to the host CLI homes (`~/.codex`, `~/.grok`, `~/.cursor`, `~/.claude`, `~/.gemini`, and `~/.omp`). Capability and live-smoke probes use isolated homes under `$HFLOW_HOME/sandbox/<probe_id>/`, with macOS `sandbox-exec` write restrictions when available. L2 and `--live-smoke` both default to `shadow`. Use `--sandbox shadow|host` to select the probe environment.
- The non-blocking `adapt_observer` reads output already produced by running workers to detect `cli_flag_deprecation`, model signals, and errors at zero extra token cost. Set `HFLOW_DISABLE_ADAPT_HOOKS=1` to disable the adaptation hooks that process those signals. The ledger records the incident category in `incidents.failure_domain`. A passing L2 check automatically resolves matching compatibility incidents.

<a id="delivery"></a>

### Autonomous delivery & Release Judge (`hflow deliver`)

Use `hflow deliver --run "$RUN_ID" [--plan|--approve|--resume]` to preview, approve, or continue delivery. `--resume` uses the latest delivery record for that run by default and accepts an optional delivery ID. Combine it with `--approve` to resume an escalated delivery after human approval. `--list` prints delivery records, and `--status` prints the selected record (`--run` or `--delivery-id`). `--dismiss <DELIVERY_ID>` and `--dismiss-stale` retire records without shipping.

| Autonomy tier | Behavior |
| :--- | :--- |
| `manual` (default) | Produce a delivery plan for human review. |
| `judge` | Use a high-tier Release Judge, preferring a different model family from the primary runner. Request a second judge for high-risk runs by default. |
| `strict` | Request dual review at every risk tier, preferring distinct model families. |

- Deterministic Python guardrails apply hard gates, isolate unrelated dirty WIP, enforce a default confidence floor of `0.8`, and scan ship commands and added diff lines for forbidden patterns. When two verdicts are available, both judges must agree to ship.
- **QA-verdict reuse fast-path (`reuse_qa_verdict`).** In `judge` autonomy (never `strict`), when boolean `reuse_qa_verdict` is `true` (default `true`, parsed on `DeliveryPolicy` and resolved `spec` > rule pack > `config.json` `delivery`), `DeliveryEngine._try_reuse_qa_verdict()` skips the redundant Release Judge LLM turn only when every fail-closed check holds: risk tier does not require dual judges (`dual_for_high_risk`), Git proves a clean working tree (`--untracked-files=all --ignore-submodules=none`) with `HEAD == subject_sha` and live target branch tip equal to the run's recorded `base_sha` (both before and re-verified after diff collection), the full committed `run_base_sha...subject_sha` diff is collected cleanly (any Git failure falls back to the Release Judge), ledger verification records are summarized per `(task_id, check_id, command)` without allowing a later shard or `ui_verify`/`*-fail-first` check to mask a failure or stand in for `spec.verify_command`, every present and required gate (`closeout`, `verify` / ledger verify results, `qa`, `ui_verify`, required `release`) strictly passes with consistent terminal positive proof (rejecting absent, empty, non-terminal, or contradictory gate fields such as `status="pass"` with `state="not_run"`), concrete known author model families (derived from ledger attempts + `primary_runner`) are established, and the ledger has a passing, verified (`verify_passed=True`), heterogeneous `qa`/`audit`/`independent_audit` verdict for the exact `run_id` and `subject_sha` (known non-matching auditor family, no blocking defects/findings, finite `score >= min_confidence` when scored, not `skipped_audit`, failing closed on any newer non-passing/unverified/low-score verdict on the same SHA). Reused verdicts still pass through `enforce_delivery_guardrails()` and record `reused_qa_verdict=True` and `reused_verdict_id` on the `delivery.judged` event and `judged` step log.
- **Judge timeout.** Each headless Release Judge call uses `delivery.judge_timeout_secs`, default **300 seconds**, clamped to `30–1800`. `hflow config set-delivery --judge-timeout` stores that value. `HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS` overrides the stored value. `hflow deliver --judge-timeout` sets the timeout for that invocation.
- **Invalid `--model` retry and heterogeneous failover.** If the judge CLI's stderr reports an invalid or unrecognized `--model` selection (including an `agy` model the CLI rejects), hflow strips `--model` and retries that invocation once. Invocation failures — timeout, auth, invalid model, quota, or crash — fail over across the remaining healthy heterogeneous candidates. A genuine parsed verdict (`ship`, `fix`, `ask_human`, or `abort`) is kept and is not failed over. When dual review is required, the two judges run in parallel.
- **No zombie `judging` rows.** The delivery row is `judging` while the judge runs. An interrupt or exception converges that row to `failed` instead of leaving it in `judging`. `hflow deliver` and `hflow prune` also reap `judging` rows at least `max(900 s, 3 × judge timeout)` old into `failed`. `hflow prune` lists those rows in its plan and reaps them with `--apply`.
- **Dismiss without shipping.** `--dismiss <DELIVERY_ID>` marks a non-`delivered` record `cancelled` and stores `--reason` when given. A `delivered` record cannot be dismissed. `--dismiss-stale` batch-cancels `needs_human`, `judging`, `pending`, and `needs_fix` records. `--older-than-hours N` sets the minimum age (omit it to match any age). `--plan` previews the match and writes nothing.
- The six targets are `local_commit`, `local_merge`, `push_branch`, `open_pr`, `pr_auto_merge`, and `custom_ship`. For PR auto-merge, expected CI checks get up to **45 seconds** to register. Polling and GitHub CLI calls share one exact CI deadline (**900 seconds** by default).
- Repository delivery rules specify `ship_steps`, `post_ship_verify`, and `rollback_command` for custom release workflows. A `needs_human` result pauses delivery and, when notifications are enabled, sends a Plannotator Inbox escalation card with a `:::question` block.
- **No direct Plannotator Inbox posts from ephemeral workers.** Every non-mock worker prompt (v1, v3, `audit`, `simple`, local, and remote) includes `[禁止直发 Plannotator Inbox]`, prohibiting `HFLOW_WORKER=1` workers and their native subagents from calling `plannotator-inbox` MCP tools or `plannotator inbox` / `plannotator card` CLI directly. Pending decisions and progress route back via `hflow note add` / `hflow mention` / `verdict` (or final reply for v1) so the coordinator can send one consolidated, resumable Inbox card if needed.
- Set machine defaults with `hflow config set-delivery` and initialize repository policy with `hflow rules init-delivery`. Override autonomy or target for an orchestration run with `--delivery` and `--delivery-target`.

```bash
R="$RUN_ID"
hflow config set-delivery --judge-timeout 300
hflow deliver --run "$R" --plan
hflow deliver --list
hflow deliver --status --run "$R"
hflow deliver --dismiss-stale --plan --older-than-hours 24 --reason "abandoned"
hflow deliver --dismiss "$DELIVERY_ID" --reason "superseded"
```

### Private Repo Rules engine

Keep repository-specific guardrails (such as capability evaluation non-regression gates before closeout or release) **strictly on your machine**, never committed into target git repositories:

- Packs live under `$HFLOW_HOME/rules/<pack>/` with `rule.json`, `RULES.md`, and an optional `check.py` or `check.sh` hook (or single-file `$HFLOW_HOME/rules/<pack>.rule.json`).
- Resolves canonical repository identity across checkouts, worktrees, and shared clones via `repo_names`, `remotes`, `package_names`, `root_commits`, and `path_globs`.
- Supports **5 stages** (configured via `stages.<stage>.commands`, `skip_script`, and hook result JSON): `briefing`, `verify`, `qa`, and `closeout` run automatically during orchestration/closeout, while `release` is invoked explicitly via `hflow rules check --stage release` (`make release` does not call it automatically). Matched packs inject constraints and acceptance criteria, raise `min_risk_tier`, supply `ui_verify` defaults, and gate `closeout --apply`.
- Hook commands and check scripts default to a **300s** timeout (or **1800s** when invoked with `--produce` / `produce=True`). Override per pack via `timeout_secs` / `produce_timeout_secs` in `rule.json` (integer in `30–7200`), or per invocation via `HFLOW_RULE_CHECK_TIMEOUT` / `HFLOW_RULE_PRODUCE_TIMEOUT` (positive integer clamped to `30–7200`; invalid or non-positive values fall back to the pack setting or built-in default).
- When no enabled packs exist, `hflow` skips Git identity checks entirely; when enabled packs exist, unmatched repositories skip all hooks (`no_rules`).

```bash
hflow rules init my-pack --repo .
hflow rules match --repo .
hflow rules check --repo . --stage closeout
hflow rules check --repo . --stage release
```

### UI & automation workflow video verification (`hflow ui-verify`)

Unit tests can pass while the page renders blank, a modal blocks the submit button, or an RPA workflow stalls mid-step. Inside an `hflow` formation run, integrated `uiVerify` executes **after QA succeeds** (and auto-skips with `non_ui_diff` on backend-only non-empty diffs); standalone `hflow ui-verify` also runs capture and visual review directly on demand (without checking prior unit tests), failing fast in `<= 2.5 s` with `target_unreachable` when a `base_url` without `--dev-server` is unreachable or immediately with `dev_server_exited(<code>)` when a configured dev server exits early.

```mermaid
flowchart LR
    In["3 Direct Entrypoints<br/>--url (+ --dev-server / --scenario-file)<br/>--command ($HFLOW_UI_VERIFY_DIR)<br/>--video (+ --telemetry / --context)"]
    S0["Stage 0 · Zero-Token Preflight<br/>Media integrity · Stdlib PNG blank-screen ≥99.5%<br/>pageerror · console.error · HTTP 5xx"]
    S1["Stage 1 · Isolated Read-Only VLM<br/>auto | hybrid | video | keyframes<br/>video_native → image_only fallback · 1 failover"]
    Gate["Anti-Flake Verdict Gate<br/>blocking_p0 (confidence &amp; evidence gated)<br/>advisory_p1 (never auto-loops; optional block_on=p1)"]
    Out["Playback &amp; Closeout Gate<br/>ui-verify show --open (HTTP 206 video)<br/>ui-verify waive · policy-gated closeout --apply"]

    In --> S0 -->|clean| S1 --> Gate --> Out
    S0 -->|preflight fail| Out
```

- **Capture drivers & entry points**:
  - `--url` (built-in Playwright recorder; requires a working Node or Python Playwright installation with Chromium; optional `--dev-server` and `--scenario-file`).
  - `--command` (runs a shell command with `$HFLOW_UI_VERIFY_DIR` set; your test/workflow harness must write `.mp4`/`.webm` and optional `telemetry.json` into `$HFLOW_UI_VERIFY_DIR`).
  - `--video` (reviews an existing `.mp4`/`.webm` with optional `--telemetry` and `--context`).
  - `--driver skydive` (OpenAI Skydive desktop E2E on the local macOS desktop; requires Skydive installed and macOS Accessibility permission. Not remote-capture capable. Supply `--skydive-prompt` or `--skydive-prompt-file`; the file takes precedence, and either implies this driver. Default timeout is 360 seconds; `--skydive-timeout` accepts 30–1800 seconds. Window discovery prefers CoreGraphics `CGWindowListCopyWindowInfo` with an `osascript` fallback, cold-launch summons settle before pasting and retry submission once if the launcher stays unchanged, and each keyframe reads the frontmost application's focused window through macOS Accessibility (falling back to `lsappinfo` + `CGWindowListCopyWindowInfo` for non-GUI CLI sessions) and captures the active display with the largest visible overlap via `screencapture -x -D <display>`; if that window is unavailable, the last launcher center is mapped onto the current display layout, and if a display still cannot be chosen the default `screencapture` is used. UI Verify telemetry `skydive_keyframe_displays` stays in the same order as the retained `keyframe_paths`; a 1-based index means `-D` was applied successfully, and `null` means a default or unknown capture. Skydive returns structured PASS/FAIL/BLOCKED criterion results and timestamped screenshots for Stage 0/VLM review. Operating guideline: for changes involving UI plus interactive logic on macOS where Skydive is available, pair unit tests with `hflow ui-verify --driver skydive` instead of relying on URL-less `auto` fallback; keep Playwright for static/headless, remote/CI, or parallel unattended runs.)
  - `--driver koto` (Quota-free local Koto desktop E2E over the local loopback HTTP API, default `http://127.0.0.1:8790`, configurable via `--koto-url` or `HFLOW_KOTO_URL`; strictly restricted to loopback hosts `127.0.0.1`, `localhost`, and `::1` with proxy bypass and redirect rejection to prevent SSRF, and never routed to remote capture hosts. Unlike Skydive, Koto has no 4000-character prompt box cap and no external call quota. Supply `--koto-prompt` or `--koto-prompt-file` — the file takes precedence and either implies `--driver koto` — plus optional `--koto-target-app`, `--koto-max-turns` (`1–200`), `--koto-timeout` (`30–1800` seconds, default `360`), and `--koto-confirm-policy fail_closed` (default). Non-invasive preflight checks `GET /api/health` and `GET /api/computer-use/status` (returning `skipped_unavailable` with a recovery hint if Koto is not running); starts Computer-Use when inactive, submits `{text, mode?, targetApp?, maxTurns?, confirmPolicy: "fail_closed"}`, actively intercepts any `pendingConfirm` during status polling or task responses by sending `POST /api/computer-use/confirm {id, approve: false}` (when an ID is present) followed by `POST /api/computer-use/emergency-stop` to mark the report `BLOCKED` without hanging (fail-closed `koto_confirm_blocked` cannot be bypassed by `on_fail=warn`, `block_on=never`, `skip_review`, or VLM `PASS`; only an explicit same-SHA human waiver via `hflow ui-verify waive` overrides it at closeout), captures focused-window keyframes via `screencapture -x -D <display>` (`koto_keyframe_displays`), collects Koto `/logs`, `/telemetry`, `/snapshot` summaries plus correlated `--server-log` / `--server-log-command` deltas, and feeds the normalized `agent_report` into Stage 0 and VLM cross-checking.)
- **Server-log correlation**: repeat `--server-log <path>` to associate file logs with Skydive or Koto desktop capture; only bytes appended after capture starts are collected. `--server-log-command <cmd>` runs once capture ends and adds its output. Each source is bounded, and collected text is redacted before telemetry/VLM use. These options complement the structured desktop report; they do not collect earlier log history.
- **Functional acceptance criteria**: Repeat `--ui-criteria "<criterion>"` (also on `run` and the formation shortcuts) so the reviewer returns a per-criterion `criteria_results` item — `pass`, `fail`, or `unverified` — with evidence and a timestamp, not just generic visual defects. `--ui-dual-review` adds a second reviewer over the keyframes. The automatic VLM chain is `agy` (Gemini family, native video) → `codex` → `grok` (image-only keyframes); override with `--reviewer` and `--review-mode auto|hybrid|video|keyframes`.
- **Remote capture, local review (`--ui-host`)**: Pass `--ui-host auto|local|<ssh>` (or configure `HFLOW_UI_HOST` / `compute_pool.ui_host`) to capture recordings on a remote [Compute Pool](#compute-pool) host, stream validated media back via tar-over-SSH, and still run VLM review locally so model credentials stay on this machine.
- **Maintenance (`hflow prune`)**: Plan-first cleanup for UI scratch, expired or over-budget recordings and UI keyframes (`.mp4`, `.webm`, `.png`, `.jpg`, `.jpeg`, `.webp`), `rule-evidence` artifacts and stale ephemeral rule scratch (`settings-pinned`, `baseline-*`), orphaned `hflow-*` temp dirs (including aged read-only `hflow-audit-*` snapshots and aged untracked `hflow-*` linked git worktrees such as `hf-verified-*` / `hf-integration-*`, handled via safe git GC rather than blind delete), orphan live `hf-*` worker terminals from inactive/dead runs, finished `hf-*` Herdr terminals (removed via `hc rm`, which never kills live panes), stale `judging` deliveries (at least `max(900 s, 3 × judge timeout)` old), retro bundles, evolve backups, and `evolve/queue.json` compaction (retaining all `pending`/`snoozed`/`applying` items, active backup references, and up to the latest 200 recent terminal entries within 30 days). It never deletes the evolve queue file itself, retro checkouts, or active undo backups. It prints a dry-run plan until you pass `--apply` (which also marks stale `judging` deliveries `failed` without deleting delivery rows); on macOS, timeout/error-tolerant `getconf DARWIN_USER_TEMP_DIR` adds the system temp root, realpath-deduplicated with `tempfile.gettempdir()` and `/tmp` so an overridden `TMPDIR` cannot hide stale system temp dirs. Tune retention with `--days` (default `7`), `--max-mb` (default `500`), `--tmp-hours` (default `24`), `--rule-evidence-days` (default `7`), `--rule-evidence-max-mb` (default `1024`), `--retro-days` (default `30`), and `--awaiting-closeout-days` (default `14`; negative disables expiration); skip classes with `--no-scratch`, `--no-media`, `--no-rule-evidence`, `--no-tmp`, `--no-evolve` (skips retro bundle, evolve backup, and `evolve/queue.json` compaction), `--no-terminals` (skips orphan live `hf-*` worker terminals only), or `--no-finished-terminals` (skips finished Herdr terminals), or opt into non-`hf-*` finished Herdr terminals with `--all-finished-terminals` (mutually exclusive with `--no-finished-terminals`). JSON verdicts, delivery rows, active runs (`running` and `paused` for orphan live worker terminals; also non-stale `awaiting_closeout` within `--awaiting-closeout-days` and live `ui-verify/.active.pid` locks for scratch, media, `rule-evidence`, temp dirs, and finished terminals), and the caller's own terminal (`HC_TERMINAL_ID`) are preserved, and symlinks are never followed. Finished-terminal discovery reads Herdr's on-disk `terminals.json` and does not start the core or take its start lock. Workers in an open legacy spawn batch stay. Machine-qualified addresses and terminals bound to another ledger are removed only when that ledger shows the owning run is inactive or gone. A failed inventory is an error, not an empty plan, and those ownership checks re-read SQLite immediately before `hc rm`. `HC_SOCKET`, when set, selects the same session `hc rm` uses. Open legacy batches under the default home stay protected when `HFLOW_HOME` is set. A terminal stays when any alias belongs to an active run.
- **Policy controls & closeout gating**: Configure `on_fail` (`block` | `once` | `warn`), `block_on` (`p0` | `p1` | `never`), and `on_inconclusive` (`warn` | `block`), or pass `--required` on CLI (makes `not_run`/`skipped_unavailable` exit `1`). Note that capture exit status and the closeout gate are distinct: a non-blocking capture error can still publish an `inconclusive` verdict that blocks `closeout --apply` (unless `block_on="never"`), and missing required evidence or stale waivers also block. When invoking standalone `hflow ui-verify --run "$RUN_ID"`, pass `--repo` pointing at the run's delivery worktree (or use integrated `uiVerify` inside the formation) so the verdict's `subject_sha` matches the worktree `HEAD` checked by closeout.
- **Evidence playback & auditable waivers**: `hflow ui-verify show --run "$RUN_ID" --open` starts `hflow ui` with media playback enabled — select the node carrying the `ui_visual` verdict to play its SHA-256-verified HTTP 206 `<video controls>` (when video is published; oversized videos or `keyframes` mode may publish keyframes only) and jump to timestamped findings. Record a human override via `hflow ui-verify waive --run "$RUN_ID" --reason "Confirmed expected layout"`.
- **Safety boundaries**: Built-in `--url` capture restricts target URLs and Playwright-routed HTTP(S) sub-requests to loopback by default (`--allow-remote` opts in; this is request routing, not a browser-wide network sandbox, and service workers remain enabled). Custom `--command` executes as a shell command. Automatic redaction scrubs textual telemetry, logs, and verdicts, while video and keyframes are published as media artifacts (`O_NOFOLLOW`, SHA-256 verified). Workflow trials follow [`skill/SKILL.md`](skill/SKILL.md) safety doctrine: stop before irreversible submits, payments, login walls, or CAPTCHAs.

```bash
# Built-in loopback Playwright recording (requires Playwright + Chromium)
hflow ui-verify --repo . --url http://127.0.0.1:3000 --scenario-file flow.json --context "Confirm modal appears"

# Custom runner writing video into $HFLOW_UI_VERIFY_DIR
hflow ui-verify --repo . --command 'sh -c "npx playwright test flow.spec.ts && cp test-results/*/video.webm \"$HFLOW_UI_VERIFY_DIR/recording.webm\""'

# Direct review of an existing recording
hflow ui-verify --repo . --video ./artifacts/trial.webm --context "Check whether modal overlaps primary button"

# OpenAI Skydive desktop E2E (macOS local desktop + Accessibility permission)
hflow ui-verify --repo . --driver skydive --skydive-prompt "Open the app and verify the save flow" --ui-criteria "A success confirmation is visible" --server-log ./logs/app.log --server-log-command "tail -n 80 ./logs/app.log" --context "Investigate save failures"

# Quota-free local Koto desktop E2E (loopback HTTP, fail-closed confirmations)
hflow ui-verify --repo . --driver koto --koto-target-app "DemoApp" --koto-prompt "Open the app and verify the save flow" --koto-confirm-policy fail_closed --ui-criteria "A success confirmation is visible" --server-log ./logs/app.log --context "Verify desktop save flow"
```

### One-click postmortem & self-repair (`hflow retro`)

- `hflow retro` — Read-only SQLite analytics across recent runs, ingesting archived Herdr worker terminal transcripts (up to 400 lines when available), clustering failures heuristically, and writing `report.json` + `report.md` under `$HFLOW_HOME/retros/<retro_id>/`. When pending evolution proposals exist, appends a hint such as `N evolution proposal(s) pending review`.
- `hflow retro --review` — Dispatches a root-cause review agent (default runner `agy`; `runner="auto"` selects a healthy cross-family read-only runner) in a detached worktree with `readonly=True`, `HFLOW_WORKER=1`, and `HFLOW_REVIEW_WORKER=1`, verifying `repo_untouched` afterward. Aborts without running the agent if detached worktree creation fails (never falls back to the live source checkout).
- `hflow retro --fix` — Applies an automated repair inside an isolated worktree, gated by `python3 scripts/check.py --tier l0 --build-verify`.
- `hflow retro --fix --apply` — Guarded merge onto clean `main` (fast-forward, or an internal `git merge --no-ff` fallback when `main` advanced, re-running verification and invoking `git reset --hard` rollback on verification failure; note that verification timeouts raise before rollback). Followed by rebuilding and reinstalling `~/.local/bin/hflow` — rolling back `main` via `git reset --hard` if `scripts/build.py --install --verify` fails — and reporting `applied` and `installed` separately.

### Automatic post-run review & human-gated evolution (`hflow evolve`)

- After a terminal `hflow run`, successful `hflow closeout --apply` (`committed` / `merged` / `pr_open` / `cleaned`), non-plan `hflow deliver` with a terminal delivery status (`delivered` / `failed` / `needs_human` / `aborted`), or a completed v1 batch wait, hflow runs deterministic post-run review (no LLM). Successful closeout marks the run `completed` before review. Delivery writes `completed` / `blocked` onto the run before review so analysis sees the updated ledger. v1 batch wait scopes analysis to that `batch_id`. It creates pending `prp-*` proposals and never auto-applies them. Failures are swallowed; stderr may print `evolve review: N pending proposal(s)` unless `HFLOW_EVOLVE_NOTIFY=off`. Inbox send failures are retried after the stored review instead of being dropped as duplicates.
- Default notify is inbox via `HFLOW_EVOLVE_NOTIFY=inbox|terminal|off` (invalid or unset → `inbox`). Only inbox mode sends Plannotator inbox. `terminal` prints the pending count on stderr; `off` suppresses both inbox and the stderr pending message.
- Skip post-run review when `HFLOW_DISABLE_EVOLVE`, `HFLOW_WORKER`, `HFLOW_REVIEW_WORKER`, or `HFLOW_SELFTEST` is truthy (`1`/`true`/`yes`/`on`), on dry-run, on `origin=evolution`, or when no terminal status is supplied (fail-closed).
- Approved lesson proposals inject up to 3 scoped constraints into later non-readonly worker briefings (max 600 chars). `HFLOW_DISABLE_EVOLVE` or `HFLOW_REVIEW_WORKER` skips injection. Auditors (readonly) skip.
- `hflow evolve status [--all]` — inspect the local incident ledger, active lessons, review summary, and pending proposals.
- `hflow evolve recommend [--id]` — list recommendations, or inspect one proposal.
- `hflow evolve apply [--id] [--out DIR] [--plan|--dry-run]` — without `--id`, keeps the existing local self-heal path; `--plan` / `--dry-run` only preview and never mutate, whether or not `--id` is set. `config_fix` / `code_fix` proposals are strictly manual: approving returns the copyable command with `executed=false` and leaves the proposal `pending`.
- `hflow evolve export-fixture --id [--out DIR]` — export a privacy-gated L0 fixture.
- `hflow evolve dismiss --id [--reason STR] [--plan|--dry-run]` — a `prp-*` id dismisses a proposal; otherwise the id is treated as an incident (`inc-*`) and marked ignored.
- `hflow evolve snooze --id [--days N] [--reason STR] [--plan|--dry-run]` — snooze a proposal (default `7` days).
- `hflow evolve undo --id [--plan|--dry-run]` — undo an applied proposal, restoring sha256-verified backups (no symlinks; SQLite snapshots via `backup()` without `-wal`/`-shm` sidecars) for `rule`, `fixture`, and `evolve_apply`, or disabling an applied `lesson`. Missing or tampered backups fail the undo; failed stale-claim rollbacks transition to `recovery_failed` instead of resetting to `pending`. Corrupt `queue.json` files are never silently overwritten.
- After later runs, applied proposals are scored against the pre-apply success baseline (up to 20 runs / 45 days). A reverted outcome undoes the active change.
- `hflow evolve review [--run] [--repo] [--llm] [--runner auto] [--plan|--dry-run]` — Layer A analysis by default; `--llm` adds a read-only LLM review that must return `evo.review/1` JSON findings validated against the evidence packet; `--plan` / `--dry-run` skips LLM and only previews. LLM findings are accepted only when the review agent exits successfully.

### L0–L3 testing staircase & self-evolution

| Tier | Repository suite (`scripts/check.py` / `Makefile`) | Standalone binary (`hflow selftest`) | Failure contract |
| :--- | :--- | :--- | :--- |
| **L0** | `make test-l0` (`scripts/check.py --tier l0`): curated fast unit/contract targets, repo-wide privacy scan, stdlib-only AST check, bundle module completeness, incident fixture replay (add `--fail-fast` for target-level early exit) | `hflow selftest --tier l0`: 7 fast built-in offline contract & privacy-redactor checks (`< 0.4 s`); `--repo-tests` delegates to `scripts/check.py` | Fail-fast before commit or dispatch |
| **L1** | `make test-l1` (`scripts/check.py --tier l1 --jobs 4`): parallel integration tests (formations, closeout, fleet, Herdr Mod, web/PTY). `make ci` and `make release` add `--build-verify`; `make build` / `make install` run `scripts/build.py --verify` | `hflow selftest --tier l1`: 5 sandboxed in-tempdir E2E checks (WAL ledger, CAS, graph, loopback web, worker exit `3`) | Blocks build & release |
| **L2** | `make test-l2` (runs `hflow selftest --tier l2` from source) | `hflow selftest --tier l2 [--require-cli ...] [--live-smoke]` probes `hc`, `herdr-app`, read-only `l2.core.shell_hygiene` (warns at orphaned `zsh` `ppid=1` `>= 15`, total `zsh` `>= 60`, `gitstatusd` `>= 12`, or finished Herdr terminals `>= 25`, suggesting `~/.zshrc` `$HC_TERMINAL_ID` guards for Powerlevel10k/`gitstatusd`, lazy-loading shell managers, and previewing with `hflow prune` before `hflow prune [--all-finished-terminals] --apply`; `SKIP` when neither process table nor Herdr terminal list is available), all six executor manifests, the live model catalog, and model-family diversity. `--sandbox shadow\|host` defaults to `shadow`, including for opt-in `--live-smoke` with `--smoke-runner` and `--model`. | Exits **`5`** (`EXIT_COMPAT_ERROR`) when all failures are L2 and include `cli_compat` or `model_not_found` (non-L2 failures exit `1`). `l2.core.shell_hygiene` is `WARN`-only (never returns `FAIL`, exits `0` on `WARN`). A passing check resolves matching drift incidents. |
| **L3** | — | `hflow selftest --tier l3` · `hflow evolve status [--all]\|recommend [--id]\|apply [--id] [--plan\|--dry-run]\|export-fixture --id\|dismiss --id\|snooze --id [--days]\|undo --id\|review [--run] [--repo] [--llm] [--runner auto] [--plan]` | Redacted incident audit, local self-heal, privacy-gated L0 fixture export. Cross-model `evolve apply` / `models pin` requires an `observed` row in `$HFLOW_HOME/adapt/sim.jsonl` for the target family (`edit_id`, `problem_cluster`, `predicted_outcome`, `observed_outcome`, `eval_context`, `diff_ref`, `status`); otherwise it emits `harness_edit.blocked` and does not apply. A pin with no migration source is unchanged. |

`scripts/check.py` runs repository checks and build verification with a temporary `HFLOW_HOME` and clears inherited hflow worker, ledger, and Herdr session variables, plus host CLI model overrides (`ANTHROPIC_MODEL`, `ANTHROPIC_DEFAULT_*`, `ANTHROPIC_BASE_URL`), for the duration of the run.

<a id="compute-pool"></a>

### Remote Compute Pool & multi-host verification (`hflow compute`)

- **Opt-in offload, local AI workers**: Disabled by default (`compute_pool.enabled: false`, `mode: "off"`). Coding-agent CLIs and API credentials remain on the local host (including under Turbo's `local_only` guard), while heavy builds, test suites, and UI capture can be offloaded to remote Linux or Windows/WSL2 SSH hosts via `hflow compute list|doctor|run|enable|disable|clear-cache`, `hflow config set-compute`, the visual Config Center, or `HFLOW_COMPUTE_POOL` / `HFLOW_VERIFY_HOST` / `HFLOW_UI_HOST`.
- **Optional SRE Alert Webhook bridge**: Configure the bridge with `hflow config set-sre [--enable|--disable] [--url URL] [--token-env NAME] [--token-file PATH] [--timeout SECONDS] [--node-map ALIAS=NAME,...] [--clear-node-map] [--notify-on-doctor|--no-notify-on-doctor] [--reset]`. The token may come from `HFLOW_SRE_TOKEN_ENV` or `HFLOW_SRE_TOKEN_FILE`; the endpoint may come from `HFLOW_SRE_WEBHOOK_URL`, and the default token environment variable is `AEGIS_WEBHOOK_TOKEN`. Tokens are never persisted in `config.json` or revealed by the visual Config Center, whose center SRE Webhook card shows only the read-only `token_configured` state. Send a connectivity test with `hflow compute test-sre [--host <alias>]`. A standalone, short-lived CLI process can inspect and report doctor findings with `hflow compute doctor --notify-sre`; the `sre_webhook.notify_on_doctor` config switch controls whether doctor reports findings to SRE by default. Best-effort `POST /webhooks/alert` reports real failing nodes found by doctor (excluding `slots_full`) and compute-pool breaker transitions, never ordinary code-test failures (`verify_fail`). Breaker state is tracked only during one `ComputePool` lifetime. Breaker/recovery reports use an asynchronous, nonblocking ordered queue: reporting does not hold a remote slot or delay local fallback, and webhook outages never block local work.
- **Windows/WSL2 auto-detection & stdin-streamed sync**: When a POSIX SSH probe fails with exit `!= 255` (or `host_wsl_distros` is configured for a host), `fleet.py` auto-detects Windows/WSL2 via `wsl -l -q` (skipping utility distros such as `docker-desktop`), wraps remote commands with base64 process substitution to preserve SSH `stdin`, and reuses SSH `ControlMaster` connections. `hflow sync-nodes` streams the single-file `hflow` binary over SSH `stdin` directly into WSL2 without requiring `scp`.
- **Shared multi-host verification & test sharding**: Formations share one `ComputePool` instance per run across warm persistent slots (`~/.hflow-compute/<repo-slug>/slot-<N>`, protected by cross-process slot locks), incremental `git bundle` sync over SSH `stdin`, capability routing (`python3`, `node`, `docker`, `playwright`, `ffmpeg`, `xvfb`, `gui`, `gpu`, `wsl`, OS/arch), and per-node circuit breakers. Standalone `hflow verify` and `hflow compute run` support `--host auto|local|<ssh>` and `--shards [auto|N|1]` (`N>1` is a numeric cap, `auto` uses free slots, `1` disables sharding; explicit `--shards auto|N` overrides a stored `shard_verify: false`). They shard `unittest`, `pytest`, `jest`, `vitest`, `playwright`, and chained lint/typecheck commands when `>= 2` remote slots are free. `hflow compute run` requires `--repo` and also accepts `--require`, `--timeout`, `--no-cache` (bypassing `verify_cache` lookup and write), and `--command` or `-- <command>` (a literal `--` inside the command is preserved, as in `git log -- README.md`). `hflow config set-compute` also accepts the negative toggles `--no-shard-verify`, `--no-cache`, `--no-fallback-local`, and `--verify-host ""` to clear a pinned verification host. A dirty worktree is not reported as a remote pass of committed `HEAD`: verification runs locally against those edits, and `compute run` runs locally when `fallback_local` is true or returns an error when it is false. Remote shard discovery inspects the committed Git tree (`git ls-tree -r -z`) directly so paths present only in the target commit are included and quoted filenames are never mishandled. A temporarily full slot is waited on and is not classified as `remote_env_error`. `ComputePool.sync_workspace`, `run_command`, `run_command_sequence`, and `run_sharded_verification` accept `clean_untracked` (default `True`) and `preserve_build_outputs` (default `False`): skipping `git clean` only when a warm slot's `HEAD` already matches `subject_sha` (switching commits always cleans), while `run_command_sequence` holds one `(node, slot)` lease across sequential steps and restarts from step 1 on failover. `ResourceManager.run_verification` and `run_verification_sequence` forward those flags (along with `prefer_host` and `force_local`) with signature-guarded compatibility for mock pools.
- **Clean-tree `verify_cache`**: Passing verification results are cached in SQLite (`verify_cache`) keyed by clean Git tree SHA (`HEAD^{tree}` with clean `git status --porcelain`), command hash, a canonical repository identity (`canonical_verify_repo_key`, derived from normalized `remote.origin.url` or `git-common-dir` plus `--show-prefix` so isolated worktrees and audit clones of the same repo share cache hits while distinct repos/subdirectories stay isolated), and execution-scoped environment fingerprint (local vs remote host/capabilities, so local and remote caches never cross; default 24 h TTL / `86400s`). Dirty working trees and `--no-cache` bypass the cache; failures and `remote_env_error` are never cached. Clear entries anytime with `hflow compute clear-cache [--repo PATH]`.
- **Fail-first rerun**: On verification failure, `hflow` extracts up to 16 failing targets (`unittest`, `pytest`, `playwright`, `jest`, `vitest`) into `[Fail-First Targets]` feedback and reruns those targeted failures first on retry before executing the full suite (falling through to the full suite automatically if a previously failed test was renamed or deleted). Resuming a paused relay with `--from-next` keeps that verification result when the verification command is unchanged, so the first resumed check reruns the failed targets before the full suite.
- **`remote_env_error` isolation**: Remote transport drops, exit codes `255`/`126`/`127`, sync errors, and disk/WSL/shell environment errors classify as `failure_domain="remote_env_error"`, trip the node's circuit (`circuit_cooldown_secs`, default `300s`), fail over to another eligible node, and fall back locally when `fallback_local=true`. A failing shard does not hide another shard's `remote_env_error`. When `fallback_local=false` or unrecoverable, formations isolate `remote_env_error` from code failures — no worker retry, speculative repair, or escalation loop, no runner reliability penalty (including a pair driver whose verification hit an outage), and never cached. `hflow compute disable` and `hflow config set-compute --disable` set `enabled=false`, `mode=off`, and clear `verify_host`, so ordinary verification stays local.
- **`--ui-host` remote UI capture with local review**: `hflow ui-verify --ui-host auto|local|<ssh>` (as well as `--ui-host` on `hflow run` and formations, or `HFLOW_UI_HOST`) captures recordings remotely, streams only validated regular files (`recording.*`, `telemetry.json`, `keyframes/*`, `<= 100 MiB`, no symlinks) back via tar-over-SSH, and always runs VLM review **locally** so model credentials stay on this machine (falling back to local capture if `fallback_local=true`).

```bash
hflow compute list                                        # Inspect pool hosts, slots & capabilities
hflow compute doctor                                      # Probe SSH / WSL2 reachability & tools
hflow config set-sre --enable --url <url> --token-env AEGIS_WEBHOOK_TOKEN --timeout 5 --notify-on-doctor
hflow compute doctor --notify-sre                         # Best-effort report of real node failures
hflow compute test-sre [--host <alias>]                   # Send a test alert; optional host targets a node
hflow compute enable --mode auto --hosts linux-host,win-wsl --exclude gpu-* --max-slots linux-host=3 --ui-host linux-host --verify-host local
hflow compute run --repo . --host auto --require python3,docker --timeout 600 --no-cache -- python3 -m pytest -q
hflow verify --host auto --shards 4 -- python3 -m unittest discover -s tests
hflow config set-compute --enable --mode remote --hosts alpha,beta --exclude gpu-* --max-slots alpha=3 --ui-host alpha --verify-host local --shard-verify --cache --fallback-local
hflow compute disable                                     # enabled=false, mode=off, verify_host cleared
hflow ui-verify --repo . --url http://127.0.0.1:3000 --ui-host auto
hflow compute clear-cache --repo .
```

### Daemonless SSH + tmux fleet, OPC OS & single-file build

- **SSH + tmux Fleet**: `hflow nodes` probes local and `~/.ssh/config` hosts (respecting `ssh_skip_patterns`). Dispatch with `--host auto|local|<alias>`, tune per-host caps via `machine_concurrency`, optionally set a bare-repo SSH Git hub (`git_hub_host` / `git_hub_base`), and distribute the verified single-file binary via `hflow sync-nodes` (or `make release` / `auto_sync_nodes`). `sync_skip_patterns` filters default sync targets, while explicit `--hosts` and configured `auto_sync_hosts` bypass `sync_skip_patterns`. When a POSIX SSH probe fails with exit `!= 255` (or `host_wsl_distros` is set), `fleet.py` auto-detects Windows/WSL2 hosts and `hflow sync-nodes` streams `hflow` over SSH `stdin` directly into WSL2 without `scp`.
  - **Cross-run host concurrency, local-first placement & remote infra circuit breaker**: `Ledger.list_running_attempts` / `count_running_attempts_by_host` (zero SQLite schema changes; reads `running` attempts on `running`/`paused` runs, ignores stale/unparseable entries older than `max_age_secs=7200.0`, normalizes blank hosts to `local`) reconcile against probed `FleetNode.active_sessions` / `active_jobs` (avoiding double-counting live remote `hf-*` tmux workers while still counting foreign sessions, post-probe launches, and disjoint local Herdr workers) before feeding `FormationOrchestrator._compute_wave_budget()` (floored at `>= 1`) and `_prepare` `planned_jobs`. Both `balanced` and `turbo` stay local-only when `--host auto` is used unless `fleet.allow_remote_spillover=true` or an explicit non-local `--host` is requested. A `RemoteInfraCircuitBreaker` trips a remote host into cooldown (`600 s` default) after `3` consecutive remote infrastructure failures (`Prepare remote worktree` / `Launch remote worker`) and falls back locally; Windows hosts without a detected WSL distro are rejected (`windows_missing_wsl_distro`) without sending raw POSIX shell commands, and long WSL/remote commands (`> 3,500` chars) stream over `wsl -d <distro> -- bash -s` stdin / remote temp scripts to avoid Windows command-line length limits.
  - **Remote `git bundle` streaming fallback & poll excerpts**: When a worker cannot reach the Git hub (connect errors with SSH exit `!= 255`), `GitBranchHub.prepare_remote_worktree` streams the commit bundle over SSH `stdin` (`transport="bundle"`), skips hub push, salvages commit-only (`push=False`), and retrieves worker commits as a base64-encoded bundle over SSH `stdout` (`pull_remote_branch_bundle`). `RemoteTmuxExecutor.poll` attaches the ANSI-stripped tail of `$marker.log` (`log_tail`) and surfaces a one-line excerpt (up to 240 chars) in `error` instead of an opaque failure message, while propagating `wsl_distro` across `poll`, `read_log`, `tail`, `salvage_git_work`, `send`, and `kill`.
- **Remote CoW cache**: After a Linux SSH worktree checkout succeeds, `hflow` best-effort hydrates gitignored `node_modules`, `dist`, `build`, and `out` entries from `~/.hflow-worktrees/<slug>/.warm-cache` (repository root and one directory down) with `cp -a --reflink=always`. If reflink is unsupported, dependencies fall back to a symlink and build artifacts fall back to a bounded copy or are skipped. Hydration never prints and never fails worktree creation. `HFLOW_WORKSPACE_HYDRATION=off` disables it.
- **OPC OS & v1 compatibility**: Stream structured NDJSON lifecycle events via `--json-events`. v2 `ExecutionSpec` (`repoPath`, `verifyCommand`, `qaPolicy`, `closeoutPolicy`) and legacy v1 `spawn` batches remain supported.
- [`scripts/build.py`](scripts/build.py) packs all **41 pure-stdlib modules** into one self-contained executable (`dist/hflow` → `~/.local/bin/hflow`, ~4.9 MB). Installation includes an embedded SHA-256 build manifest (`hflow --build-info`), atomic swap with an `hflow.prev` backup, Skill/Rules sync, and installation of both Herdr mods, validated with `herdr-app check` when available.

### Project-scoped research persistence (`hflow research`)

Keep investigations, architecture designs, RFCs, and reports inside the target repository instead of ephemeral tool scratch directories:

- **7-level root resolution & containment**: Resolves the project research directory from highest to lowest precedence: `--research-dir` > `ExecutionSpec.research.root_dir` > `HFLOW_RESEARCH_DIR` > repo-local `.hflow/research.json` > matched `$HFLOW_HOME/rules/<pack>/rule.json` > `$HFLOW_HOME/config.json` `research` > `docs/research`. Config files (`.hflow/research.json`, `rule.json`, `$HFLOW_HOME/config.json`), `ExecutionSpec.research.root_dir`, and `HFLOW_RESEARCH_DIR` reject absolute paths, while CLI `--research-dir` accepts a workspace-contained absolute path (normalized to repo-relative); every read/write still enforces component-wise `O_NOFOLLOW` containment rejecting `..`, symlinks, and forbidden roots. (Note: `qa_closeout.py` and `delivery.py` exclude `.hflow/` from dirty-tree staging/auto-commit, so commit `.hflow/research.json` explicitly if you want it shared in Git.)
- **Standardized layout & idempotent indexing**: Topic directories follow `<research_dir>/<YYYY-MM-DD>-<slug>/` with restricted YAML 1.2 frontmatter, `SUMMARY.md` (capped at **16 MiB** for publishing and index scanning; manually placed `>16 MiB` summaries are skipped during indexing without blocking unrelated note promotions or smaller `--overwrite` replacements), and sentinel-fenced `INDEX.md` (`<!-- hflow-research-index:start -->` / `<!-- hflow-research-index:end -->`). Refreshing an existing `INDEX.md` requires filesystem atomic exchange (`renameatx_np` `RENAME_SWAP` on macOS / `renameat2` `RENAME_EXCHANGE` on Linux) and fails closed if unsupported rather than risking concurrent-save loss. Manage topics with `hflow research init <slug>|list|show <topic>|index|promote` (`list` and `show <topic> [--full] [--doc]` are read-only Worker data-plane commands; `init <slug>` — whose `--doc` rejects `SUMMARY.md` and nested `SUMMARY.md/*` subpaths before `--dry-run` and apply — `index [--check]`, and `promote` are coordinator-only). `promote --topic <id|slug>` (`--create` to initialize) ingests artifacts/notes (`--from-run`, `--artifact`, `--task`, `--kind`, `--include-notes`), worktrees (`--from-worktree`, `--path`, `--include-ignored`), or files (`--from`, `--as`, `--assets-subdir` / `--no-assets-subdir`) with SHA-256 idempotency, conflict modes (`--overwrite` / `--rename-on-conflict`), `--dry-run`, and privacy checking (`--privacy-check block|warn|off`); `research.promoted` ledger events enforce a 12 KiB UTF-8 JSON budget per event (splitting batches automatically and failing closed before disk writes if a single record exceeds 12 KiB or would be truncated). Configure machine defaults with `hflow config set-research`.
- **Briefing directives & continuity context**: Non-mock worker briefings receive role- and scope-aware `[项目内研究文档沉淀规范]` rules banning private/temp report drops (`.claude/`, `~/.claude/plans/`, host `brain/scratch`, `/tmp`). Set optional `research.topic_slug` (`topicSlug` in `ExecutionSpec.research` / `.hflow/research.json` / `rule.json` / `$HFLOW_HOME/config.json`) to a single safe topic directory name below `<research_dir>` (strictly validated against path traversal/escape) to steer workers toward a specific topic folder, and set optional `designDocPath` (`design_doc_path`) on `ExecutionSpec` to surface a repository design doc path directly in the briefing objective. Non-`qa_fix`, non-mock workers also receive a bounded, sanitized read-only `[项目已有研究索引摘要]` derived from scanned topic frontmatter/metadata under `<research_dir>` (default `max_context_topics=8`, `max_context_chars=1600`; override with `HFLOW_RESEARCH_CONTEXT=0|1`).
- **Auto-indexing, salvage & prune shields**: Closeout and delivery refresh `INDEX.md` automatically when `auto_index_on_closeout` is enabled and research files changed. `worktree_gc.py` shields unpromoted research checkouts (`unpromoted_research`) and ledger-recorded promoted research destinations (even when Git-ignored under a one-off `--research-dir`, checked under `ledger_io_lock` during `hflow stop --apply`) unless explicitly overridden via v3 `hflow stop --apply --discard-unmerged` (which removes worktrees without salvaging), while legacy v1 `hflow close --batch <id>` defaults to partial close when unmerged research files are found unless `--force` is passed (which removes worktrees without salvaging); `salvage_worktree_research()` runs during closeout primary-worktree and secondary-worktree cleanup as well as race-loser preservation (`preserve_race_losers` defaults to `true`) to archive unmerged/untracked/ignored research files as `research_salvage` run artifacts, and run-scoped, standalone, formation auto-closeout, and live-coordinator abort worktree cleanup likewise retain checkouts holding SQLite-recorded promoted research destinations (including Git-ignored one-off `--research-dir` files and post-promotion edits) under `ledger_io_lock`; `hflow prune` preserves unpromoted research artifacts by default (printing `unpromoted_research` advisories with promote hints) AND protects all SQLite-recorded promoted research destinations (including promoted copies edited afterward) under a directory-level advisory lock spanning live quiescent SQLite reloads and destructive deletions across media, `pruned.json`, rule evidence, UI scratch, retro bundles, evolve backups/queue, temporary cleanup, and managed Git worktrees.

### sTLA+ formal verification (`formal/`)

- **4 bounded specs, 27 negative mutations**: [`formal/`](formal/) models `herdr-flow`'s highest-risk concurrent state machines in sTLA+ (`DeliveryGuardrails`, `DagSpeculativePipeline` across 3 modes, `WorktreeGcSafety`, and `ComputePoolLease`) — **6** baseline TLC configurations, **27** targeted negative mutation controls (`4 + 6 + 9 + 8`, adding `drop_sibling_cancel` and `wrong_merge_finish` on `DagSpeculativePipeline`) that prove key modeled safety invariants and liveness properties fire when guardrails are broken, **4** plain-English view modules (`formal/views/*.view.mjs`), and `formal/manifest.json` (tracking `sync_commit` and `19` baseline findings: `18` open, `1` resolved — `DG-05`).
- **Zero-dep runner & graceful CI skip**: Run `make test-formal` (which invokes `python3 scripts/formal_check.py --require-stla`), `python3 scripts/formal_check.py --list`, or `python3 scripts/formal_check.py --spec <id> --skip-mutations --json`. Discovers `stla` via `--stla-bin` > `HFLOW_STLA_BIN` > `PATH` > `~/.local/bin/stla` (resolving relative `PATH`-discovered binaries to absolute paths); fails closed on empty manifests (`status="invalid_manifest"`, exit `1`); runs TLC inside a temporary `-metadir` with `-workers 1 -noGenerateSpecTE` (zero `states/` or `*_TTrace_*` repo clutter) and exits `0` with `status="skipped_no_stla"` when `stla` is absent without `--require-stla`.
- **Repo-local skill**: [`.agents/skills/verify-herdr-flow-formal/SKILL.md`](.agents/skills/verify-herdr-flow-formal/SKILL.md) documents the plain-language property table, coverage map, drift workflow, and honest known findings. It is **repo-local** and is **not** auto-synced by `scripts/build.py --install`.

<a id="quick-start"></a>

## Quick start (90 seconds)

**Prerequisites**: macOS or Linux (POSIX `fcntl`), Python 3.10+, Git, and at least one authenticated coding CLI (`codex`, `claude`, `cursor-agent`, `grok`, `omp`, or `agy`). Running a live `race` or cross-family `audit` requires **at least two healthy model families** plus a cross-family read-only reviewer. Herdr Desktop (`herdr-app` + `hc`) is optional (adds supervised split panes and the live GPUI tab; headless and SSH + tmux work without it). `gh` is only needed for PR closeout on `--protected` repos.

```bash
# 1. Clone, build, verify, and install ~/.local/bin/hflow (+ Skill, rules, Herdr Mod)
git clone https://github.com/magele758/herdr-flow.git
cd herdr-flow
./scripts/install.sh --no-sync-nodes
export PATH="$HOME/.local/bin:$PATH"

# 2. Check your local CLIs, resolved slots, and offline contracts
hflow doctor
hflow models show
hflow selftest --tier all-offline
```

```bash
# 3. Preview a race right inside this repo — zero side effects, zero untracked files
hflow race 'Tighten setup documentation for faster onboarding' \
  --paths README.md \
  --hypothesis 'Lead with prerequisites and live doctor checks' \
  --hypothesis 'Lead with install commands and a runnable dry-run' \
  --verify 'python3 scripts/check.py --tier l0' \
  --host local --dry-run
```

Ready for a **live, copy-pasteable sandbox run**? Create a throwaway repo under `/tmp/hflow-demo` and keep the spec JSON outside it (`/tmp/race-demo.json`) so dirty-tree snapshots never capture the spec file:

```bash
set -euo pipefail

# Create a tiny self-contained demo Git repo with a real unit test
DEMO_REPO=/tmp/hflow-demo
rm -rf "$DEMO_REPO" && mkdir -p "$DEMO_REPO"
git -C "$DEMO_REPO" init -q
printf 'def add(a, b):\n    return a + b\n' > "$DEMO_REPO/calc.py"
printf 'import unittest, calc\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(calc.add(2, 3), 5)\n' > "$DEMO_REPO/test_calc.py"
git -C "$DEMO_REPO" add calc.py test_calc.py
git -C "$DEMO_REPO" commit -q -m "init: calc baseline"

# Write the race spec outside the repo
cat > /tmp/race-demo.json <<'JSON'
{
  "repoPath": "/tmp/hflow-demo",
  "title": "Add subtract and multiply helpers",
  "description": "Add sub(a, b) and mul(a, b) to calc.py with unit tests in test_calc.py.",
  "verifyCommand": "python3 -m unittest discover -s .",
  "hypotheses": [
    {"description": "Minimal pure functions with focused unit tests"},
    {"description": "Type-annotated helpers with edge-case tests"}
  ],
  "criteria": ["Zero new dependencies", "Preserve existing add(a, b) signature"]
}
JSON

# Preview first, then run and verify ok + awaiting_closeout before calling closeout
hflow race --spec-file /tmp/race-demo.json --dry-run
RACE_JSON=$(hflow race --spec-file /tmp/race-demo.json --json)
RUN_ID=$(printf '%s' "$RACE_JSON" | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d.get("ok") and d.get("status") == "awaiting_closeout" and d.get("run_id"), d
print(d["run_id"])
')

hflow closeout --run "$RUN_ID"             # Preview plan (non-empty --run required)
hflow closeout --run "$RUN_ID" --apply     # Land only after reviewing the plan

# UI video gate: functional acceptance criteria, grok keyframe reviewer, and dual-track review
hflow ui-verify --run "$RUN_ID" --ui-criteria "primary action succeeds" --ui-dual-review

# Disk & terminal GC (plan-first dry-run until --apply; cleans finished hf-* Herdr terminals via hc rm, preserves verdicts & active runs)
hflow prune
hflow prune --days 7 --max-mb 500 --apply
hflow prune --all-finished-terminals --apply   # Opt into non-hf-* finished Herdr terminals too

# Stop a v3 run (plan first; explicit apply; add --discard-unmerged only to permit dropping unique commits)
hflow stop --run "$RUN_ID"
hflow stop --run "$RUN_ID" --apply
hflow stop --run "$RUN_ID" --apply --discard-unmerged

# AGY official OAuth switch + graceful in-place reload of eligible local Herdr agy tabs
hflow agy-switch --dry-run
hflow agy-switch                           # Official logout/login/usage, then reload eligible tabs
hflow agy-switch --reload-only             # Reload eligible local Herdr agy tabs without re-login

# Open the interactive loopback graph anytime (runs in foreground; Ctrl-C to exit)
hflow ui --run "$RUN_ID"
```

<a id="reference"></a>

## Reference

<details>
<summary><strong>All 44 CLI commands</strong></summary>

| Group | Command | Purpose |
| :--- | :--- | :--- |
| Orchestrate | `hflow run` | Universal front door (`--mode auto\|solo\|race\|relay\|pair\|decompose\|audit`, `--from-next`, `--host`, `--json-events`) |
| Orchestrate | `hflow race` | Heterogeneous multi-candidate race shortcut |
| Orchestrate | `hflow relay` | Cross-session `Next` checkpoint relay shortcut |
| Orchestrate | `hflow pair` | Driver + Navigator `@mention` pairing shortcut |
| Orchestrate | `hflow decompose` | Contract-first DAG shard orchestration shortcut |
| Orchestrate | `hflow audit` | Frozen-SHA isolated read-only audit shortcut |
| Orchestrate | `hflow closeout` | v3 run-scoped plan-first Git closeout; only `--apply` mutates Git/PR |
| Orchestrate | `hflow stop` | Plan-first v3 run stop (`--run`); `--apply` requests stop and safe cleanup, `--discard-unmerged` explicitly permits dropping unique commits, `--keep-git` skips Git cleanup |
| Orchestrate | `hflow deliver` | Run-scoped Release Judge and delivery (`--plan`, `--approve`, `--resume [DELIVERY_ID]`, `--list`, `--status`, `--dismiss <DELIVERY_ID>`, `--dismiss-stale`, `--plan`, `--older-than-hours`, `--reason`, `--judge-timeout`) |
| Data plane | `hflow mention` | Send a durable `@mention` inside the run |
| Data plane | `hflow note` | `add` · `next` (publish immutable `Next` checkpoint) |
| Data plane | `hflow wait` | Wait for run events (`--for`, `--quorum`, `--heterogeneous`) or legacy v1 `--batch` |
| Data plane | `hflow artifact` | `add` · `list` SHA-256 artifact manifests |
| Data plane | `hflow verdict` | `submit` · `show` · `compare` (`compare` is coordinator-only; takes `--audit` & `--against`) |
| Data plane | `hflow board` | `show` · `apply` (`apply` is coordinator-only) |
| Data plane | `hflow status` | Inspect bound run, `--runs`, or legacy v1 `--batch` (displays live resolved Cursor slot models) |
| Data plane | `hflow research` | `init <slug>` (`--title`, `--date`, `--tags`, `--status`, `--summary`, `--run`, `--doc`, `--reuse`, `--dry-run`) · `list` (`--status`, `--tag`, `--run`, `--since`, `--limit`) · `show <topic>` (`--full`, `--doc`) · `index` (`--check`, `--dry-run`) · `promote` (required `--topic`, `--create`, `--title`, `--date`, `--from-run`, `--artifact`, `--task`, `--kind`, `--include-notes`, `--from-worktree`, `--path`, `--include-ignored`, `--from`, `--as`, `--assets-subdir`/`--no-assets-subdir`, `--overwrite`, `--rename-on-conflict`, `--privacy-check`, `--dry-run`) — project-scoped research persistence (`list` and `show` are Worker-allowed read-only, pinned to the bound run's repository with foreign `--repo` and `--research-dir` rejected exit `3`; `init`, `index`, and `promote` are coordinator-only, blocked for Workers with exit `3`; coordinator supports `--repo`, `--research-dir`, `--json`) |
| Observe | `hflow graph` | Render snapshot (`unicode`, `ascii`, `mermaid`, `json`, `html`) |
| Observe | `hflow watch` | Interactive alternate-screen terminal observer |
| Observe | `hflow ui` | Loopback web UI (`127.0.0.1`, SVG + SSE + `/config` + video inspector) |
| Models & rules | `hflow models` | `show` · `refresh` · `list` · `pin` · `unpin` · `register` · `stats` · `doctor` · `diff` (`show` / `diff` auto-refresh entries past the 6 h TTL or with changed source mtimes; `register` discovers or adds model slots) |
| Models & rules | `hflow executors` | `list` · `show` · `probe` · `events` |
| Models & rules | `hflow config` | Visual Config Center (`ui` by default), `show`, `set-executor`, `add-model`, `remove-model`, `set-slot`, `delete-slot`, `restore-slot`, `set-ui-verify`, `set-view`, `set-profile`, `set-delivery`, `set-compute`, `set-research` (`--default-dir`, `--inject-context`, `--max-context-topics`, `--max-context-chars`, `--auto-index`, `--privacy-check`, `--reset`, `--json`), `set-sre`, `set-sound`, and model registration controls |
| Models & rules | `hflow sound` | `play [--sound PRESET] [--file PATH] [--force] [--json]` — play the completion sound explicitly (e.g., at the end of a multi-Wave workflow); respects `HFLOW_SOUND=0`, `CI`, and `enabled=false` unless `--force` |
| Models & rules | `hflow rules` | `list` · `match` · `show` · `check` · `init` · `init-delivery` |
| Models & rules | `hflow cursor-models` | List model IDs available to `cursor-agent` |
| Models & rules | `hflow agy-switch` | Official `agy` OAuth account switch (`logout` / `login --no-browser` / `usage`) + graceful in-place reload of eligible local shell-hosted Herdr `agy` terminals (`agy -r <uuid>` / `agy -c`; `--dry-run`, `--reload-only`, `--include-working`, `--continue-only`, `--no-reload`, `-f`, `--json`) |
| Verify & evolve | `hflow verify` | Standalone verification runner with clean-tree `verify_cache`, remote compute-pool offload (`--host auto\|local\|<ssh>`), optional test sharding (`--shards [auto\|N\|1]`), and `--no-cache` |
| Verify & evolve | `hflow ui-verify` | UI / workflow video verification (`--driver playwright\|skydive\|koto`; Skydive is local macOS desktop E2E with `--skydive-prompt` / `--skydive-prompt-file` and `--skydive-timeout`; Koto is quota-free local loopback desktop E2E with `--koto-prompt` / `--koto-prompt-file`, `--koto-url`, `--koto-target-app`, `--koto-max-turns`, `--koto-timeout`, and `--koto-confirm-policy fail_closed`; correlate appended server logs with repeatable `--server-log` or post-capture `--server-log-command`; `--ui-criteria`, `--ui-dual-review`, `--reviewer`, `--review-mode`, `--ui-host auto\|local\|<ssh>` for Playwright/custom remote capture with local review; auto VLM chain `agy` → `codex` → `grok`); subcommands `show`, `waive` |
| Verify & evolve | `hflow prune` | Plan-first cleanup for UI scratch, expired/over-budget media (recordings and UI keyframes `.mp4`/`.webm`/`.png`/`.jpg`/`.jpeg`/.webp), `rule-evidence` artifacts and stale ephemeral rule scratch (`settings-pinned`, `baseline-*`), orphaned `hflow-*` temp dirs (including aged read-only `hflow-audit-*` snapshots and aged untracked `hflow-*` linked git worktrees via safe Git GC), orphan live `hf-*` worker terminals from inactive/dead runs, finished `hf-*` Herdr terminals (removed via `hc rm`, never killing live panes), stale `judging` deliveries (at least `max(900 s, 3 × judge timeout)` old), and safe Git worktree/branch GC limited to `hf-` worktrees and `opc/` / `hf-` branches. GC checks coordinator liveness and reconciles d…; on macOS, `getconf DARWIN_USER_TEMP_DIR` is queried with timeout/error tolerance; its realpath is deduplicated with `tempfile.gettempdir()` and `/tmp` so overridden `TMPDIR` does not miss stale system temp dirs.ead-coordinator runs; unique commits are preserved unless explicitly discarded by `hflow stop --apply --discard-unmerged`. Also scans retro bundles and evolve backups by default; `--retro-days` (default `30`) sets retro bundle retention, and `--no-evolve` skips retro bundle and evolve backup cleanup. Never deletes the evolve queue, retro checkouts, or active undo backups. Tune with `--days` (default `7`), `--max-mb` (default `500`), `--tmp-hours` (default `24`), `--rule-evidence-days` (default `7`), `--rule-evidence-max-mb` (default `1024`), `--retro-days` (default `30`), `--awaiting-closeout-days` (default `14`), `--no-scratch`, `--no-media`, `--no-rule-evidence`, `--no-tmp`, `--no-evolve`, `--no-terminals` (orphan live worker terminals only), `--no-finished-terminals` (finished Herdr terminals), and `--all-finished-terminals` (opts into non-`hf-*` finished Herdr terminals; mutually exclusive with `--no-finished-terminals`). `--apply` executes deletion/reaping and marks stale `judging` deliveries `failed`, while preserving JSON verdicts, delivery rows, active runs (`running`/`paused` for orphan live worker terminals; also non-stale `awaiting_closeout` within `--awaiting-closeout-days` and live `ui-verify/.active.pid` locks for other classes), and the caller's own terminal (`HC_TERMINAL_ID`) without following symlinks. Finished-terminal discovery reads on-disk `terminals.json` (no core start); open legacy batches stay, and machine-qualified or other-ledger terminals are removed only when that ledger shows the owning run is inactive or gone. A failed inventory is an error. Ownership is re-read from SQLite immediately before `hc rm`. `HC_SOCKET` selects that session when set, and open legacy batches in the default home stay protected when `HFLOW_HOME` is set. |
| Verify & evolve | `hflow doctor` | Live host, Herdr, CLI, and model-stack diagnostics, including the read-only `WARN`-only `l2.core.shell_hygiene` check (orphaned `zsh` `ppid=1`, total `zsh`, `gitstatusd` storms, and finished Herdr terminals; prints a `fix:` remediation line on `WARN`, and `--json` includes top-level `finished_hc_terminals` when the on-disk Herdr terminal inventory for the `HC_SOCKET` session (otherwise `HC_SESSION`) can be read, including when `hc` is not on `PATH`; this check does not start Herdr core) |
| Verify & evolve | `hflow selftest` | `--tier l0\|l1\|l2\|l3\|all-offline\|all`, `--repo-tests`, `--require-cli`, `--live-smoke`, `--smoke-runner`, `--model`, `--sandbox shadow\|host`, `--no-record` |
| Verify & evolve | `hflow evolve` | `status [--all]` · `recommend [--id]` · `apply [--id] [--plan\|--dry-run]` · `export-fixture --id` · `dismiss --id` · `snooze --id [--days]` · `undo --id` · `review [--run] [--repo] [--llm] [--runner] [--plan]`. `apply` without `--id` keeps local self-heal; `--plan` / `--dry-run` only preview |
| Verify & evolve | `hflow retro` | Postmortem analytics; default run appends a pending-proposal hint when proposals exist; `--review`, `--fix`, `--fix --apply` |
| Fleet | `hflow nodes` | Probe local and configured SSH hosts |
| Fleet | `hflow sync-nodes` | Sync verified single-file `hflow` binary to managed SSH hosts |
| Fleet | `hflow compute` | `list` · `doctor [--notify-sre]` · `run --repo --host --require --shards --timeout --no-cache -- <command>` · `test-sre` · `enable` · `disable` · `clear-cache` — remote compute pool node discovery, capability probing, sharded execution, optional SRE alert testing/reporting, config toggling, and `verify_cache` clearing |
| Legacy v1 | `hflow spawn` | Launch a v1 batch (`shared` or `worktree`, up to 16 jobs; includes 120 s fail-fast startup splash-stall detection) |
| Legacy v1 | `hflow tail` | Live status and terminal tail for v1 batch workers |
| Legacy v1 | `hflow retry` | Restart a failed v1 worker with same or alternate runner |
| Legacy v1 | `hflow fix` | Send review findings back into an active v1 worker session |
| Legacy v1 | `hflow merge` | Merge a v1 worktree batch |
| Legacy v1 | `hflow close` | Close a v1 batch (`--batch`, optional `--force` to remove worktrees with unmerged research) and clean up terminals/worktrees |
| Meta | `hflow version` | Print `hflow 3.0.0` (`--json` supported) |

The global flag `-C <repo>` switches working directory before execution. Shared orchestration flags include `--spec-file`, `--target-sha`, `--from-next`, `--mainline-verdict`, `--subtasks-file`, `--research-dir`, `--incremental-from <sha>`, `--prior-verdict <id>` (loads prior `prior_defects` automatically), `--isolation auto|shared|worktree`, `--complexity simple|medium|complex`, `--risk-tier`, `--max-fix-rounds`, `--max-pair-cycles`, `--post-mode`, `--allow-same-family`, `--skip-audit`, `--dry-run`, `--auto-closeout`, `--auto-push`, `--protected`, `--no-viz`, `--view hidden|split|tabs`, `--delivery manual|judge|strict`, `--delivery-target`, `--ui-verify`, `--ui-verify-mode`, `--ui-url`, `--ui-host auto|local|<ssh>`, `--ui-reviewer`, `--ui-criteria` (repeatable), `--ui-dual-review`, `--no-quota-failover`, `--max-quota-failovers N`, `--json`, and `--jsonl`. For audit calls, incremental re-audit is used from `qa_round>=2`; after 2 consecutive non-converging rounds, built-in QA and repeated outer audit calls return structured `needs_human_triage` details. Oversized diffs (>3,000 total lines or >1,500 single-file lines) emit a non-blocking split-PR notice. Both `--view` and `--delivery` also accept `auto` to use configured defaults. Legacy v1 batches disable automatic failover with `--no-auto-failover`. Local full-speed runs use the Turbo Execution Profile flags `--turbo`, `--profile auto|balanced|turbo`, and `--max-concurrent` (see [Turbo Execution Profile](#turbo-execution-profile)).

</details>

<details>
<summary><strong>Environment variables</strong></summary>

**User-configurable variables**

| Variable | Effect |
| :--- | :--- |
| `HFLOW_HOME` | Root for state, ledger, catalog, rules, and viz cache (default `~/.herdr/hflow`) |
| `HFLOW_LEDGER_DB` | Override SQLite ledger path (default `$HFLOW_HOME/ledger.db`) |
| `HFLOW_MAX_CONCURRENT_JOBS` | Default per-host concurrency cap (default `16`, clamped `1–64`) |
| `HFLOW_PROFILE` | Execution profile override: `balanced` (default) or `turbo`. A known value wins over `HFLOW_TURBO` |
| `HFLOW_TURBO` | Set to `1` (`true`/`yes`/`on`/`turbo`) to select the Turbo Execution Profile; `0` (`false`/`no`/`off`/`balanced`) keeps balanced |
| `HFLOW_VIZ` | Set to `0` (`false`/`off`/`no`) to disable automatic viz cache publishing and background Herdr tab |
| `HFLOW_VIEW` | Override the local worker view default (`hidden`, `split`, or `tabs`) |
| `HFLOW_INTERNAL_MULTI_AGENT` | Set to `0` (`false`/`off`/`no`) to disable adaptive native multi-agent guidance in worker briefings for either profile, including Turbo's `simple` tasks and all audit depths |
| `HFLOW_STRAGGLER_MIN_SECS` | Minimum elapsed seconds before isolated `decompose` triggers an optional quality-gated cross-family hedge for a lone straggler shard (default `60`) |
| `HFLOW_DELIVERY` | Override the local delivery autonomy default (`manual`, `judge`, or `strict`) |
| `HFLOW_DELIVERY_TARGET` | Override the local default with any of the six delivery targets |
| `HFLOW_DELIVERY_INBOX` | Set to `0` or `1` to disable or enable delivery escalation in the Plannotator Inbox (enabled by default) |
| `HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS` | Override `delivery.judge_timeout_secs` for the Release Judge (default `300`, clamped `30–1800`) |
| `HFLOW_RULE_CHECK_TIMEOUT` | Override Repo Rules non-`produce` check timeout in seconds (default `300`, positive integer clamped to `30–7200`; invalid or non-positive values fall back to `rule.json` `timeout_secs` or `300`) |
| `HFLOW_RULE_PRODUCE_TIMEOUT` | Override Repo Rules `--produce` check timeout in seconds (default `1800`, positive integer clamped to `30–7200`; invalid or non-positive values fall back to `rule.json` `produce_timeout_secs` or `1800`) |
| `HFLOW_DISABLE_ADAPT_HOOKS` | Set to `1` to disable post-task and post-run executor adaptation hooks |
| `HFLOW_DISABLE_WATCHDOG` | Set to `1` to disable the background coordinator watchdog that reaps run terminals and cancels the run if the coordinator is SIGKILLed |
| `HFLOW_DISABLE_EVOLVE` | Set to `1` / `true` / `yes` / `on` to disable post-run review and briefing lesson injection |
| `HFLOW_EVOLVE_NOTIFY` | Post-run notify mode: `inbox` (default), `terminal`, or `off`. Invalid or unset values use `inbox`. Only `inbox` sends Plannotator inbox. `off` also suppresses the stderr pending-proposal message |
| `HFLOW_SELFTEST` | Set to `1` to suppress post-run review |
| `HFLOW_GIT_HUB_HOST` / `HFLOW_GIT_HUB_BASE` | Optional SSH bare-repo Git hub for multi-machine fleets (falls back to `origin` when unset) |
| `HFLOW_COMPUTE_POOL` | `off` / `auto` / `remote` (or `0`/`1`/`true`/`false`/`yes`/`no`); overrides `compute_pool.enabled` and `compute_pool.mode` (default: off) |
| `HFLOW_VERIFY_HOST` | `auto`, `local`, or an SSH host alias; overrides `compute_pool.verify_host` (a non-`local` value auto-enables the pool in `auto` mode) |
| `HFLOW_UI_HOST` | `auto`, `local`, or an SSH host alias; overrides `compute_pool.ui_host` for remote UI capture |
| `HFLOW_SRE_WEBHOOK_URL` | Optional AegisFleet alert endpoint; SRE alerts use `POST /webhooks/alert` |
| `HFLOW_SRE_TOKEN_ENV` | Environment variable name from which to read the SRE bearer token (default: `AEGIS_WEBHOOK_TOKEN`) |
| `HFLOW_SRE_TOKEN_FILE` | Optional token-file path; token contents are never stored in `config.json` |
| `HFLOW_SOUND` | Set to `0` (`false`/`no`/`off`) to disable the completion sound; `1` (`true`/`yes`/`on`) enables it. Overrides `sound.enabled` in `$HFLOW_HOME/config.json` |
| `HFLOW_SOUND_FILE` | Custom completion-sound file path, or the built-in preset name `cow-mooing`. Overrides `sound.custom_file` / `sound.sound` |
| `HFLOW_SOUND_TRIGGERS` | Comma-separated automatic sound triggers (`deliver`, `closeout`, `run`, `audit`, `v1_batch`, or `none`; default: `deliver,closeout`). Overrides `sound.triggers` |
| `HFLOW_RESEARCH_DIR` | Override project-scoped research root relative to repo root (default `docs/research`; overrides `.hflow/research.json` and lower config layers, overridden by `ExecutionSpec.research.root_dir` and `--research-dir`) |
| `HFLOW_RESEARCH_CONTEXT` | Set to `0`/`1` (`false`/`true`/`no`/`yes`/`off`/`on`) to disable or force read-only `[项目已有研究索引摘要]` injection derived from scanned topic frontmatter/metadata under `<research_dir>` into worker briefings (overrides `research.inject_context`) |
| `HFLOW_STLA_BIN` | Explicit path or executable name for the `stla` binary used by `scripts/formal_check.py` (overrides `PATH` and `~/.local/bin/stla`; overridden by `--stla-bin`) |
| `HFLOW_WORKSPACE_HYDRATION` | `auto` (default), `cow`, `symlink`, `copy`, or `off`. `auto` copy-on-writes gitignored dependencies and build artifacts into isolated worktrees and verification clones; non-CoW filesystems symlink dependencies and bounded-copy artifacts. `off` disables hydration. Optional `.hflow/hydrate.json` sets repository defaults (includes, excludes, fallback limits); this variable overrides the file's mode |
| `HFLOW_UI_VERIFY` | Override `ui_verify.mode` (`off`, `auto`, or `always`) |
| `HFLOW_UI_VERIFY_REVIEWER` / `HFLOW_UI_VERIFY_MODEL` / `HFLOW_UI_VERIFY_EFFORT` | Override the UI-verify multimodal reviewer, model, or effort |
| `HFLOW_KOTO_URL` | Override local loopback Koto HTTP endpoint for `hflow ui-verify --driver koto` (default `http://127.0.0.1:8790`; strictly `127.0.0.1`, `localhost`, or `::1`) |
| `HFLOW_PLAYWRIGHT_NODE_MODULES` | Extra Node modules lookup path for built-in Playwright capture |
| `HFLOW_SOURCE_REPO` | Override local `herdr-flow` checkout path used by `hflow retro --review/--fix` |
| `HFLOW_AGY_MODEL` | Environment pin for the `agy` slot |
| `HFLOW_CURSOR_MODELS_JSON` / `HFLOW_CURSOR_UNIFIED_MODELS_JSON` | Legacy JSON override maps for Cursor slots |
| `HERDR_APP_HOME` | Override Herdr Desktop config directory (default `~/.config/herdr-app`) |
| `NO_COLOR` / `TERM` | Disable ANSI color (`NO_COLOR`); `TERM=dumb` uses plain ASCII rendering |

**Runtime-injected variables (set automatically by `hflow` / Herdr — do not set manually)**

| Variable | Injected into |
| :--- | :--- |
| `HC_TERMINAL_ID` | Set by Herdr; enables supervised split panes and background graph tab opening |
| `HFLOW_WORKER`, `HFLOW_RUN_ID`, `HFLOW_TASK_ID`, `HFLOW_ATTEMPT_ID`, `HFLOW_ACTOR`, `HFLOW_ROLE` | Bound worker CLI airlock identity |
| `HFLOW_REVIEW_WORKER` | Injected as `1` into `hflow retro --review` / `--fix` agent subprocesses; skips post-run review and briefing lesson injection |
| `HFLOW_UI_VERIFY_DIR` | Staging directory passed to `ui-verify --command` for `.mp4`/`.webm` output |
| `HFLOW_RULE_*` | Context variables (`PACK_ID`, `STAGE`, `REPO_ROOT`, `WORK_DIR`, `TARGET_SHA`, `BASE_SHA`, `APPLY`, `PRODUCE`, `ARTIFACT_DIR`, `RESULT_FILE`) passed to Repo Rules hook scripts |

</details>

<details>
<summary><strong>Machine-local <code>$HFLOW_HOME/config.json</code> schema</strong></summary>

Personal hosts, custom models, slot pins, execution profile, Turbo settings, worker view, delivery, UI-verify, and compute-pool defaults live in the machine-local `$HFLOW_HOME/config.json`. Every field is optional. `hflow config` edits this file atomically.

```json
{
  "default_max_concurrent": 16,
  "execution_profile": "balanced",
  "turbo": {
    "local_max_concurrent": 32,
    "race_candidates": 5,
    "speculative_repair": true,
    "speculative_repair_runners": 2,
    "speculative_repair_mode": "quality_gated",
    "speculative_repair_min_score": 0.85,
    "min_race_quality_score": 0.7,
    "min_quality_reliability": 0.65,
    "parallel_qa": true,
    "parallel_worktree_prep": true
  },
  "machine_concurrency": { "local": 12, "build-box": 8 },
  "auto_sync_nodes": false,
  "auto_sync_hosts": ["build-box"],
  "git_hub_host": "your-ssh-git-hub",
  "git_hub_base": "~/hflow-git-hub",
  "ssh_skip_patterns": ["bastion*"],
  "sync_skip_patterns": ["offline-box*"],
  "source_repo": "~/src/herdr-flow",
  "worker_view": "hidden",
  "delivery": {
    "autonomy": "manual",
    "default_target": "pr_auto_merge",
    "judge_slot": "high",
    "dual_for_high_risk": true,
    "min_confidence": 0.8,
    "max_fix_rounds": 2,
    "ci_timeout_secs": 900,
    "judge_timeout_secs": 300,
    "reuse_qa_verdict": true,
    "notify_inbox": true,
    "notify_on_delivered": false
  },
  "model_stack": {
    "pins": { "cursor-high": "<model-id>" },
    "slots": {
      "custom-fast": { "cli": "omp", "tier": "low", "family": "deepseek" }
    },
    "tiers": { "mid": ["cursor-mid", "grok", "agy", "cursor-sonnet"] },
    "catalog_ttl_secs": 21600
  },
  "executors": {
    "omp": {
      "enabled": true,
      "custom_models": [{ "model_id": "openrouter/deepseek/deepseek-v4", "family": "deepseek" }]
    }
  },
  "ui_verify": {
    "mode": "auto",
    "review_mode": "auto",
    "max_duration_secs": 20,
    "block_on": "p0"
  },
  "research": {
    "default_dir": "docs/research",
    "inject_directive": true,
    "inject_context": true,
    "max_context_topics": 8,
    "max_context_chars": 1600,
    "auto_index_on_closeout": true,
    "privacy_check": "block",
    "preserve_race_losers": true
  },
  "compute_pool": {
    "enabled": false,
    "mode": "off",
    "hosts": [],
    "exclude_hosts": [],
    "max_slots": {},
    "host_wsl_distros": {},
    "verify_host": "",
    "ui_host": "auto",
    "min_free_mem_mb": 1024,
    "min_free_disk_mb": 5120,
    "fallback_local": true,
    "verify_cache_enabled": true,
    "verify_cache_ttl_secs": 86400,
    "remote_timeout_secs": 600,
    "circuit_cooldown_secs": 300,
    "shard_verify": true
  }
}
```

The worker view reader accepts `worker_view` as an alias for `default_view`. `hflow config set-view` and the Config Center save `default_view`, which takes precedence if both keys are present.

> **Legacy compatibility**: Top-level `cursor_models` and `cursor_unified_models` maps are still honored as fallbacks when no `model_stack.pins` entry is set; prefer `model_stack.pins` or `hflow config` for new configurations. Note that `build.py --install` writes `source_repo` automatically (including for CLI-only installs).

</details>

<details>
<summary><strong>Decompose DAG task-board example</strong></summary>

```json
{
  "repoPath": "/tmp/hflow-demo",
  "title": "Billing service",
  "description": "Implement the billing service against frozen contract stubs.",
  "verifyCommand": "python3 -m unittest discover -s tests",
  "isolation": "worktree",
  "subtasks": [
    {
      "id": "contracts",
      "title": "Freeze interfaces",
      "allowed_paths": ["src/billing/contracts.py"],
      "required_checks": ["python3 -m unittest tests.test_contracts"]
    },
    {
      "id": "invoices",
      "title": "Invoice engine",
      "depends_on": ["contracts"],
      "allowed_paths": ["src/billing/invoices.py", "tests/test_invoices.py"],
      "runner_hint": "cursor-mid",
      "priority": 10
    }
  ]
}
```

</details>

<details>
<summary><strong>Repository layout &amp; Makefile targets</strong></summary>

```text
src/hflow/                # 41 pure-stdlib modules bundled into ~/.local/bin/hflow
  __init__.py             package entry & version metadata
  contracts.py            frozen v3 dataclasses, exit codes, GraphSnapshot v1, user config
  executor_manifest.py    six CLI manifests & validated local overrides
  adapt_observer.py       passive in-flight model, CLI drift & error detection
  workspace_hydration.py  CoW hydration of ignored dependencies & build artifacts
  model_stack.py          adaptive model discovery, ranking, pinning & catalog cache
  adapt_hooks.py          post-task/run adaptation, events & CLI health updates
  repo_rules.py           private per-repo rules engine (5 lifecycle stages)
  research.py             project-scoped research persistence, 7-level root resolution, INDEX.md, promotion & salvage
  v1_driver.py            Herdr terminal launcher, wait guard & v1 batch compatibility
  ledger.py               SQLite WAL store (20 tables), telemetry & redacted incident ledger
  comms.py                L1 event comms: briefings, mentions, cursor/quorum wait
  memory.py               L2 shared memory: DAG board, claims, Next, manifests, verdicts
  resources.py            L3 compute: runner probes, failure-domain backoff, verify
  shadow_sandbox.py       isolated CLI homes, macOS write guard & probe evidence
  fleet.py                SSH + tmux fleet, Windows/WSL2 auto-detection & optional Git branch hub
  sre_bridge.py           best-effort SRE alert webhook reporter (compute-pool events -> AegisFleet)
  compute_pool.py         remote compute pool, WSL2/SSH offload, test sharding & fail-first rerun
  qa_closeout.py          verification-first QA loop & plan-first git closeout
  desktop_e2e.py          shared desktop E2E capture substrate (logs, report server, display tracking, report extraction)
  skydive_driver.py       local macOS OpenAI Skydive desktop E2E + log correlation
  koto_driver.py          quota-free local loopback Koto desktop E2E driver + fail-closed confirmations
  ui_review.py            isolated read-only multimodal video review
  ui_verify.py            UI / workflow capture, Stage 0 preflight & media gate
  delivery.py             Release Judge, deterministic guardrails & delivery lifecycle
  prune.py                plan-first cleanup for UI media, scratch, temp dirs, orphan live & finished Herdr terminals (hc rm)
  worktree_gc.py          coordinator liveness, safe git worktree/branch GC, dead-run reconciliation, v3 stop, and SIGKILL watchdog
  agy_discovery.py        local Herdr agy terminal discovery, conversation UUID detection & reload planning
  agy_switch.py           official agy OAuth switch & concurrent graceful Herdr terminal reload
  graph.py                read-only GraphSnapshot v1 projector & automatic Pipe lineage
  viz_auto.py             atomic viz publisher & background Herdr tab opener
  viz_tui.py              Unicode / ASCII / Mermaid renderer & interactive TUI observer
  config_ui.py            loopback visual Config Center
  viz_web.py              loopback HTTP + SSE web UI, video playback & offline export
  formations.py           race, relay, pair, decompose, audit (+ solo / auto)
  executor.py             Herdr, headless & remote SSH + tmux worker execution
  selftest.py             L0–L3 staircase, privacy redactor & local evolution engine
  retro.py                one-click postmortem, log archival & isolated self-repair
  evolve_loop.py          post-run review queue & human-gated progressive evolution
  notify_sound.py         cross-platform cow-mooing completion sound
  cli.py                  unified CLI & HFLOW_WORKER=1 airlock
mods/hflow-graph/         Herdr Desktop GPUI Mod (gpui-kit JS Bézier DAG)
mods/hflow-workers/       Herdr Desktop GPUI Overlay Mod (live worker list & terminal grid)
skill/SKILL.md            coordinator playbook (formations, multi-wave & UI-verify loops)
rules/AGENTS.md           auto-routing rules for coordinators and workers
formal/                   bounded sTLA+ specs (4 specs, 27 mutations, manifest.json) & views/*.view.mjs
.agents/skills/verify-herdr-flow-formal/SKILL.md  repo-local formal verification skill (not installed by build.py)
scripts/                  build.py (bundler), check.py (staircase runner), formal_check.py (sTLA+ runner), install.sh
tests/                    stdlib unittest suite + strictly redacted incident fixtures
Makefile                  test-l0 · test-l1 · test · test-l2 · test-formal · build · install · release · ci
```

| Make target | Command |
| :--- | :--- |
| `make test-l0` | `python3 scripts/check.py --tier l0` |
| `make test-l1` | `python3 scripts/check.py --tier l1 --jobs 4` |
| `make test` | `python3 scripts/check.py --tier all --jobs 4` |
| `make test-l2` | `PYTHONPATH=src python3 -m hflow.cli selftest --tier l2` |
| `make test-formal` | `python3 scripts/formal_check.py --require-stla` |
| `make build` | `python3 scripts/build.py --verify` |
| `make install` | `python3 scripts/build.py --install --verify` |
| `make ci` | `python3 scripts/check.py --tier all --jobs 4 --build-verify` |
| `make release` | `ci` + `python3 scripts/build.py --install --verify --sync-nodes` |

> Need CLI-only install without syncing Skill/Rules, Mod, or fleet nodes? Run `python3 scripts/build.py --install --verify --no-install-mod --no-sync-rules --no-sync-nodes` (still records `source_repo` in `$HFLOW_HOME/config.json`).

</details>

## Design principles

- **Evidence over vibes.** Hard checks run before opinions; verdicts bind to a frozen `subject_sha`; terminal readiness only tracks progress.
- **Heterogeneity is a feature.** Candidates and auditors come from different model families by default so one vendor's blind spot does not ship as your bug.
- **Strategy stays outside the CLI.** Five atomic formations compose into any multi-wave program without a brittle pipeline DSL to outgrow.
- **Least privilege for workers.** The CLI airlock is an explicit 8-command allowlist enforced before argument parsing for control-plane commands and 5 blocked data-plane subcommands.
- **Plan-first landing.** Run-scoped closeout and `hflow deliver` default to `manual`. Explicit `--apply` lands a closeout plan. Opt-in autonomous delivery uses a Release Judge (default 300-second timeout, one invalid-`--model` retry, heterogeneous failover on invocation errors only, parallel dual review, and no leftover `judging` rows) governed by deterministic gates and escalates unresolved decisions to a human.
- **Privacy by construction.** Hosts, model pins, and private repo rules stay in `$HFLOW_HOME`; the L0 suite scans the entire repository for leaks.

## License

[MIT](LICENSE)
