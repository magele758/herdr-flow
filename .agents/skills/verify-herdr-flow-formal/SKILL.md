---
name: verify-herdr-flow-formal
description: "Run and maintain Herdr Flow's bounded sTLA+ formal verification suite whenever making or reviewing changes to src/hflow/delivery.py, src/hflow/formations.py, src/hflow/memory.py, src/hflow/ledger.py, src/hflow/worktree_gc.py, src/hflow/prune.py, src/hflow/compute_pool.py, or src/hflow/resources.py, or when editing specs, configs, or views under formal/."
---

# Verify Herdr Flow Formal Specifications

Bounded sTLA+ (`stla`) verification suite guarding `herdr-flow`'s highest-risk concurrent state machines: release delivery guardrails, DAG scheduling & speculative repair, worktree/watchdog GC & prune safety, and compute-pool leases & sequential verification.

- **Model sync baseline (`sync_commit`)**: `30473418fea44dfd02b17c93d3723329b3e00dd6` (tracked declaratively in `formal/manifest.json`).
- **Scope**: Repo-local verification skill; models are finite, code-faithful abstractions checked exhaustively by TLC (`< 2s` per baseline spec).

---

## 1. One-Command Check

Run the full formal gate (recommended before handoff or review):

```sh
python3 scripts/formal_check.py --require-stla --json
```

Equivalent `make` target:

```sh
make test-formal
```

Targeted and fast-iteration commands:

```sh
# List registered spec IDs, covered files, and sync_commit
python3 scripts/formal_check.py --list

# Check a single spec (baseline + its negative mutation controls)
# Spec IDs: delivery-guardrails | dag-speculative-pipeline | worktree-gc-safety | compute-pool-lease
python3 scripts/formal_check.py --spec <id> --require-stla

# Quick SANY + baseline TLC check only (skip negative mutations)
python3 scripts/formal_check.py --skip-mutations --require-stla
```

### What the Harness Runs

- **4 SANY checks** — parse and semantic validation of all 4 `.tla` modules.
- **6 baseline TLC configurations** — `DeliveryGuardrails`, `WorktreeGcSafety`, `ComputePoolLease`, plus `DagSpeculativePipeline` in three modes (`worktree+quality_gated`, `worktree+best_of_all`, and `shared`).
- **27 negative mutation controls (`4 + 6 + 9 + 8`)** — each injects a controlled bug via a temporary `.cfg` override and fails the gate unless TLC exits with the expected violation code (`12` or `13`) and names the exact broken invariant or property.
- **Clean working tree & determinism** — every TLC run uses a temporary `-metadir` directory and `-workers 1 -noGenerateSpecTE` (never `-continue`), leaving zero `states/` or `*_TTrace_*` files in the repo.

### Exit-Code Reference

| Exit Code | Meaning |
| --- | --- |
| `0` | Passed (or `status="skipped_no_stla"` when `stla` is absent and `--require-stla` was not passed) |
| `11` | TLC deadlock detected |
| `12` | TLC safety `INVARIANT` violated |
| `13` | TLC liveness temporal `PROPERTY` violated |
| `150` | TLA+ parse or semantic error |
| `151` | `.cfg` configuration error or missing config |

> Without `--require-stla`, a host without `stla` installed exits `0` with `status="skipped_no_stla"` so Python-only CI stays green. Always pass `--require-stla` when verifying locally or in formal-enabled CI.

A manifest with no specs fails with `status="invalid_manifest"` and a nonzero exit code regardless of tool availability or `--require-stla`.

---

## 2. Plain-Language Property & Harm Table

You do not need to read TLA+ to understand what each specification proves. Each check below is paired with deliberate negative mutations that prove the check actually fires when a guardrail is broken.

### `DeliveryGuardrails` — Release Judge, QA Reuse, PR Auto-Merge & Stale Reaping (`4` mutations)

| Property (Type) | Promise (Plain Language) | Harm if Violated | Negative Mutations Proving the Check |
| --- | --- | --- | --- |
| `ReleaseDecision` (Safety) | Fresh Release Judge decisions honor `abort` above everything; ship only when all judge slots finish with `ship`, meet the confidence floor, and pass deterministic guardrails (no failed required/safety gates, unrelated dirty conflicts, forbidden diffs/commands, or destructive actions); and escalate incomplete or split ballots to `ask_human`. | Unreviewed, low-confidence, disputed, or destructive changes ship automatically without human review. | `primary_only` — adopts the primary judge's first vote and bypasses `Guarded`, shipping even when a second judge voted `abort` or a guardrail failed. |
| `QaEvidence` (Safety) | Reusing a prior QA verdict to skip fresh release judging requires valid QA evidence plus a clean final re-read with no drift, and still applies diff/command guardrails (`clear` to ship, `destructive` to abort, forbidden diff/command to `ask_human`). | Stale QA approval ships code that drifted after QA ran, or skips destructive-command checks. | `no_recheck` — treats post-check `drift` as reusable QA evidence. |
| `PrEvidence` (Safety) | PR auto-merge accepts a PR only on valid evidence: direct merge requires an open PR, non-conflicting HEAD, passing checks, clean/unstable merge state, no pending checks, elapsed CI registration grace window, and unexpired deadline; observed `MERGED` requires non-conflicting HEAD; `blocked_auto` and `no_workflow_auto` are accepted only when no post-merge ship/verify step requires waiting for actual merge. | PRs auto-merge before GitHub Actions checks even register, merge the wrong commit, or report `delivered` while a post-merge ship step still needed the merge to finish. | `early_merge` — drops the CI registration grace-window wait before direct merge. |
| `DeliveryProgress` (Liveness) | Every delivery call eventually reaches a terminal return state — including reaping overdue orphan `judging` rows, exhausting backup judges, and timing out stalled CI. | Deliveries hang indefinitely in `judging` or `pr_waiting`, blocking future runs and operator workflows. | `disable_reap` — leaves overdue orphan `judging` records stalled with no transition to `failed`. |

### `DagSpeculativePipeline` — Worktree Streaming DAG, Shared Claims & Speculative Repair (`6` mutations across `3` baseline modes)

| Property (Type) | Promise (Plain Language) | Harm if Violated | Negative Mutations Proving the Check |
| --- | --- | --- | --- |
| `StartRespectsDeps`, `WorktreeSeesMergedDeps`, `AcceptedWasMerged` (Safety) | Dependent shards start only after all upstream dependencies are `accepted` and, in `worktree` mode, merged into the integration branch. A worktree shard must be integrated before it is accepted. | Downstream workers build on unmerged or missing upstream code. | `unlock_on_ready` (breaks `StartRespectsDeps` by starting dependents before merge completes), `skip_merge` (breaks `AcceptedWasMerged` by accepting a worktree shard without merging). |
| `MergeSerialized`, `MergeTargetMatches` (Safety) | An active merge target exists exactly when `pc = "merge"` and its status stays `ready` while active. In worktree mode, the shards whose merges began are exactly the merged shards plus the active target, if any. | A merge finishes for a different shard or concurrent merges corrupt the integration worktree. | `wrong_merge_finish` (breaks `MergeTargetMatches` with TLC exit `12` by finishing the active merge for a different ready shard). |
| `SharedClaimsDisjoint` (Safety) | In `shared` isolation mode, two concurrently running workers never hold overlapping write claims on the shared directory. | Parallel workers overwrite each other's files in the same workspace. | `no_claim_check` — disables write-claim overlap checks in `shared` mode, letting overlapping shards run together. |
| `EarlyWinCancels` (Safety) | Whenever a repair winner exists, `cancelled` contains every losing candidate, including siblings that were live or already finished. The winner stays outside `cancelled` and `repairLive` is empty. | A losing repair escapes cancellation or the winning repair is cancelled. | `drop_sibling_cancel` (breaks `EarlyWinCancels` with TLC exit `12` by selecting a winner without recording sibling cancellations). |
| `RepairFamiliesDistinct`, `WinnerPassedMinScore`, `QuotaBound` (Safety) | Speculative repair candidates come from distinct model families. Every winning repair passed verification, cross-family audit, and the `0.70` score floor (except absent `None` scores modeled as `0` — see Known Findings). Quota failovers stay bounded and preserve pinned repair runners. | Self-audited or low-quality patches merge, or quota exhaustion loops indefinitely and collapses model diversity. | `drop_min_score` (breaks `WinnerPassedMinScore` by allowing a score of `65 < 70` to win). |
| `EventuallySettled` (Liveness) | Every DAG execution finishes with zero live workers or repairs and every task settled in `accepted`, `failed`, or `blocked`. (Optional `StreamingUnlockD` also models worktree streaming unlock of `D` while sibling `B` still runs.) | Decompose runs deadlock with tasks permanently stuck in `queued`, `running`, or live repair groups. | Covered jointly by baseline liveness across `worktree+quality_gated`, `worktree+best_of_all`, and `shared`. |

### `WorktreeGcSafety` — Coordinator Lock, Watchdog EOF, Worktree GC & Prune (`9` mutations)

| Property (Type) | Promise (Plain Language) | Harm if Violated | Negative Mutations Proving the Check |
| --- | --- | --- | --- |
| `LockSafe` (Safety) | Reconciliation and watchdog cancellation only mutate run state while holding the exclusive coordinator lock for their own role (`gc` or `watch`). | Cleanup races with a live coordinator and cancels an active run mid-execution. | `steal` — lets the watchdog enter the locked cancellation section while the coordinator still holds the lock. |
| `CancelSafe` (Safety) | Dead-run reconciliation cancels only `running`/`paused` runs proven `dead` under `--apply` (never guessing on `unknown` liveness or stale pre-lock status); watchdog cancels only on pipe `EOF` for non-`completed` runs. | Live runs or runs that just moved to `awaiting_closeout` are falsely killed when liveness is uncertain. | `guess` (cancels when liveness is `unknown`); `staleStatus` (cancels after lock re-read shows `awaiting_closeout`). |
| `CallerSafe` (Safety) | Closing worker terminals during reconciliation or watchdog cleanup only targets confirmed local worker terminals — never the caller's own terminal, remote terminals, or foreign terminals. | Running `hflow prune` or reconciliation kills the user's active terminal or unrelated sessions. | `caller` — includes the calling terminal in the close set. |
| `Protected` (Safety) | Active runs (`running`/`paused` when not dead), fresh `awaiting_closeout` runs, and unsafe/overlapping/invalid/close-failed paths never lose their worktree, branch, or media. | Cleanup deletes an in-use worktree, the main repository checkout, or media belonging to an active run. | `active` — bypasses the `Shield` active/awaiting guard during Git cleanup planning. |
| `Preserve` (Safety) | Worktrees and branches with unmerged unique commits or dirty files are never removed unless explicitly requested via `stop` with discard, and Git safety is re-verified right before removing the worktree and again before deleting the branch ref. | Unmerged commits or dirty edits are permanently destroyed due to changes between planning and deletion. | `noReplan` (skips the Git safety recheck before removing the worktree); `noRefCheck` (skips the history recheck before deleting the branch ref). |
| `KeepEvidence`, `Preview` (Safety) | Prune never deletes protected verdict or delivery records (overdue `judging` records are only transitioned to `failed` under `--apply`); dry-run preview (`--apply` omitted) causes zero cancellations, terminal closes, deletions, or status changes. | Audit evidence disappears, delivery history is lost, or a dry-run preview unexpectedly mutates state. | `purge` (breaks `KeepEvidence` by deleting verdict and delivery records with media). |
| `Released`, `Reconciled` (Liveness) | Every cleanup/watchdog flow completes and releases its lock; any locked dead `running`/`paused` run is eventually reconciled. | Leaked coordinator locks permanently block future GC and run management. | `leak` (breaks `Released` by holding the cleanup lock forever in `release`). |

### `ComputePoolLease` — Warm-Slot Mutex, Circuit Breaker & Sequential Verification (`8` mutations)

| Property (Type) | Promise (Plain Language) | Harm if Violated | Negative Mutations Proving the Check |
| --- | --- | --- | --- |
| `Mutex` (Safety) | Two concurrent jobs never hold a lease on the same compute-pool slot at the same time. | Concurrent remote verifications corrupt each other's workspace, build outputs, and test results. | `double` — ignores active leases and double-allocates a warm slot to two jobs. |
| `Breaker` (Safety) | No new lease is granted while a host's circuit breaker is `OPEN`; only `remote_env_error` trips the breaker `OPEN` (never normal test failures); cooldown moves `OPEN` to `HALF_OPEN`; a passing trial returns `HALF_OPEN` to `CLOSED`. | Jobs hammer an unhealthy host during cooldown, or normal failing tests falsely quarantine a healthy compute node. | `ignoreOpen` (grants leases while `OPEN`); `tripCode` (trips the breaker `OPEN` on `verify_fail`). |
| `NoMislabel` (Safety) | Deterministic code failures (`exit1`, target failures with environment-looking text) are classified as `verify_fail`, never `remote_env_error`. | Real code regressions trigger silent host failover or get dismissed as infrastructure flakiness. | `mislabel` — classifies ordinary `exit1` as `remote_env_error`. |
| `Prefix`, `FailStop`, `FullPass` (Safety) | Multi-command verification runs sequentially on one host/slot, stops immediately on the first non-pass outcome (preserving that hard failure as the returned answer), never resumes mid-sequence on a clean host after failover, and returns `pass` only when every command passed (or a single-command cache hit occurred). | Later checks run after an earlier failure, retries skip build prerequisites on a new host, or partial sequences report `pass`. | `continue` (breaks `FailStop` by continuing after `verify_fail`); `resume` (breaks `Prefix` by resuming at step 2 on a fresh host without re-running step 1). |
| `CacheIsolation` (Safety) | Multi-command verification sequences (`n > 1`) never read from or write to the single-command verify cache, and only a full `pass` is ever stored in the cache. | Multi-step checks skip prerequisite steps via stale cache hits, or failed/partial runs poison the cache. | `cacheRead` (permits cache hits for `n > 1`); `cacheWrite` (caches intermediate passing steps before sequence completion). |
| `Settled` (Liveness) | Every verification dispatch request eventually terminates and returns a final result (`done`). | Remote retry or fallback logic loops indefinitely instead of returning a verdict. | Covered by baseline temporal verification across all dispatch projections (`n = 1..3`, `fallback \in BOOLEAN`). |

---

## 3. Coverage Map & `sync_commit`

- **`sync_commit`**: `30473418fea44dfd02b17c93d3723329b3e00dd6` (recorded in `formal/manifest.json` and checked for symbol existence by `tests/test_formal_verification.py`).

| Spec (`formal/`) & View (`formal/views/`) | Covered Source Files & Verified Python Symbols | Model Bounds | Explicit Exclusions (Not Proved) |
| --- | --- | --- | --- |
| `delivery-guardrails`<br>`DeliveryGuardrails.tla`<br>`DeliveryGuardrails.cfg`<br>`views/DeliveryGuardrails.view.mjs` | `src/hflow/delivery.py`: `DeliveryEngine.deliver`, `DeliveryEngine._try_reuse_qa_verdict`, `DeliveryEngine._run_pr_auto_merge_wait`, `run_release_judge`, `enforce_delivery_guardrails`, `hard_gate_blockers`, `select_judge_candidates`<br>`src/hflow/ledger.py`: `Ledger.upsert_delivery`, `Ledger.reap_stale_deliveries`, `Ledger.list_verdicts` | 1 delivery ID; 19 `JudgeProfiles` (up to 2 primary + 2 backup slots); 9 `Guards` + `preflight_failed`; 14 `QaCases`; 7 `OrphanRows` + 1 post-reap `late_judge`; 16 PR/CI `Observations`; `expect \in {0, 2}`, `Grace = 2`, `Deadline = 3`, `needMerge \in BOOLEAN`. | Git object/commit mechanics; full runner-pool ranking and JSON parsing; regex/command matching internals; GitHub server-side branch protection and eventual remote auto-merge execution; PR target base-branch validation; multi-actor exactly-once delivery; non-GitHub fallback substeps. |
| `dag-speculative-pipeline`<br>`DagSpeculativePipeline.tla`<br>`DagSpeculativePipeline.cfg`<br>`views/DagSpeculativePipeline.view.mjs` | `src/hflow/formations.py`: `FormationOrchestrator._run_decompose`<br>`src/hflow/memory.py`: `SharedMemory.runnable_tasks`, `SharedMemory.claim_write_scope`, `validate_board_dag`, `paths_overlap`<br>`src/hflow/ledger.py`: `Ledger.acquire_claim`, `_claim_paths_overlap`<br>`src/hflow/resources.py`: `rank_failover_candidates` | 4 tasks (`A, B, C, D`: `C -> {A, B}`, `D -> {A}`); integer `Scope` (`A=B=C=1`, `D=3`, `0` = whole repo); 3 runners (`codex`, `claude`, `agy`, 3 families, 3 buckets); `MaxConcurrent = 2`, `RepairK = 2`, `FailTask = "B"`, `EarlyWin = 85`, `MinScore = 70`, `ScoreChoices = {0, 78, 90}` (`0` = absent score), at most 1 global quota event and `MaxFailovers = 1`. | Git merge conflict content and commit SHAs; glob/`*`/`**` pattern NFA matching; remote compute hosts; worktree GC/hydration; straggler hedging; `skip_audit` repair mode; float clamping edge cases; `pair`/`race`/`audit`/integrator/QA-closeout flows. |
| `worktree-gc-safety`<br>`WorktreeGcSafety.tla`<br>`WorktreeGcSafety.cfg`<br>`views/WorktreeGcSafety.view.mjs` | `src/hflow/worktree_gc.py`: `acquire_coordinator_lock`, `release_coordinator_lock`, `coordinator_liveness`, `reconcile_dead_runs`, `run_watchdog_loop`, `plan_run_git_gc`, `apply_run_git_gc`, `plan_stop_run`, `execute_stop_run`<br>`src/hflow/prune.py`: `plan_prune`, `run_prune`, `_reconcile_dead_coordinator_runs`, `_plan_inactive_git_gc`, `_apply_git_gc`, `_collect_stale_deliveries`<br>`src/hflow/formations.py`: `FormationOrchestrator._start_watchdog`<br>`src/hflow/ledger.py`: `Ledger.cancel_run`, `Ledger.reap_stale_deliveries` | 1 cleanup call and 1 run across 4 entry projections (`reconcile`, `watch`, `prune`, `stop`); 7 `Evidence` subsets; 4 run statuses (`running`, `paused`, `awaiting_closeout`, `completed`); `age \in {900, 901}`; 4 Git `History` values (`merged`, `unique`, `unknown`, `dirty`); 4 path states; 3 delivery states; 4 terminal classes (`worker`, `caller`, `remote`, `foreign`). | Real Git object graphs and symlink swaps; platforms lacking `flock`; live UI PID lock traversal; concurrent SQLite transactions; multi-run lock contention; stale active-run snapshot re-activation races during `prune`; raw-vs-bare caller-terminal ID mismatch in `prune`. |
| `compute-pool-lease`<br>`ComputePoolLease.tla`<br>`ComputePoolLease.cfg`<br>`views/ComputePoolLease.view.mjs` | `src/hflow/compute_pool.py`: `ComputePool._reserve`, `ComputePool._release`, `ComputePool._trip_locked`, `ComputePool._mark_recovered_locked`, `ComputePool._result`, `ComputePool.run_command`, `ComputePool.run_command_sequence`<br>`src/hflow/resources.py`: `ResourceManager.run_verification`, `ResourceManager.run_verification_sequence` | Two projections: shared slot pool (`Jobs = {1, 2}`, `Slots = {1, 2}`, initial warm `{2}`, 3 breaker states `CLOSED`/`OPEN`/`HALF_OPEN`) and single verification dispatch (`n \in 1..3`, 2 remote hosts + optional local fallback `host = 3`, `fallback \in BOOLEAN`, 7 remote / 4 local raw outcomes). | Cross-host scheduling fairness; `flock` degradation on unsupported filesystems; remote orphan processes; log I/O persistence errors; cache key collisions and dirty-tree detection; sharded test discovery; ambiguous exit-127 / quoted-disk heuristics; late-abort `finally` races. |

---

## 4. Reading Counterexamples & Visualizing State Diagrams

When a baseline invariant or property fails (exit `12` or `13`), inspect:
1. The violated invariant/property name in the JSON or stderr report from `scripts/formal_check.py`.
2. The sequence of states from `Init` to the violating state (or lasso cycle for liveness violations), checking which action transition broke the promise.
3. For a plain-English visual state diagram or human-readable counterexample walkthrough, invoke `/statechart` and pair each specification with its repo view module:
   - `formal/views/DeliveryGuardrails.view.mjs`
   - `formal/views/DagSpeculativePipeline.view.mjs`
   - `formal/views/WorktreeGcSafety.view.mjs`
   - `formal/views/ComputePoolLease.view.mjs`

Each view module translates raw TLA+ state records and actions into plain-English phases and transitions so reviewers can inspect state flows and counterexamples without reading TLA+ syntax.

---

## 5. Workflow When Changing Covered Code & Drift Maintenance

1. **Check coverage first**: Look up every modified file in the Coverage Map above (or run `python3 scripts/formal_check.py --list`).
2. **Update models only for intentional contract changes**:
   - If your change preserves the existing state-machine contract, keep the spec intact and verify your code against it.
   - If your change intentionally modifies a transition, guardrail, threshold, or failure mode, update the corresponding `formal/*.tla`, `formal/*.cfg`, `formal/views/*.view.mjs`, and `formal/manifest.json` together with the code — and add a negative mutation control for every new invariant or temporal property.
3. **Run the verification gate**:
   - Iterate quickly with `python3 scripts/formal_check.py --spec <id> --require-stla`.
   - Before handoff, run the full gate: `python3 scripts/formal_check.py --require-stla --json` (or `make test-formal`) and L0 tests (`python3 scripts/check.py --tier l0`).
4. **Never fake a green check**:
   - **NEVER weaken an invariant, relax a guardrail predicate, or delete a negative mutation just to silence a TLC failure.**
   - Either fix the code bug (or fix a genuine modeling error where the spec contradicted the real code), or — if a pre-existing source defect is intentionally deferred outside your PR's scope — keep the finding documented honestly in Known Findings and `formal/manifest.json`.
5. **Re-syncing after drift**:
   - If earlier commits modified covered `src/hflow/` files without running this skill (or `tests/test_formal_verification.py` reports missing symbols or drift from `sync_commit`), run `/maintain-formal-verification-skill` to diff covered files since `sync_commit`, update the specs, views, `formal/manifest.json` (`covered_files`, `sync_commit`), and this skill.

---

## 6. Honest Known Findings (Real Source-Code Counterexamples)

The following real codebase edge cases were observed against `src/hflow/` at `sync_commit` `30473418fea44dfd02b17c93d3723329b3e00dd6`. They are documented transparently here rather than hidden by weakening invariants, and should be tracked as separate, intentional bug fixes (updating both code and specs when fixed).

### `DeliveryGuardrails` (10 findings: `DG-01`–`DG-10`)

1. **`DG-01` — Late judge overwrites reaped `failed` delivery**: When a second caller uses a shorter `judge_timeout` and reaps an overdue `judging` record to `failed`, the still-running earlier judge can later `upsert` `judged`/`delivered` using its stale object and overwrite both status and reap log.
2. **`DG-02` — `--plan --resume` regresses `delivered` to `pending`**: Passing both `--plan` and `--resume <id>` for an already-`delivered` record bypasses the delivered shortcut (`not plan_only`) and persists `pending` at the end of dry-run planning.
3. **`DG-03` — Resumed `judged/ship` applies old verdict to newer worktree `HEAD`**: When a persisted `judged/ship` record resumes after the worktree `HEAD` advanced past `subject_sha`, `same_judged_sha` compares metadata without verifying current `HEAD` still equals `subject_sha`, committing/pinning the newer `HEAD` under the old verdict.
4. **`DG-04` — QA final re-read TOCTOU before commit staging**: An untracked file created after `_try_reuse_qa_verdict`'s final clean-tree re-read and before `local_commit` gets staged and committed while the QA reuse record still references the prior clean `HEAD`.
5. **`DG-05` — `safe_selective` drops allowlist on `local_merge` and `push_branch` *(resolved on this branch)***: At `sync_commit`, both targets passed `allowed_paths=None` to closeout; `DeliveryEngine` now forwards `allowed_paths` on both `local_merge` and `push_branch` (`tests/test_delivery.py`).
6. **`DG-06` — Fresh Release Judge can ship when a required gate has missing evidence**: Unlike QA reuse, fresh judge preflight and post-judge guardrails check observed gate failures rather than asserting that every required gate has recorded evidence.
7. **`DG-07` — Dual-judge heterogeneity fallback, abort downgrade, and risk-source mismatch**: In `strict` mode, if only same-family runners remain, initial selection falls back to same-family; if one slot votes `abort` and the sibling errors with no backup, the synthesized outcome downgrades to `ask_human` instead of preserving `abort`; and QA reuse vs. fresh judging read risk tier from different sources (QA verdict risk vs. spec risk).
8. **`DG-08` — Existing PR lookup ignores target base branch**: Lookup queries by `head` and `state` only, so auto-merge can pick an open PR targeting a different base branch while reporting the requested base.
9. **`DG-09` — Observed `MERGED` with empty `headRefOid` + post-steps run in feature worktree**: When GitHub reports `MERGED` with an empty `headRefOid`, HEAD-mismatch checking is skipped and post-merge `ship`/`post_verify` steps proceed — and execute with `cwd=work` (the feature worktree) rather than the merged target tree.
10. **`DG-10` — Read-only judge fallback launches writable CLI in work dir**: If `ResourceManager` raises a `read-only` capability `ValueError`, `_invoke_headless_cli` rebuilds the invocation with `readonly=False` directly in the delivery working directory.

### `DagSpeculativePipeline` (4 findings: `DSP-01`–`DSP-04`)

1. **`DSP-01` — Runtime `_claim_paths_overlap` ignores globs**: `_claim_paths_overlap` in `src/hflow/ledger.py` uses path-segment prefix matching instead of the glob-aware `paths_overlap` in `src/hflow/memory.py`, breaking defense-in-depth whenever a runtime claim uses glob syntax (`*`, `**`, `?`, `[...]`) or bypasses shared board creation.
2. **`DSP-02` — `score is None` bypasses the `0.70` minimum quality gate**: `_valid_score(None)` passes validation and the `< 0.70` rejection runs only when `score is not None`, allowing a passing repair without a numeric score to win in wait-all selection.
3. **`DSP-03` — `skip_audit` under `quality_gated` cancels live siblings immediately**: The `skip_audit` branch in repair selection precedes the live-sibling wait check, letting the first verify-passing candidate cancel still-running siblings immediately.
4. **`DSP-04` — Missing cross-family auditor skips audit and emits unregistered event**: When no cross-family auditor is available, audit is skipped without setting an error (allowing wait-all merge on verify pass), and the emitted `speculative.audit_skipped` event is absent from `contracts.EVENT_TYPES`.

### `WorktreeGcSafety` (3 findings: `WGC-01`–`WGC-03`)

1. **`WGC-01` — Watchdog pipe `EOF` can cancel `awaiting_closeout`**: Watchdog lock handling only exempts `completed`, so a coordinator exit after persisting `awaiting_closeout` and before writing `OK` on the pipe cancels `awaiting_closeout`. Reproducible directly on the baseline spec by adding `INVARIANT AwaitSurvivesEOF` to `formal/WorktreeGcSafety.cfg`.
2. **`WGC-02` — Stale active-run snapshot in `prune`**: If a new coordinator acquires a run lock between `plan_prune` and Git cleanup, dead-run reconciliation skips cancelling it without adding the run to `failed_terminal_runs`, allowing a clean merged re-activated checkout to be removed.
3. **`WGC-03` — `prune` caller-terminal check omits bare-ID exclusion**: `prune` compares the raw `HC_TERMINAL_ID` string only (e.g., `local/t7` does not exclude bare `t7`), unlike `worktree_gc._terminal_ids` which excludes both qualified and bare IDs.

### `ComputePoolLease` (2 findings: `CPL-01`–`CPL-02`)

1. **`CPL-01` — Ambiguous code failures misclassified as `remote_env_error`**: Exit code `127` even when test failure targets were extracted, or exit code `1` whose test output quotes disk-full text (`no space left on device`) without recognized targets, can be classified as `remote_env_error`, tripping the circuit breaker or retrying on another host.
2. **`CPL-02` — Late abort signal in `finally` overwrites earlier `verify_fail`**: In multi-command sequences, a stop signal observed in `ComputePool.run_command_sequence`'s `finally` block appends `aborted`, causing `ResourceManager.run_verification_sequence` to return `aborted` instead of the earlier observed `verify_fail`.
