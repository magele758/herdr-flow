---
schema_version: 1
topic_id: "2027-01-01-formal-stla-and-research-persistence"
title: "sTLA+ Formal Verification & Project-Scoped Research Persistence"
date: "2027-01-01"
status: "completed"
tags: ["formal-verification", "stla", "tlc", "research-persistence", "architecture", "herdr-flow"]
run_ids: ["run-df8d4d71a4be", "run-1800b3c7afb1", "run-77fcec8815bb"]
base_sha: "30473418fea44dfd02b17c93d3723329b3e00dd6"
formation: "decompose"
documents: ["01-formal-delivery-guardrails.md", "02-formal-dag-speculative-repair.md", "03-formal-gc-watchdog-and-compute.md", "04-formal-harness-ci-and-skill.md", "05-project-research-architecture.md", "06-skill-rules-readme-impact.md"]
summary: "Wave 1 multi-agent research synthesizing 4 executable sTLA+ formal verification models (with mutation proofs and real source-code findings) and a pure-stdlib project-scoped research persistence subsystem (src/hflow/research.py)."
---

# Summary: sTLA+ Formal Verification & Project-Scoped Research Persistence

## 1. Objectives

1. **sTLA+ Formal Verification for `herdr-flow`**: Leverage the installed `stla` toolchain (`sTLA+ 21.0.13 / TLC 2026.12.16`) to build code-faithful TLA+ models, mutation-proven safety/liveness checks, a zero-dependency runner, L0 test integration, and a project-local formal verification skill guarding `herdr-flow`'s highest-risk concurrent state machines.
2. **Project-Scoped Research Persistence**: Stop research and investigation documents from leaking into ephemeral coding-agent directories (`.claude/`, host `brain/scratch`, `/tmp`, `$HFLOW_HOME/runs/<id>/artifacts/`, deleted worktrees) by adding a first-class, Git-native project research subsystem (`src/hflow/research.py`, `hflow research`, Worker Airlock rules, automatic briefing directives, continuity context injection, and worktree/closeout/GC/prune safeguards).

## 2. Key Wave 1 Findings & Decisions

### Track A — sTLA+ Formal Verification (`formal/` + `scripts/formal_check.py`)

Four code-faithful, sub-2-second bounded TLA+ specifications cover `herdr-flow`'s core safety boundaries:

| Spec | Covered Code | Core Promises Verified | Negative Mutations |
| --- | --- | --- | --- |
| `formal/DeliveryGuardrails.tla` | `delivery.py`, `ledger.py` | Release Judge abort/consensus/confidence floor (`ReleaseDecision`), QA verdict reuse double-check (`QaEvidence`), PR auto-merge CI registration grace & HEAD pin (`PrEvidence`), stale judging reap liveness (`DeliveryProgress`) | 4 (`primary_only`, `no_recheck`, `early_merge`, `disable_reap`) |
| `formal/DagSpeculativePipeline.tla` | `formations.py`, `memory.py`, `ledger.py`, `resources.py` | DAG dependency ordering (`StartRespectsDeps`), serialized shard merges (`MergeSerialized`, `AcceptedWasMerged`, `WorktreeSeesMergedDeps`), shared write-claim disjointness (`SharedClaimsDisjoint`), cross-family repair (`RepairFamiliesDistinct`), early-win cancellation (`EarlyWinCancels`), quality floor (`WinnerPassedMinScore`), bounded quota failover (`QuotaBound`), termination (`EventuallySettled`) | 4 (`unlock_on_ready`, `no_claim_check`, `skip_merge`, `drop_min_score`) across `worktree` (`quality_gated`, `best_of_all`) & `shared` |
| `formal/WorktreeGcSafety.tla` | `worktree_gc.py`, `prune.py`, `formations.py`, `ledger.py` | Lock exclusivity (`LockSafe`), dead-run cancel guard (`CancelSafe`), caller terminal immunity (`CallerSafe`), active/awaiting_closeout protection (`Protected`), unmerged unique-commit preservation (`Preserve`), verdict/delivery protection (`KeepEvidence`), dry-run immutability (`Preview`), lock release & reconciliation (`Released`, `Reconciled`) | 9 (`guess`, `staleStatus`, `steal`, `leak`, `active`, `noReplan`, `noRefCheck`, `caller`, `purge`) |
| `formal/ComputePoolLease.tla` | `compute_pool.py`, `resources.py` | Warm-slot mutual exclusion (`Mutex`), circuit breaker transitions (`Breaker`), no code-failure mislabeling (`NoMislabel`), sequential multi-check fail-stop & prefix preservation (`Prefix`, `FailStop`, `FullPass`), verify-cache isolation (`CacheIsolation`), completion (`Settled`) | 8 (`double`, `ignoreOpen`, `tripCode`, `mislabel`, `continue`, `resume`, `cacheRead`, `cacheWrite`) |

#### Honest Real Codebase Findings Surfaced by Modeling (Not Hidden)
- **`delivery.py`**: Late-finishing judge can overwrite a reaped `failed` delivery record; `--plan --resume` on an already-`delivered` ID can regress status; `safe_selective` on `local_merge`/`push_branch` passes `allowed_paths=None`; existing PR lookup does not verify PR target base branch; resumed `judged/ship` does not re-check if worktree HEAD moved past `subject_sha`.
- **`formations.py` / `ledger.py`**: Runtime `ledger._claim_paths_overlap` uses path-prefix matching rather than glob-aware `memory.paths_overlap`; `score is None` bypasses the `0.70` minimum score check in wait-all selection; `speculative.audit_skipped` is not listed in `contracts.EVENT_TYPES`.
- **`worktree_gc.py` / `prune.py`**: Watchdog EOF after `awaiting_closeout` persistence (before pipe `OK`) can cancel `awaiting_closeout`; `prune` checks `HC_TERMINAL_ID` raw string whereas `worktree_gc` also excludes bare ID.
- **`compute_pool.py` / `resources.py`**: Exit code 127 with extracted test targets or quoted disk-full text can trigger `remote_env_error` classification; late abort signal can overwrite an earlier observed `verify_fail` in sequential check return.

Per `/create-formal-verification-skill`, these real findings remain transparently documented (not hidden by weakening invariants) and separated from product bug-fix PRs unless explicitly requested.

### Track B — Project-Scoped Research Persistence (`src/hflow/research.py`)

Diagnosed **16 concrete loss vectors** (`G1`–`G16`) and locked the pure-stdlib Wave 2 architecture:
- **New module**: `src/hflow/research.py` (`scripts/build.py:MODULES` `40 -> 41`, placed right after `repo_rules`, 0 new SQLite tables).
- **7-level research root resolver**: `--research-dir` > `ExecutionSpec.research` > `HFLOW_RESEARCH_DIR` > `.hflow/research.json` > `rule.json` > `$HFLOW_HOME/config.json` > `docs/research`, enforced with component-wise `O_NOFOLLOW` containment & symlink-escape guards.
- **Topic & index conventions**: `<research_dir>/<YYYY-MM-DD>-<slug>/` with pure-stdlib restricted-YAML frontmatter `SUMMARY.md` and deterministic sentinel-fenced `<research_dir>/INDEX.md`.
- **CLI & Split Worker Airlock**:
  - Top-level `hflow research {init,list,show,index,promote}` (`43 -> 44` top-level commands), plus `hflow config set-research` (`15 -> 16` config subcommands) and `--research-dir` on formation commands.
  - `research` joins `WORKER_DATA_PLANE_COMMANDS` (`7 -> 8`); `init`/`index`/`promote` join `WORKER_BLOCKED_SUBCOMMANDS` (exit `3`, hardened against flag-before-action bypass); `list`/`show` are strictly repo-pinned for `HFLOW_WORKER=1`.
- **Prompt & Continuity Hooks**: Automatic `[项目内研究文档沉淀规范]` directive across v3/audit/v1 workers + opt-out (`HFLOW_RESEARCH_CONTEXT=0`) bounded `[项目已有研究索引摘要]` injection in `FormationOrchestrator._prepare()`.
- **Lifecycle Safeguards**: Closeout/delivery auto-index + `research_summary` + glob `allowed_paths`, secondary/losing worktree salvage (`kind="research_salvage"`) before force-remove, `worktree_gc` `unpromoted_research` keep guard, and `prune` protection for `RESEARCH_ARTIFACT_KINDS` and `blocked` runs.

## 3. Document Inventory

1. [01-formal-delivery-guardrails.md](./01-formal-delivery-guardrails.md) — Delivery Engine & Release Judge TLA+ spec, mutations & source findings
2. [02-formal-dag-speculative-repair.md](./02-formal-dag-speculative-repair.md) — DAG Streaming Pipeline & Speculative Repair TLA+ spec, mutations & source findings
3. [03-formal-gc-watchdog-and-compute.md](./03-formal-gc-watchdog-and-compute.md) — Worktree GC/Watchdog & Compute Pool Lease TLA+ specs, mutations & source findings
4. [04-formal-harness-ci-and-skill.md](./04-formal-harness-ci-and-skill.md) — `stla` CLI contract, `scripts/formal_check.py`, L0 tests & project verify skill design
5. [05-project-research-architecture.md](./05-project-research-architecture.md) — 16 loss vectors & full `src/hflow/research.py` subsystem architecture
6. [06-skill-rules-readme-impact.md](./06-skill-rules-readme-impact.md) — Complete inventory, airlock, bundler & README/SKILL sync checklist
