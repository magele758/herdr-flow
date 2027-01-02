---
schema_version: 1
topic_id: "2027-01-01-formal-stla-and-research-persistence"
title: "Project-Scoped Research & Investigation Persistence Architecture"
date: "2027-01-01"
status: "active"
tags: ["architecture", "research-persistence", "security", "cli", "worker-airlock", "worktree-gc"]
run_ids: ["run-df8d4d71a4be"]
base_sha: "30473418fea44dfd02b17c93d3723329b3e00dd6"
formation: "decompose"
summary: "End-to-end diagnosis of research document loss across herdr-flow and pure-stdlib architecture for src/hflow/research.py, CLI, Worker Airlock, briefing injection, and worktree/closeout/prune integration."
---

# Project-Scoped Research & Investigation Persistence Architecture

> Audit baseline: `main` @ `30473418fea44dfd02b17c93d3723329b3e00dd6` (`hflow 3.0.0`, `SCHEMA_VERSION = 1`).
> Design constraints: Pure Python 3.10+ standard library (zero runtime dependencies), zero host coding-CLI mutations, backward-compatible with v2/v3 specs and existing SQLite `ledger.db` (no schema version bump), strict path containment and privacy hygiene.

---

## Executive Summary

When `herdr-flow` orchestrates multi-agent investigations, architecture designs, RFCs, or formal verification analyses, valuable Markdown reports, diagrams, and evidence routinely vanish or get stranded outside the project repository. Today, `herdr-flow` manages code diffs, run-local SQLite events, and ephemeral artifacts well, but lacks a first-class **project-scoped research persistence contract**. Consequently, coding agents fall back to host-private directories (`.claude/`, `~/.claude/plans/`, host `brain/scratch`, `$TMPDIR`), run-private `$HFLOW_HOME/runs/<id>/artifacts/` and `notes/`, or ephemeral `hf-*` / `hflow/*` worktrees that are silently force-removed on closeout, abort, or prune.

This document:
1. **Diagnoses 16 verified loss vectors** across `contracts.py`, `memory.py`, `formations.py`, `v1_driver.py`, `executor.py`, `cli.py`, `qa_closeout.py`, `delivery.py`, `repo_rules.py`, `prune.py`, `worktree_gc.py`, and `config_ui.py`.
2. **Specifies a clean, pure-stdlib subsystem** (`src/hflow/research.py`) covering:
   - Deterministic 7-level project research root resolution (default `docs/research/`) with component-wise `O_NOFOLLOW` symlink-escape and containment guards.
   - Standardized topic directory layout (`<research_dir>/<YYYY-MM-DD>-<slug>/`), pure-stdlib restricted-YAML frontmatter, `SUMMARY.md`, and idempotent sentinel-fenced `<research_dir>/INDEX.md`.
   - CLI `hflow research init|list|show|index|promote` with `--dry-run`, `--json`, privacy hygiene checks, and split Worker Airlock classification (`list`/`show` read-only data plane pinned to bound repo; `init`/`index`/`promote` Coordinator-only with `EXIT_FORBIDDEN = 3`).
   - Automatic worker prompt injection (`[项目内研究文档沉淀规范]`, mirroring `[禁止直发 Plannotator Inbox]`) plus opt-out (`HFLOW_RESEARCH_CONTEXT=0`) existing `INDEX.md` continuity context injection.
   - End-to-end worktree, closeout, delivery, `stop`, and `prune` integration so research documents created in worktrees or runs are never silently lost.

---

## 1. Comprehensive Gap Diagnosis (Codebase-Verified)

Every destination where coding-agent research documents currently leak or get destroyed is mapped below to exact symbols and line numbers on `main` @ `30473418`.

### 1.1 Loss Vector Summary Matrix

| ID | Destination / Trap | Root Cause in Codebase | Exact Mechanism of Loss / Stranding | Severity |
| --- | --- | --- | --- | --- |
| **G1** | Dead `design_doc_path` contract | `src/hflow/contracts.py:2223,2300` | `ExecutionSpec.design_doc_path` is deserialized from `designDocPath`/`design_doc_path` and never read anywhere else in `src/hflow/`. Neither `ExecutionSpec`, `BoardTask`, `Briefing`, `RulePack`, nor `config.json` has a research persistence policy. | High |
| **G2** | No worker prompt prohibition against agent-private dirs | `src/hflow/v1_driver.py:558-583,2924-2942`; `src/hflow/executor.py:1310-1326,2655-2672`; `src/hflow/formations.py:2095-2257` | Unlike `[禁止直发 Plannotator Inbox]` (`WORKER_INBOX_SUPPRESSION_HEADER`), no directive prohibits writing deliverables to `.claude/`, `~/.claude/plans/`, host `brain/scratch`, `.gemini/`, `.codex/`, or `/tmp`. Workers default to host-private plans/scratch or `hflow note add`. | Critical |
| **G3** | `.claude/` & `~/.claude/plans/` invisibility and gitignore drop | `src/hflow/memory.py:317`; `src/hflow/v1_driver.py:2092,2854-2856,3394,5505`; `src/hflow/executor.py:2986-3005`; `src/hflow/worktree_gc.py:424-436` | `v1_driver` pre-trusts paths in `~/.claude.json`, and Claude plan mode writes to `~/.claude/plans/` (outside Git and rejected by `publish_artifact`). Repo-local gitignored `.claude/` files are skipped by `freeze_git_snapshot` (`git add -A`), `cmd_merge`, and `sync_dirty_into_worktree`; `_is_unmodified_worktree` and `worktree_gc._plan_managed_worktree` omit `--ignored` and delete worktrees holding only gitignored docs. Unignored `.claude/` docs outside `allowed_paths` fail `run_closeout` (`qa_closeout.py:1497`). | Critical |
| **G4** | Host `brain/scratch` outside SharedMemory boundary | `src/hflow/memory.py:515-525,648-698` | `_artifact_source(path, workspace, run_dir)` raises `MemoryValidationError("Artifact path is outside the attempt workspace and run directory")` for any path outside `(attempt.work_dir, run_dir)`. Reports saved in host agent `brain/.../scratch/` cannot even be ingested via `hflow artifact add` and are invisible to Git/closeout. | High |
| **G5** | `--add-dir <batch_dir>` ephemeral `$TMPDIR` trap | `src/hflow/executor.py:1408,1439,3007-3025`; `src/hflow/v1_driver.py:2840`; `src/hflow/prune.py:57-65,1770-1928` | v3 `_spawn_herdr` allocates `batch_dir = tempfile.mkdtemp(prefix="hflow-")` under `$TMPDIR` and passes `--add-dir <batch_dir>` to `codex`/`claude`/`agy`/`cursor-agent`/`omp`. Any report a worker writes into that writable directory is immediately wiped by `executor._cleanup_temp_dirs()` (`shutil.rmtree`) when the worker exits, or after 24h by `prune.cleanup_orphaned_tmp()`. | Critical |
| **G6** | `$HFLOW_HOME/runs/<id>/artifacts` silo + filename flattening + zero promotion | `src/hflow/memory.py:665-698`; `src/hflow/ledger.py:1461-1482`; `src/hflow/qa_closeout.py:1349-1646`; `src/hflow/delivery.py:3054-3665` | `SharedMemory.publish_artifact()` copies files into machine-local `$HFLOW_HOME/runs/<id>/artifacts/<manifest_id>/<basename>` (flattening subdirs to `path.name`, rejecting dirs and symlinks). Workers are never prompted to call `hflow artifact add`. Neither `_merge_shard`, `run_closeout`, `CloseoutResult`, nor `DeliveryEngine.deliver` ever reads `ledger.list_manifests(run_id)` or copies research artifacts into the project repo. | Critical |
| **G7** | `prune._scan_media` wipes published research figures/videos | `src/hflow/prune.py:88,2327-2413` | `_scan_media()` scans `$HFLOW_HOME/runs/<id>/artifacts/<manifest_id>/` without checking `ArtifactEntry.kind` or distinguishing UI recordings from research deliverables. Any `.png`, `.jpg`, `.jpeg`, `.webp`, `.mp4`, or `.webm` figure published via `hflow artifact add` is permanently deleted after `max_age_days=7` or immediately when global media exceeds `max_total_mb=500`, leaving broken URIs in SQLite `manifests`. | High |
| **G8** | Lossy `notes/` & `logs/` truncation | `src/hflow/formations.py:5599-5646`; `src/hflow/executor.py:1645-1677`; `src/hflow/ledger.py:1417-1426` | `hflow note add` writes to machine-local `$HFLOW_HOME/runs/<id>/notes/`. `_build_dependency_handoff()` flattens whitespace, truncates each note to **280 chars**, and keeps only the **last 2** notes (plus max 8 artifact URIs). `_archive_worker_log()` retains only the last **400 terminal lines**, truncating long stdout research reports. | High |
| **G9** | Force-removal of secondary / non-winning worktrees | `src/hflow/cli.py:2559-2619`; `src/hflow/executor.py:2895-2897,2969-2984,3350-3369`; `src/hflow/formations.py:3949-3960,4736-4755,6162-6207` | On `closeout --apply`, `cli._build_run_cleanup_fn()` unconditionally executes `git worktree remove --force` + **`shutil.rmtree(parent)`** (`cli.py:2607-2611`) on every non-main attempt worktree (`race` losers, `relay` prior turns, superseded shards). `executor.cleanup()` force-removes all tracked worktrees; `_retire_repairs()` immediately force-removes speculative repair/hedge losers; `_closeout_workspace()` materializes a clean `hf-verified-*` worktree and leaves untracked QA/research files behind to be force-deleted. | Critical |
| **G10** | `.hflow/` excluded from commits, closeout, delivery & hydration | `src/hflow/qa_closeout.py:1485`; `src/hflow/delivery.py:288,303,1322,2408`; `src/hflow/workspace_hydration.py:34`; `src/hflow/formations.py:362,4818-4821` | Files under `.hflow/` are explicitly filtered out of `dirty` in `run_closeout` and `_commit_worktree`, excluded from CoW hydration and untracked mirroring, and `.hflow/next.json` is unlinked after read. While `.hflow/` is suitable for repo metadata like `.hflow/research.json`, research deliverables placed inside `.hflow/` vanish on worktree removal. | Medium |
| **G11** | `prune.py` vs `worktree_gc.py` active-run protection mismatch | `src/hflow/prune.py:98,2200-2282`; `src/hflow/worktree_gc.py:905` | `prune.py:ACTIVE_RUN_STATUSES` only protects `{"running", "paused", "awaiting_closeout"}` (and expires `awaiting_closeout` after 14d). Unlike `worktree_gc.py:905`, it does **not** protect `blocked` (e.g., runs awaiting human decision in `deliver`) or `planned` runs, exposing their clean worktrees, `ui-verify/`, and artifact media to deletion. | High |
| **G12** | `rule-evidence/` and `hflow-verify-*` short retention | `src/hflow/repo_rules.py:813-822`; `src/hflow/qa_closeout.py:482,496`; `src/hflow/prune.py:124-126,1833-1869,2431-2561` | Rule-pack evidence trees (`$HFLOW_HOME/rule-evidence/`) are pruned after 7d / 1024 MB (`baseline-*` after 1h). `replay_release_verification()` writes `verify.log` to `$TMPDIR/hflow-verify-*`, wiped after 24h; `hflow-audit-*` bypasses the `.git` worktree check (`prune.py:1833`) and is deleted after 24h. | Medium |
| **G13** | Pure-research runs break `race` / `audit` when `verify_command == ""` & strand partial `decompose` | `src/hflow/contracts.py:2624-2625`; `src/hflow/formations.py:3924,4674,4769,6670-6671` | Empty `verify_command` produces `VerifyResult(status="not_run", passed=False)`, causing `_run_race` to disqualify all candidates (`outcome="no_best"`) and `_run_audit_only` to fail unconditionally. In isolated `decompose`, if any sibling shard fails, `_run_decompose` returns early omitting `work_dir` and `branch` of `hf-integration-*`, stranding accepted shards' merged research docs. | High |
| **G14** | Read-only `audit` / `navigator` & remote workers drop files | `src/hflow/formations.py:3782,5008,5302`; `src/hflow/executor.py:1525-1529,2895-2897`; `src/hflow/memory.py:425-483` | `audit` and `pair` navigator run in ephemeral `TemporaryDirectory` checkouts deleted on exit; `parse_strict_verdict_json` rejects freeform prose. Remote workers guard push with `test -z "$(git status --porcelain)"` (`executor.py:1525`), silently aborting push if an untracked research doc exists. | Medium |
| **G15** | `closeout` & `delivery` scope/cleanup inconsistencies | `src/hflow/qa_closeout.py:1482-1497`; `src/hflow/cli.py:2714-2759`; `src/hflow/delivery.py:3378-3653` | `run_closeout` validates `allowed_paths` via prefix-only `is_relative_to()` (no globs), rejecting uncommitted research docs outside code `allowed_paths`. `cmd_closeout` without `--run` falls through to `apply=True` (`cli.py:2714-2759`). `DeliveryEngine.deliver()` skips `run_closeout` or sets `cleanup_all=False` for `local_commit`/`push_branch`/`open_pr`/`pr_auto_merge`, and passes `allowed_paths=None` when `selective_staging=True` (`delivery.py:3413,3454`). | High |
| **G16** | v1 isolation mismatch, zero artifacts, destructive `close` | `src/hflow/v1_driver.py:855-858,4919-5135,5470-5477,5628` | v1 `spawn` defaults `--isolation` to `shared` (opposite of v3 `decompose`'s `worktree`), ignores `$HFLOW_HOME` in `state_root_for_repo()`, sets `HFLOW_WORKER=1` without `HFLOW_RUN_ID`/`HFLOW_ATTEMPT_ID` (blocking `hflow artifact add`/`note add`), and `close_batch()` force-removes worktrees (`git worktree remove --force`, `shutil.rmtree`) and `git branch -D`s branches with zero unmerged-commit checks. | High |

### 1.2 Architectural Root Cause

The common theme behind **G1–G16** is that `herdr-flow` currently has only two persistence tiers:
1. **Tier A — Code Git Diffs** (tracked in `worktree`, gated by `allowed_paths`, merged/PR'd on closeout).
2. **Tier B — Machine-Local Ephemeral Run State** (`$HFLOW_HOME/runs/<id>/{notes,artifacts,verdicts,logs}`, `$HFLOW_HOME/rule-evidence/`, `$TMPDIR/hflow-*`), which is machine-local, unversioned, truncated, and periodically reaped by `prune`.

Research, architecture designs, investigations, and verification reports belong in **Tier C — Project-Scoped Versioned Research Memory** inside the repository itself (default `docs/research/`), governed by an explicit contract that links briefings, worktrees, closeout, delivery, and prune together.

---

## 2. Subsystem Overview & Module Architecture (`src/hflow/research.py`)

### 2.1 Design Principles

1. **Project-First, Git-Native**: Research documents live inside the target repository (default `docs/research/<YYYY-MM-DD>-<slug>/`) so they are versioned, reviewable in PRs, searchable by developers and future agents, and portable across machines.
2. **Zero Runtime Dependencies**: Pure Python 3.10+ standard library only (`dataclasses`, `datetime`, `fcntl`, `hashlib`, `json`, `ntpath`, `os`, `pathlib`, `re`, `shutil`, `stat`, `subprocess`, `tempfile`, `typing`, `unicodedata`). Restricted YAML frontmatter is parsed and rendered directly in stdlib — no `PyYAML`.
3. **Zero Schema Migration**: No new SQLite tables (`SCHEMA_VERSION` remains `1`; `ledger.py` stays at `20` tables). Optional provenance events (`research.initialized`, `research.indexed`, `research.promoted`, `research.salvaged`) use the existing `events` table when a `run_id` is active.
4. **Fail-Closed Containment & Privacy**: All repo-side reads/writes enforce strict repository containment and component-wise `O_NOFOLLOW` symlink rejection; `promote` integrates `selftest.assert_privacy_clean()` so private paths/secrets never leak into tracked research docs.
5. **Backward Compatible**: Default `ResearchPolicy` is omitted from `ExecutionSpec.to_dict()` when unchanged (matching `UiVerifyPolicy` and `DeliveryPolicy`), legacy topic directories without `SUMMARY.md` or YAML frontmatter degrade gracefully, and repos without `docs/research/` incur zero prompt overhead.

### 2.2 Module Placement & Dependency Graph

In `scripts/build.py:MODULES` (expanding cleanly from **40** to **41** modules), insert `"research"` immediately after `"repo_rules"` and before `"v1_driver"`:

```text
contracts ──► repo_rules ──► research ──┬──► v1_driver (fallback prompt directive & v1 close guard)
                                        ├──► config_ui (research settings card & config mutation)
                                        ├──► qa_closeout (research summary, auto-index, allowed_paths)
                                        ├──► delivery (judge summary & auto-index before commit)
                                        ├──► prune (artifact kind protection & unpromoted warnings)
                                        ├──► worktree_gc (dirty/unpromoted_research protection)
                                        ├──► formations (briefing context injection & salvage)
                                        ├──► executor (prompt directive & teardown salvage)
                                        └──► cli (`hflow research ...`, `config set-research`, airlock)
```

Because `scripts/build.py`'s `_BundleLoader` imports every module in `MODULES` order (`for _name in _BUNDLED_SOURCES: import_module(_name)`), placing `"research"` right after `"repo_rules"` guarantees an acyclic import graph. Functions inside `research.py` that inspect run state or privacy (`promote_from_run`, `discover_run_research`, `_check_privacy`) lazy-import `ledger`, `memory`, or `selftest` inside function bodies.

### 2.3 High-Level Data Flow

```mermaid
flowchart LR
    subgraph Sources["Research & Investigation Sources"]
        W["Worker in Repo / Worktree<br/>(docs/research/&lt;date&gt;-&lt;slug&gt;/)"]
        A["Run Artifacts & Notes<br/>($HFLOW_HOME/runs/&lt;id&gt;/artifacts)"]
        S["Agent Scratch / External<br/>(.claude/, brain/scratch, /tmp)"]
    end

    subgraph Subsystem["src/hflow/research.py"]
        R["resolve_research_root()<br/>7-level precedence + O_NOFOLLOW"]
        P["promote_research()<br/>Coordinator-only + privacy check"]
        I["sync_index()<br/>Sentinel-fenced idempotent INDEX.md"]
        B["Briefing Hooks<br/>[项目内研究文档沉淀规范] + INDEX摘要"]
    end

    subgraph Repo["Target Git Repository"]
        T["&lt;research_dir&gt;/&lt;YYYY-MM-DD&gt;-&lt;slug&gt;/<br/>SUMMARY.md + 01-*.md + assets/"]
        IDX["&lt;research_dir&gt;/INDEX.md"]
    end

    subgraph Lifecycle["Lifecycle Guardrails"]
        CO["qa_closeout / delivery<br/>auto-index + CloseoutResult.research_summary"]
        GC["worktree_gc / executor.cleanup<br/>salvage before force-remove"]
        PR["prune<br/>protect research kinds + blocked runs"]
    end

    R --> T
    W -->|direct write within allowed_paths| T
    A -->|hflow research promote --from-run| P
    S -->|hflow research promote --from| P
    P --> T
    T --> I --> IDX
    IDX -->|HFLOW_RESEARCH_CONTEXT != 0| B
    B -.->|injected into v3/v1 prompts| W
    T --> CO
    W --> GC -->|salvage manifest on teardown| A
    A --> PR
```

---

## 3. Project Research Root Resolution & Security Guards

### 3.1 Canonical Default & 7-Level Precedence Chain

Default research directory: **`docs/research`** (displayed as `docs/research/`).

`resolve_research_root()` evaluates sources strictly from highest to lowest precedence, returning a `ResearchRootResolution` provenance object so CLI/UI always explain *why* a directory was chosen:

| Priority | Source | Key / Syntax | Scope | Notes |
| ---: | --- | --- | --- | --- |
| **1** | CLI `--research-dir` | `--research-dir <rel_path>` | Single invocation | Highest priority; on formation commands (`run`/`decompose`/etc.) also populates `ExecutionSpec.research.root_dir` (`_explicit_fields`). Forbidden for `HFLOW_WORKER=1`. |
| **2** | `ExecutionSpec.research` | `research.root_dir` (or top-level `researchDir` / `research_dir`) | Single run spec | Explicit spec field wins over ambient shell env vars so committed spec files are deterministic. |
| **3** | Environment variable | `HFLOW_RESEARCH_DIR=<rel_path>` | Shell / process | Session-level override (blank/whitespace ignored). |
| **4** | Project repo config | `<workspace_root>/.hflow/research.json` (`"root_dir"`) | Repository | Mirrors `<repo>/.hflow/hydrate.json` (`workspace_hydration.py:28,143-176`). Safe whether tracked in Git or kept local-untracked (since `.hflow/` is ignored by closeout dirty checks). |
| **5** | Local repo rule pack | `$HFLOW_HOME/rules/<pack>/rule.json` (`"research": {"root_dir": "..."}`) | Matched repo (local-only) | Matched via `repo_rules.match_rule_packs(canonical_root)`; sorted by `(priority, pack_id)` ascending, first non-empty wins. Zero files required in target repo. |
| **6** | Machine user config | `$HFLOW_HOME/config.json` (`"research": {"default_dir": "..."}`) | Machine default | Managed via `hflow config set-research` and Config UI. |
| **7** | Built-in default | `"docs/research"` | Global fallback | Always valid POSIX relative path. |

> **Workspace Root vs Canonical Repo Root (Worktree Safety)**:
> `resolve_research_root(repo_path, ...)` distinguishes:
> - `workspace_root`: `git -C <repo_path> rev-parse --show-toplevel` (or `Path(repo_path).resolve()` if not a Git repo). All file writes (`init`, `index`, `promote`, worker writes) stay strictly inside `workspace_root` so worktree operations commit onto the worktree branch instead of silently mutating the main checkout.
> - `canonical_repo_root`: `repo_rules.resolve_repo_identity(workspace_root).canonical_root`. Used for matching `$HFLOW_HOME/rules/` packs across linked worktrees and shared clones.

### 3.2 Configuration Schemas

#### A. `.hflow/research.json` (Repo-Level Config)
```json
{
  "schema_version": 1,
  "root_dir": "docs/research",
  "inject_directive": true,
  "inject_context": true,
  "max_context_topics": 8,
  "max_context_chars": 1600,
  "auto_index_on_closeout": true,
  "privacy_check": "block",
  "preserve_race_losers": true
}
```
Validation rules:
- Unknown keys warn (forward-compatible) unless strict mode is requested; non-object or malformed JSON raises `ResearchConfigError` on explicit `hflow research` commands and degrades safely with a warning during passive briefing enrichment (never crashing unrelated code runs).
- Reject symlinked `.hflow` or `.hflow/research.json` via `open_regular_nofollow`.

#### B. `RulePack.research` in `$HFLOW_HOME/rules/<pack_id>/rule.json`
Follows `_parse_pack_delivery()` / `_parse_pack_ui_verify()` (`src/hflow/repo_rules.py:360-459`):
- Add `research: dict[str, Any] = field(default_factory=dict)` to `RulePack` (`repo_rules.py:72-103`).
- Add `_parse_pack_research(raw)` rejecting unknown fields, validating `root_dir` via `research.validate_relative_research_dir()`, clamping `max_context_topics` to `[0, 50]` and `max_context_chars` to `[0, 8000]`, and validating `privacy_check in ("block", "warn", "off")`.
- Merge in `enrich_execution_spec()` via `_merge_research(spec.research, matched)` — exact same `_explicit_fields` override semantics as `_merge_delivery()` (`repo_rules.py:699-717`).

#### C. `ResearchPolicy` on `ExecutionSpec` (`src/hflow/contracts.py`)
```python
ENV_HFLOW_RESEARCH_DIR = "HFLOW_RESEARCH_DIR"
ENV_HFLOW_RESEARCH_CONTEXT = "HFLOW_RESEARCH_CONTEXT"
DEFAULT_RESEARCH_DIR = "docs/research"
RESEARCH_PRIVACY_MODES: tuple[str, ...] = ("block", "warn", "off")

@dataclass
class ResearchPolicy:
    root_dir: str = ""                       # "" = inherit lower precedence layers
    topic_slug: str = ""                     # optional bound topic dir for this run
    inject_directive: bool | None = None     # None = inherit (effective default True)
    inject_context: bool | None = None       # None = inherit (effective default True)
    max_context_topics: int | None = None    # None = inherit (effective default 8)
    max_context_chars: int | None = None     # None = inherit (effective default 1600)
    auto_index_on_closeout: bool | None = None
    privacy_check: str = ""                  # "" = inherit ("block" | "warn" | "off")
    preserve_race_losers: bool | None = None
    source_pack: str = ""
    _explicit_fields: tuple[str, ...] = field(default=(), repr=False, compare=False)
```
- Attach `research: ResearchPolicy = field(default_factory=ResearchPolicy)` to `ExecutionSpec` (`contracts.py:2212-2255`).
- In `ExecutionSpec.from_dict()`, accept `research` / `researchPolicy` / `research_policy` plus top-level shorthand `researchDir` / `research_dir`.
- Keep legacy `ExecutionSpec.design_doc_path`: if `design_doc_path` is set and `research.topic_slug` is empty, surface `design_doc_path` in `Briefing` under `## 目标` reference context so existing v2 specs benefit automatically without breaking compatibility.
- In `ExecutionSpec.to_dict()`, omit `"research"` whenever `self.research.is_default()` (matching `ui_verify` and `delivery`).

#### D. Machine Config (`$HFLOW_HOME/config.json`, `config_ui.py`, `cli.py`)
- Add `contracts.research_config(config: dict[str, Any] | None = None) -> dict[str, Any]` reading `cfg.get("research")` with defaults:
  `{"default_dir": "docs/research", "inject_directive": True, "inject_context": True, "max_context_topics": 8, "max_context_chars": 1600, "auto_index_on_closeout": True, "privacy_check": "block", "preserve_race_losers": True}`.
- Extend `config_ui.py`: expose `"research"` in `_state()`, handle `"set_research"` / `"reset_research"` in `_edit_research()` via `apply_config_mutation()`, and render a `researchSettings()` card in `_CONFIG_PAGE` tab 0.
- Extend `cli.py`: add `hflow config set-research [--default-dir ...] [--inject-context true|false] [--max-context-topics N] [--max-context-chars N] [--auto-index true|false] [--privacy-check block|warn|off] [--reset] [--json]` (`hflow config` subcommands: `15 -> 16`).

### 3.3 Strict Path Containment & Symlink-Escape Guards

Every path handled by `src/hflow/research.py` passes a 4-layer defense-in-depth pipeline (reusing and tightening patterns from `memory.py:46-57,515-561`, `worktree_gc.py:113-135`, and `workspace_hydration.py:126-140`):

1. **Syntactic Normalization (`validate_relative_research_dir(raw: str) -> str`)**:
   - Reject non-string, empty/whitespace, NUL bytes (`\0`), control chars (`ord(c) < 32`), leading `/` (absolute path), Windows drive letters (`ntpath.splitdrive`), UNC paths, and any `..` segment.
   - Normalize `\` to `/`, strip trailing `/`, drop `.` segments; reject if normalized result is empty (`""`, i.e., repo root `.` is **forbidden** as a research dir so `index`/`promote` can never scan `.git` or whole repo).
   - Reject forbidden root/prefix segments (case-insensitive):
     `FORBIDDEN_RESEARCH_ROOTS = frozenset({".git", ".hflow", ".claude", ".codex", ".cursor", ".gemini", ".agent-state", "node_modules", ".venv", "venv", "__pycache__", "dist", "build"})`.
   - CLI convenience exception ONLY for `--research-dir` on Coordinator commands: if an absolute path is passed, verify it has no `..` or `\0`, resolve `workspace_root`, require `candidate.is_relative_to(workspace_root)` AND zero symlinks on every component below `workspace_root`, then convert to repo-relative POSIX string and re-run `validate_relative_research_dir()`. Config files (`config.json`, `rule.json`, `.hflow/research.json`, `ExecutionSpec`, `HFLOW_RESEARCH_DIR`) strictly reject absolute paths.

2. **Component-Wise No-Symlink Traversal (`verify_contained_dir_nofollow(root: Path, rel_parts: tuple[str, ...]) -> Path`)**:
   - Resolve `root_resolved = workspace_root.resolve()` once (tolerating OS-level `/var -> /private/var` symlinks *above* the repo root, matching `worktree_gc._coordinator_dir`).
   - Open `root_resolved` with `os.open(root_resolved, os.O_RDONLY | os.O_DIRECTORY)` (or `O_NOFOLLOW` on `workspace_root` itself if not OS symlinked).
   - Walk `rel_parts` step-by-step:
     - For each existing component, check `os.lstat` / open via `os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)`: if `ELOOP` (symlink) or `ENOTDIR` (regular file blocking directory), raise `ResearchPathError`.
     - Even if a symlink points *inside* the same repository, reject it unconditionally (prevents symlink-swap TOCTOU races and ambiguous git diffs).
     - Stop once the first non-existent component is reached (for `init` / `mkdir` creation), validating remaining components contain no `.`/`..`/`/`/`\`/`\0`.
   - Final double-check: `assert (root_resolved / Path(*rel_parts)).resolve(strict=False).is_relative_to(root_resolved)`.

3. **TOCTOU-Safe Directory Creation & Atomic File Writes**:
   - `mkdir_contained_nofollow(root: Path, rel_parts: tuple[str, ...]) -> Path`: opens `root` fd, steps through each part with `O_DIRECTORY | O_NOFOLLOW`, calls `os.mkdir(part, 0o755, dir_fd=fd)` on `FileNotFoundError` (catching `FileExistsError` race and immediately re-opening with `O_DIRECTORY | O_NOFOLLOW`).
   - `read_regular_contained(root: Path, rel_parts: tuple[str, ...], *, max_bytes: int = 16 * 1024 * 1024) -> bytes`: delegates directly to `memory.open_regular_nofollow(root, rel_parts)` (`memory.py:528-561`), enforcing `O_NOFOLLOW | O_NONBLOCK`, `S_ISREG`, and streaming byte cap.
   - `atomic_write_contained(root: Path, rel_parts: tuple[str, ...], data: bytes) -> Path`: verifies parent chain via `mkdir_contained_nofollow(root, rel_parts[:-1])`, checks target leaf is not a symlink or directory (`lstat`), stages via `tempfile.NamedTemporaryFile(dir=parent, prefix=".hflow-research-", delete=False)`, `write` + `flush` + `os.fsync`, `os.replace(staged, target)`, unlinking staged file on any exception.

4. **External Source Safety on `promote --from` (Coordinator-Only)**:
   - Refuse `HFLOW_WORKER=1` unconditionally (Layer 1 & 2 airlock).
   - Open source files via `O_RDONLY | O_NOFOLLOW | O_NONBLOCK`, enforce `S_ISREG`, cap single file at `100 MiB` (`memory._MAX_ARTIFACT_BYTES`), cap recursive directory promotion at `200` files / `256 MiB` total.
   - Reject sensitive source filenames by default: `.env`, `.env.*`, `*.pem`, `*.key`, `*.p12`, `id_rsa*`, `id_ed25519*`, `*secret*`, `*credential*`, `*.sqlite`, `*.db`, `.git/**` (reusing `workspace_hydration.is_forbidden_hydration_path()` logic).

---

## 4. Topic Directory Layout, Frontmatter & Auto-Maintained `INDEX.md`

### 4.1 Directory Layout

```text
<repo_root>/
├── .hflow/
│   └── research.json                                 # Optional repo-level research config
└── <research_dir>/                                   # Default: docs/research/
    ├── INDEX.md                                      # Auto-maintained deterministic topic index
    └── 2027-01-01-formal-stla-and-research-persistence/
        ├── SUMMARY.md                                # Topic manifest (YAML frontmatter) + executive summary
        ├── 01-formal-delivery-guardrails.md          # Shard / sub-topic report
        ├── 02-formal-dag-speculative-repair.md
        ├── ...
        ├── 05-project-research-architecture.md
        └── assets/                                   # Optional promoted figures, CSVs, diagrams, TLA+ models
            └── state-machine.svg
```

### 4.2 Topic ID & Slug Rules

- **Format**: `<YYYY-MM-DD>-<slug>`
  - `date`: strict ISO calendar date `YYYY-MM-DD` validated via `datetime.date.fromisoformat()` (default: UTC today).
  - `slug`: normalized ASCII kebab-case matching `^[a-z0-9][a-z0-9-]{1,79}$` (length 2–80, no leading/trailing/consecutive `-`).
- **Slugification (`normalize_slug(raw: str) -> str`)**:
  - `unicodedata.normalize("NFKD", raw)` -> strip non-ASCII combining marks -> lowercase -> replace runs of non-`[a-z0-9]` with `-` -> strip `-` -> truncate to 80 chars.
  - If input yields `< 2` ASCII chars (e.g., pure CJK title without explicit `--slug`), fail with an actionable error on `hflow research init` asking for an ASCII `--slug`, or when auto-creating from title provide deterministic `topic-<sha256(title)[:8]>`.
- **Collision handling**: `init` returns `EXIT_CONFLICT` (6) if `<research_dir>/<date>-<slug>` already exists unless `--reuse` is specified (idempotently keeps existing files, optionally refreshes `SUMMARY.md` frontmatter metadata and `INDEX.md`).

### 4.3 Structured YAML Frontmatter (Pure-Stdlib Restricted Subset)

Because `herdr-flow` must remain 100% pure Python 3.10+ stdlib (no `PyYAML`), `research.py` implements a strict, lossless **restricted YAML 1.2 frontmatter parser and canonical serializer**:

- **Supported syntax** (between leading `---\n` on line 1 and closing `---\n`):
  - Flat `key: value` pairs (`[a-z][a-z0-9_]*`).
  - Scalar values: double-quoted JSON-escaped strings (`"..."`), single-quoted strings (`'...'`), unquoted plain strings, booleans (`true`/`false`), integers.
  - List values: JSON-style inline lists (`["a", "b"]`) AND indented block lists (`  - "item"` or `- item`).
  - Comment lines (`# ...`) and blank lines inside frontmatter are tolerated on read and omitted on canonical write.
- **Canonical `SUMMARY.md` Frontmatter Fields**:

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `schema_version` | `int` | Yes (`1`) | Frontmatter schema version for forward compatibility. |
| `topic_id` | `str` | Yes | Must match directory name `<YYYY-MM-DD>-<slug>`. |
| `title` | `str` | Yes | Human-readable topic title (single line, <= 160 chars). |
| `date` | `str` | Yes | ISO date `YYYY-MM-DD`. |
| `status` | `str` | Yes | Enum: `active` \| `completed` \| `superseded` \| `archived`. |
| `summary` | `str` | Recommended | Concise 1–2 sentence takeaway (<= 240 chars) rendered into `INDEX.md` and briefing context. |
| `tags` | `list[str]` | Optional | Lowercase kebab-case topic tags (deduplicated, sorted). |
| `run_ids` | `list[str]` | Optional | Associated `hflow` `run_id`s (append-only deduplicated list). |
| `base_sha` | `str` | Optional | Git commit SHA when research started/anchored. |
| `formation` | `str` | Optional | Formation used (`decompose`, `race`, `relay`, `pair`, `audit`, `solo`, `manual`). |
| `documents` | `list[str]` | Optional | Sorted topic-relative filenames (e.g., `01-...md`, `assets/fig.png`). |
| `superseded_by` | `str` | Optional | Target `topic_id` when `status == "superseded"`. |
| `updated_at` | `str` | Optional | UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SSZ`), updated only when topic content changes. |

- **Sub-document Frontmatter (Optional)**: Individual `01-*.md` files *may* include optional frontmatter (`title`, `author_task`, `run_id`, `status`, `summary`) or start directly with `# Heading`.
- **Legacy / No-Frontmatter Compatibility**: If a topic directory under `<research_dir>/` (such as a partially completed wave) has no `SUMMARY.md` or no YAML frontmatter:
  - `list`, `show`, and `index` never fail; they derive `date` and `slug` from the directory name (if matching `YYYY-MM-DD-*`, else `date=""`), derive `title` from the first `# H1` heading of `SUMMARY.md` or the first `.md` file (fallback: humanized slug), enumerate all `.md` files, and mark `has_summary: bool` / `has_frontmatter: bool` / `status: "active"` (or `"draft"`).

### 4.4 Auto-Maintained `<research_dir>/INDEX.md`

`<research_dir>/INDEX.md` is regenerated deterministically by `sync_index(workspace_root, research_dir)` and preserves user-authored notes outside sentinel markers:

```markdown
# Project Research Index

<!-- Add custom project research conventions above or below the generated block. -->

<!-- hflow-research-index:start -->
<!-- generated_by: hflow research index | schema_version: 1 | topics: 1 -->

| Date | Topic | Status | Summary | Docs | Runs |
| --- | --- | --- | --- | ---: | --- |
| 2027-01-01 | [formal-stla-and-research-persistence](./2027-01-01-formal-stla-and-research-persistence/SUMMARY.md) — sTLA+ Formal Verification & Project-Scoped Research Persistence | `active` | End-to-end formal verification & project research persistence architecture. | 6 | `run-df8d4d71a4be` |

<!-- hflow-research-index:end -->
```

Key invariants:
- **Zero-diff idempotency**: No volatile timestamp is written inside the generated block; sorting is strictly `(date DESC, topic_id ASC)` so running `hflow research index` twice yields byte-identical output and zero git churn.
- **Markdown escaping**: Pipe `|`, newlines, and control characters in `title`/`summary` are escaped/collapsed so table syntax cannot break.
- **Sentinel preservation**: If `INDEX.md` already exists with both `<!-- hflow-research-index:start -->` and `<!-- hflow-research-index:end -->`, only the span between the sentinels is replaced. If `INDEX.md` exists without sentinels (hand-written legacy file), `sync_index()` appends the sentinel block cleanly (never clobbering user content) and logs a warning.
- **Relative links only**: Links use `./<topic_id>/SUMMARY.md` (or `./<topic_id>/` when `SUMMARY.md` does not exist yet), keeping `INDEX.md` 100% portable across clones, worktrees, and GitHub web rendering.

---

## 5. CLI Specification & Worker Airlock Classification

### 5.1 Subcommand Surface (`hflow research <action>`)

Top-level parser registers `research` in `src/hflow/cli.py` (top-level commands: `43 -> 44`). All 5 subcommands accept `--repo <path>`, `--research-dir <rel_path>`, and `--json`; all mutating subcommands (`init`, `index`, `promote`) accept `--dry-run`.

| Subcommand | Purpose | Key Flags | Exit Codes | Worker (`HFLOW_WORKER=1`) |
| --- | --- | --- | --- | --- |
| `hflow research init <slug>` | Scaffold `<research_dir>/<date>-<slug>/SUMMARY.md` (+ optional stubs) and update `INDEX.md` | `--title`, `--date YYYY-MM-DD`, `--tags`, `--status`, `--summary`, `--run`, `--doc` (repeatable), `--reuse`, `--dry-run`, `--json` | `0`, `2`, `3`, `6` (conflict) | **FORBIDDEN (`EXIT_FORBIDDEN=3`)** |
| `hflow research list` | List all research topics in the project (read-only) | `--status`, `--tag`, `--run`, `--since YYYY-MM-DD`, `--limit N`, `--json` | `0`, `2`, `3` | **ALLOWED** (pinned to bound run repo; `--repo`/`--research-dir` override rejected) |
| `hflow research show <topic>` | Show topic metadata, `SUMMARY.md`, document inventory, or a specific document (read-only) | `--full`, `--doc <rel_file>`, `--json` | `0`, `1` (not found), `2` (ambiguous), `3` | **ALLOWED** (pinned to bound run repo; `--repo`/`--research-dir` override rejected) |
| `hflow research index` | Rebuild or verify `<research_dir>/INDEX.md` | `--check` (drift check, exit `1` if stale), `--dry-run`, `--json` | `0`, `1` (stale on `--check`), `2`, `3` | **FORBIDDEN (`EXIT_FORBIDDEN=3`)** |
| `hflow research promote` | Promote files from run artifacts/notes, worktrees, or agent scratch dirs into a project topic + update `SUMMARY.md` & `INDEX.md` | `--topic <id\|slug>`, `--create`, `--title`, `--date`, `--from-run <run_id>`, `--artifact <manifest_id>`, `--task <task_id>`, `--kind <k>`, `--include-notes`, `--from-worktree <path>`, `--path <rel>` (repeatable), `--include-ignored`, `--from <file\|dir>` (repeatable), `--as <name>`, `--assets-subdir`, `--overwrite` / `--rename-on-conflict`, `--privacy-check block\|warn\|off`, `--dry-run`, `--json` | `0`, `1`, `2`, `3`, `6` (file conflict or privacy block) | **FORBIDDEN (`EXIT_FORBIDDEN=3`)** |

#### Detailed `promote` Workflows

1. **Promote from a Run (`--from-run <run_id>`)**:
   - Opens SQLite `Ledger` read-only for metadata: enumerates `ledger.list_manifests(run_id)` (filtering by `--artifact`, `--task`, `--kind`), optional `notes/` when `--include-notes` is passed, and surviving local attempt worktrees containing uncommitted/gitignored files under `<research_dir>/`.
   - Copies selected files into `<research_dir>/<topic_id>/` (routing non-Markdown binary media `.png/.svg/.webp/.mp4/.csv/.json` into `assets/` when `--assets-subdir` is set or by default for media files).
   - Deduplicates idempotently by SHA-256: if destination already exists with identical SHA-256, records `"status": "unchanged"` instead of failing; if SHA-256 differs, fails with `EXIT_CONFLICT` (6) unless `--overwrite` or `--rename-on-conflict` is set.
   - Appends `research.promoted` event to SQLite `events` (recording `topic_id`, `research_dir`, promoted file paths, source URIs, and SHA-256s) — enabling `prune` and `closeout` to know those run artifacts have been safely persisted!

2. **Promote from an Isolated Worktree (`--from-worktree <path>`)**:
   - Validates `<path>` is a valid directory; if `--path <rel>` is omitted, discovers tracked/untracked (and with `--include-ignored`, gitignored) files under `<worktree>/<research_dir>/` or matching `*.md`.
   - Copies cleanly via `O_NOFOLLOW` into target checkout's `<research_dir>/<topic_id>/`, updates `SUMMARY.md` frontmatter and `INDEX.md`.

3. **Promote from Agent Scratch / External Path (`--from <path>`)**:
   - Rescues reports stranded in `.claude/`, `~/.claude/plans/`, host `brain/scratch`, or `$TMPDIR` into the project repo.
   - Applies regular-file `O_NOFOLLOW` check, size caps, secret filename denylist, and **privacy hygiene gate**:
     - For every text file promoted, runs `selftest.assert_privacy_clean(text, strict=True, allow_test_placeholders=False)` (default mode `privacy_check="block"`).
     - On violations, aborts atomically **before writing any file** (`EXIT_CONFLICT = 6`), reporting exact violation categories and file paths so the operator can redact first (or explicitly pass `--privacy-check warn` / `--privacy-check off` for private/internal-only repos).

4. **`--dry-run` & `--json` Contract**:
   - `--dry-run` executes the full pipeline (root resolution, source discovery, SHA-256 hashing, conflict detection, privacy scan, `SUMMARY.md` & `INDEX.md` diff synthesis) with **zero filesystem or ledger mutations**.
   - `--json` outputs a deterministic envelope:
     ```json
     {
       "ok": true,
       "action": "promote",
       "dry_run": true,
       "repo_root": "<workspace_root>",
       "research_dir": "docs/research",
       "root_source": "default",
       "topic_id": "2027-01-01-my-topic",
       "topic_path": "docs/research/2027-01-01-my-topic",
       "items": [
         {"source": "...", "dest": "docs/research/2027-01-01-my-topic/01-report.md", "sha256": "...", "size_bytes": 4210, "status": "would_create", "privacy_violations": []}
       ],
       "index_updated": true,
       "warnings": []
     }
     ```

### 5.2 Worker Airlock Classification (`HFLOW_WORKER=1`)

To preserve `herdr-flow`'s strict control-plane vs data-plane separation and prevent workers from bypassing `allowed_paths`, racing on `INDEX.md`, or exfiltrating external files via `promote --from`:

1. **Command Set Registration (`src/hflow/contracts.py:181-235`)**:
   - Add `"research"` to `WORKER_DATA_PLANE_COMMANDS` (`7 -> 8` entries: `mention`, `note`, `wait`, `artifact`, `verdict`, `board`, `status`, `research`).
   - Keep `"research"` OUT of `CONTROL_PLANE_COMMANDS` (stays `37` entries), preserving the disjointness invariant `CONTROL_PLANE_COMMANDS & WORKER_DATA_PLANE_COMMANDS == frozenset()` enforced by `src/hflow/selftest.py:895`.
2. **Split-Subcommand Denylist (`src/hflow/cli.py:85,5201`)**:
   - Define a single shared constant in `contracts.py` (consumed by both `cli.py` and `selftest.py`):
     ```python
     WORKER_BLOCKED_SUBCOMMANDS: frozenset[tuple[str, str]] = frozenset({
         ("board", "apply"),
         ("verdict", "compare"),
         ("research", "init"),
         ("research", "index"),
         ("research", "promote"),
     })
     ```
   - Both `check_worker_guard()` (`cli.py:85`) and the pre-parse fast guard (`cli.py:5201`) check `(command, action) in WORKER_BLOCKED_SUBCOMMANDS` and exit immediately with `EXIT_FORBIDDEN = 3`.
3. **Hardening the Pre-Parse Split-Subcommand Flag-Ordering Gap (`cli.py:5196-5204`)**:
   - Currently `cli.py:5199` extracts `action = tail[0] if tail else None`. If a worker runs `hflow research --json promote` or `hflow research --repo /x init foo`, `tail[0]` is `"--json"`, bypassing the pre-parse guard so invalid args could return exit `2` instead of exit `3`.
   - Fix `_extract_subcommand_action(name: str, tail: list[str]) -> str | None`: skip known leading flags (and option arguments) before picking the first non-option positional token, OR when `name in _SPLIT_DATA_PLANE_COMMANDS` (`{"board", "verdict", "research"}`) scan for any known blocked action token in `tail` before `argparse`. Post-parse `check_worker_guard()` remains the authoritative second gate.
4. **Worker Semantic Airlock on Allowed Read-Only Subcommands (`research list`, `research show`)**:
   - Inside `cmd_research(args)` when `args.identity.is_worker`:
     - Enforce bound run/attempt verification via `_run_context()` (`cli.py:2091-2094`).
     - Reject explicit `--repo` if it resolves outside the bound attempt's `work_dir` or run's `repo_path` (`raise WorkerForbidden(...)` -> exit `3`).
     - Reject explicit `--research-dir` on workers (`raise WorkerForbidden("HFLOW_WORKER=1 禁止覆盖 --research-dir")`), preventing arbitrary file reading outside the configured project research root.
     - Automatically pin resolution root to the bound attempt's `work_dir` (fallback: run's `repo_path`).

---

## 6. Automatic Worker Briefing & Continuity Context Injection

### 6.1 Mandatory Persistence Directive (`[项目内研究文档沉淀规范]`)

Parallel to `WORKER_INBOX_SUPPRESSION_HEADER = "[禁止直发 Plannotator Inbox]"` (`src/hflow/v1_driver.py:558,566-583`), define in `src/hflow/research.py`:

```python
WORKER_RESEARCH_PERSISTENCE_HEADER = "[项目内研究文档沉淀规范]"
RESEARCH_CONTEXT_HEADER = "[项目已有研究索引摘要]"

def build_worker_research_persistence_directive(
    *,
    research_dir: str = DEFAULT_RESEARCH_DIR,
    runner: str = "",
    role: str = "worker",
    readonly: bool = False,
    allowed_paths: Sequence[str] = (),
    topic_dir: str = "",
    is_v1: bool = False,
) -> str: ...
```

#### Role- and Scope-Aware Directive Matrix

To avoid contradicting `readonly` or `allowed_paths` constraints while eliminating agent-private leakage across every role:

| Worker Category | Condition | Injected Directive Behavior |
| --- | --- | --- |
| **Mock runner** | `cli == "mock"` | Returns `""` (keeps fast mock tests untouched, matching inbox suppression). |
| **Research / Repo-Writable Worker** | `not readonly` and (`not allowed_paths` or `allowed_paths` overlaps `<research_dir>`) | Prohibits agent-private dirs (`.claude/`, `~/.claude/plans/`, host `brain/scratch`, `.gemini/`, `.codex/`, `/tmp`, `$TMPDIR`, `$HFLOW_HOME/runs/<id>/artifacts`) as final destinations for research/design/investigation reports. Instructs writing final Markdown reports directly to `<topic_dir>` (if set) or `<research_dir>/<YYYY-MM-DD>-<slug>/` inside the project repo, using privacy-clean relative paths (no OS user-home paths or secrets). Clarifies that `hflow note add` is only for brief handoff summaries (<= 280 chars visible downstream), not full reports. |
| **Code-Only Scoped Shard** | `not readonly` and `allowed_paths` does **not** cover `<research_dir>` | Prohibits agent-private dirs as final destinations AND reminds the worker **not** to write outside `allowed_paths` into `<research_dir>`. If unexpected deep investigation findings arise, instructs staging a workspace-local note/report and publishing it via `hflow artifact add --file <path> --kind research` (v3) + leaving a pointer in `hflow note add` so the Coordinator promotes it via `hflow research promote`. |
| **Read-Only Worker / Auditor** | `readonly=True` | Preserves strict read-only repo invariant (`Keep all repository files unchanged`). Prohibits storing final findings solely in agent-private scratch or `/tmp`; instructs returning findings in structured verdict `summary`/`findings` or `hflow note add` for Coordinator promotion. |
| **QA Fix Worker** | `is_qa_fix_role(role)` | Emits a compact 2-line reminder banning stray reports in `.claude/` or `/tmp` without bloating targeted fix prompts. |

#### Exact Injection Points (Zero Coverage Gaps, Header-Deduplicated)

Mirror the exact 3 call sites of `build_worker_inbox_suppression_directive()`:
1. **v3 Worker Prompts** — `HerdrFleetWorkerExecutor._prompt()` (`src/hflow/executor.py:1321-1326`): inject immediately after `build_worker_inbox_suppression_directive()`, gated by `effective_policy.inject_directive` (default `True`) and `WORKER_RESEARCH_PERSISTENCE_HEADER not in prompt`.
2. **v3 Headless Audit Prompts** — `HerdrFleetWorkerExecutor.run_audit()` (`src/hflow/executor.py:2666-2672`): inject with `readonly=True, role="auditor"`.
3. **v1 & Herdr Fallback Guard** — `v1_driver.launch_hc_worker()` (`src/hflow/v1_driver.py:2930-2942`): resolve `<research_dir>` for `repo_root`/`work_dir` and append if `WORKER_RESEARCH_PERSISTENCE_HEADER not in prompt_text` (passing `is_v1=True` when `HFLOW_RUN_ID` is absent so v1 workers aren't told to call `hflow artifact add`).

### 6.2 Optional Existing `<research_dir>/INDEX.md` Continuity Injection

To give new waves and follow-up sessions immediate awareness of prior research without burning context tokens:

```python
def format_briefing_research_context(
    repo_path: str | Path,
    *,
    research_dir: str | None = None,
    max_topics: int = 8,
    max_chars: int = 1600,
    role: str = "worker",
    spec_policy: ResearchPolicy | None = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> str: ...
```

- **Opt-Out & Precedence**:
  1. `HFLOW_RESEARCH_CONTEXT` env var: `0` / `false` / `off` / `no` disables unconditionally; `1` / `true` / `on` / `yes` enables (unless repo has 0 topics).
  2. `spec.research.inject_context` -> `.hflow/research.json` -> `rule.json` -> `config.json` -> default `True`.
  3. Always skipped for `is_qa_fix_role(role)` and `cli == "mock"`, and returns `""` (zero bytes added!) when `<research_dir>` does not exist or contains 0 topics.
- **Injection Site**:
  - In `FormationOrchestrator._prepare()` (`src/hflow/formations.py:2232-2241`), right next to `evolve_loop.format_briefing_lessons(...)`. Appends a compact read-only block into `Briefing.constraints` (or a dedicated optional `Briefing.research_context: str = ""` field rendered under `## 项目已有研究上下文` in `Briefing.to_markdown()` only when non-empty — keeping existing `Briefing` JSON deserialization 100% backward-compatible).
- **Budget & Prompt-Injection Sanitization**:
  - Selects up to `max_topics` (default `8`), prioritizing `status == "active"` topics first, then most recent `completed` topics, skipping `archived` / `superseded`.
  - Truncates total rendered block strictly to `max_chars` (default `1600`), matching `evolve_loop.py`'s bounded injection pattern.
  - Reads ONLY structured metadata (`topic_id`, `date`, `status`, sanitized 1-line `title` & `summary`, `doc_count`) via `O_NOFOLLOW` — **never** pastes arbitrary body Markdown into the prompt. Strips newlines, control chars, fenced code delimiters, and brackets that could mimic system directives, and frames the block explicitly as read-only historical reference (`"如需详情请运行 \`hflow research show <topic_id>\` 或直接读取对应文件；请以当前代码库现状为准。"`).

---

## 7. Worktree, Closeout, Delivery, Stop & Prune Integration

Closing **G6, G7, G9, G11, G13, G15, G16** requires integrating `src/hflow/research.py` at five lifecycle boundaries so research outputs created in worktrees or runs are **never silently lost**.

### 7.1 Pre-Teardown Discovery & Salvage Primitives

`src/hflow/research.py` exports two deterministic, read-only discovery helpers plus one atomic salvage helper:

```python
RESEARCH_ARTIFACT_KINDS: frozenset[str] = frozenset({
    "research", "investigation", "report", "design", "spec", "rfc", "figure", "diagram",
})

def discover_worktree_research(
    worktree_path: str | Path,
    *,
    research_dir: str,
    base_sha: str = "",
) -> dict[str, Any]:
    """Return committed_new, dirty_tracked, untracked, and ignored files under <research_dir>."""

def audit_run_research(
    repo_path: str | Path,
    *,
    ledger: Any,
    run_id: str,
    work_dir: str | Path | None = None,
    research_dir: str | None = None,
) -> dict[str, Any]:
    """Summarize committed, dirty, unpromoted artifact, secondary-worktree research files & INDEX staleness."""

def salvage_worktree_research(
    worktree_path: str | Path,
    *,
    ledger: Any,
    memory: Any,
    run_id: str,
    task_id: str,
    attempt_id: str,
    research_dir: str,
    base_sha: str = "",
) -> dict[str, Any]:
    """Before force-removing a non-winning worktree, copy any unmerged/untracked/ignored
    <research_dir> files into run artifacts (kind='research_salvage') and emit research.salvaged."""
```

### 7.2 Closeout Integration (`src/hflow/qa_closeout.py` & `src/hflow/cli.py`)

1. **`CloseoutResult` Extension (`src/hflow/contracts.py:2741-2763`)**:
   - Add optional field `research_summary: dict[str, Any] = field(default_factory=dict)` (serialized in `to_dict()` only when non-empty, preserving exact existing JSON shape when no research activity occurred).
2. **Closeout Plan (`apply=False`)**:
   - Run `audit_run_research()` when `run_id` is available (or `discover_worktree_research()` otherwise).
   - Append human-readable notes to `CloseoutResult.summary` whenever:
     - Research docs exist on `work_branch` (`Research docs in branch: N file(s) under <research_dir>`).
     - `<research_dir>/INDEX.md` is stale (`Research INDEX.md will be updated on --apply`).
     - Unpromoted research artifacts remain in `$HFLOW_HOME/runs/<run_id>/artifacts/` (`Unpromoted research artifacts (N) — run: hflow research promote --from-run <run_id> --topic <slug>`).
     - Secondary/non-winning attempt worktrees contain unmerged `<research_dir>/` files (`Secondary worktree research files (N) will be salvaged to run artifacts before cleanup`).
3. **Closeout Apply (`apply=True`)**:
   - **Auto-sync `INDEX.md`**: If `work` has staged, uncommitted, or newly committed changes under `<research_dir>/` and `auto_index_on_closeout` is enabled, call `research.sync_index(work, research_dir)` *before* staging/committing so `<research_dir>/INDEX.md` lands cleanly in the same commit/PR!
   - **Fix `allowed_paths` matching (`qa_closeout.py:1482-1496`)**: Replace prefix-only `Path.is_relative_to()` with `memory.path_matches_scope()` (supporting globs cleanly), and when `sync_index` updated `<research_dir>/INDEX.md` in response to an in-scope `<research_dir>/**` edit, include `<research_dir>/INDEX.md` in the allowed set so auto-indexing never triggers a false `"Uncommitted changes outside allowed_paths"` abort.
   - **Secondary Worktree Salvage (`cli._build_run_cleanup_fn`, `cli.py:2559-2619`, and `executor.cleanup()`, `executor.py:3350-3369`)**:
     - Before executing `git worktree remove --force` on any secondary/non-winning worktree, run `discover_worktree_research()`. If any unmerged, untracked, or gitignored files exist under `<research_dir>/`, invoke `salvage_worktree_research()` to preserve them as SHA-256-verified run artifacts (`kind="research_salvage"`) and record the exact `hflow research promote --from-run <run_id>` recovery command in closeout notes.
     - Replace `shutil.rmtree(parent)` (`cli.py:2610`) with empty-only `parent.rmdir()` (matching `worktree_gc._worktree_parent_cleanup` at `worktree_gc.py:356-362`) so sibling worktrees or files in `hflow-*` temp parents are never collateral damage.
   - **Fix `cli.cmd_closeout()` plan-by-default bug (`cli.py:2714-2759`)**: Always pass `apply=args.apply` (not only inside `if args.run:`), guaranteeing `hflow closeout` without `--apply` never mutates Git.

### 7.3 Delivery Integration (`src/hflow/delivery.py`)

- Include `audit_run_research()` output in the Delivery Judge evidence packet and `DeliveryResult.notes` (so unpromoted research artifacts or stale `INDEX.md` are visible before ship).
- Call `research.sync_index(work_dir, research_dir)` inside `_commit_worktree()` (`delivery.py:2400-2416`) when dirty/branch files touch `<research_dir>/` and `auto_index_on_closeout` is enabled.
- Fix the selective-staging bug at `delivery.py:3413,3454` (avoid setting `allowed_paths=None` when `selective_staging=True`).
- For `local_commit`, `push_branch`, `open_pr`, and `pr_auto_merge` (which bypass `run_closeout` or pass `cleanup_all=False`), still surface unpromoted research artifact hints in `DeliveryResult.notes` and run secondary-worktree salvage if cleanup is invoked.

### 7.4 Worktree GC & Stop Integration (`src/hflow/worktree_gc.py` & `src/hflow/executor.py`)

- In `worktree_gc._plan_managed_worktree()` (`worktree_gc.py:410-437`):
  - After checking `git status --porcelain --untracked-files=all`, check `discover_worktree_research(path, research_dir=...)` (which checks both non-ignored AND gitignored files inside `<research_dir>/`).
  - If unmerged or gitignored research files exist and `not plan.discard_unmerged`: set `plan.dirty = True`, `plan.action = "keep"`, and `plan.reason = "unpromoted_research"`.
  - If `plan.discard_unmerged` is explicitly passed (`hflow stop --run <id> --apply --discard-unmerged`): still proceed per explicit user intent, but record the discarded research file paths in `StopRunReport.notes` (and preview them in `plan_stop_run`!).
- In `executor._is_unmodified_worktree()` (`executor.py:2986-2993`): check for any files under `<research_dir>/` (including gitignored) before returning `True`, preventing `_prune_empty_worktree()` from deleting worktrees that only wrote gitignored research outputs.
- In `formations._retire_repairs()` (`formations.py:6162-6207`) and `formations._run_race()` (`formations.py:4736-4755`): when `preserve_race_losers` is enabled (default `True`), call `salvage_worktree_research()` on losing worktrees before `_remove_repair_worktree()` / cleanup.
- In `formations._run_decompose()` partial-failure return (`formations.py:6670-6671`): include `"work_dir": integration_dir` and `"branch": integration_branch` in the returned dict so accepted shards' merged research docs in `hf-integration-*` remain directly promotable via `hflow research promote --from-run <run_id>`.
- In `formations._run_race()` (`:4674`) and `_run_audit_only()` (`:3924`): align with `qa_closeout.run_qa_loop()` (`qa_closeout.py:976`) so empty `verify_command` (`status == "not_run"`) does not unconditionally disqualify pure-research runs when verification is not explicitly required.

### 7.5 Prune Integration (`src/hflow/prune.py`)

1. **Protect Research Artifacts from Media Budget Pruning (`_scan_media`, `prune.py:2327-2413`)**:
   - Before scheduling any media file inside `$HFLOW_HOME/runs/<run_id>/artifacts/<manifest_id>/` for deletion, read sibling `<manifest_id>.json` (via `O_NOFOLLOW`, bounded read).
   - If the matching `ArtifactEntry.kind` is in `RESEARCH_ARTIFACT_KINDS` (`research`, `investigation`, `report`, `design`, `spec`, `rfc`, `figure`, `diagram`, `research_salvage`):
     - Skip automatic media deletion unless the run already has a matching `research.promoted` event for that `sha256` **or** the user passes an explicit opt-in flag `--include-research-artifacts`.
     - This prevents `prune` from silently breaking `ArtifactManifest` integrity on research diagrams/figures after 7 days or >500 MB while keeping UI video/screenshot pruning unchanged.
2. **Align `ACTIVE_RUN_STATUSES` with `worktree_gc.py` (`prune.py:98` vs `worktree_gc.py:905`)**:
   - Add `"blocked"` (and `"planned"`) to `ACTIVE_RUN_STATUSES` (or introduce an explicit stale grace for `blocked` runs matching `awaiting_closeout_max_age_days`) so runs escalated to human review via `deliver` never lose worktrees or artifacts mid-decision.
3. **Unpromoted Research Advisory in `hflow prune` Plan**:
   - Surface a non-blocking `unpromoted_research` summary list (`run_id`, count of unpromoted research artifacts/salvaged files, exact `hflow research promote --from-run <id> --topic <slug>` hint) in both human and `--json` prune output.

### 7.6 v1 Compatibility Guard (`src/hflow/v1_driver.py`)

- In `v1_driver.close_batch()` (`v1_driver.py:5411-5484`): before `git worktree remove --force` on `wt-<name>`, run `discover_worktree_research()` and check for unmerged commits. If unmerged research files exist and `--force` is not passed, refuse removing that worktree with an actionable hint (`hflow merge` or `hflow research promote --from-worktree <wt> --topic <slug>`, or `hflow close --force`).
- Respect `$HFLOW_HOME` in `state_root_for_repo()` (`v1_driver.py:855-858`) when `HFLOW_HOME` is explicitly set (falling back to `~/.herdr/hflow` to preserve legacy batches when unset).

---

## 8. `src/hflow/research.py` Public API Blueprint

```python
# Core constants
DEFAULT_RESEARCH_DIR = "docs/research"
RESEARCH_CONFIG_REL = ".hflow/research.json"
INDEX_FILENAME = "INDEX.md"
SUMMARY_FILENAME = "SUMMARY.md"
INDEX_START_MARKER = "<!-- hflow-research-index:start -->"
INDEX_END_MARKER = "<!-- hflow-research-index:end -->"
WORKER_RESEARCH_PERSISTENCE_HEADER = "[项目内研究文档沉淀规范]"
RESEARCH_CONTEXT_HEADER = "[项目已有研究索引摘要]"
VALID_TOPIC_STATUSES = ("active", "completed", "superseded", "archived")
RESEARCH_ARTIFACT_KINDS = frozenset({
    "research", "investigation", "report", "design", "spec", "rfc",
    "figure", "diagram", "research_salvage",
})

# Exceptions
class ResearchError(ValueError): ...
class ResearchPathError(ResearchError): ...
class ResearchConflictError(ResearchError): ...
class ResearchPrivacyError(ResearchError): ...

# Data models
@dataclass(frozen=True)
class ResearchRootResolution:
    workspace_root: Path
    canonical_repo_root: Path
    research_root: Path
    relative_dir: str
    source: str                      # cli | spec | env | repo_config | rule_pack | user_config | default
    effective_policy: dict[str, Any]

@dataclass
class TopicRecord:
    topic_id: str
    slug: str
    date: str
    title: str
    status: str
    summary: str
    tags: list[str]
    run_ids: list[str]
    base_sha: str
    formation: str
    documents: list[str]
    updated_at: str
    relative_path: str
    has_summary: bool
    has_frontmatter: bool
    warnings: list[str] = field(default_factory=list)

# Core functions
def validate_relative_research_dir(raw: str) -> str: ...
def normalize_slug(raw: str) -> str: ...
def resolve_research_root(
    repo_path: str | Path,
    *,
    cli_research_dir: str | None = None,
    spec_policy: Any = None,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
    allow_absolute_cli: bool = True,
) -> ResearchRootResolution: ...

def parse_frontmatter(text: str) -> tuple[dict[str, Any], str]: ...
def render_frontmatter(meta: Mapping[str, Any]) -> str: ...

def init_topic(
    repo_path: str | Path,
    slug: str,
    *,
    title: str = "",
    date: str = "",
    tags: Sequence[str] = (),
    status: str = "active",
    summary: str = "",
    run_id: str = "",
    docs: Sequence[str] = (),
    reuse: bool = False,
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    home: Path | None = None,
) -> dict[str, Any]: ...

def list_topics(
    repo_path: str | Path,
    *,
    status: str = "",
    tag: str = "",
    run_id: str = "",
    since: str = "",
    limit: int | None = None,
    cli_research_dir: str | None = None,
    home: Path | None = None,
) -> dict[str, Any]: ...

def show_topic(
    repo_path: str | Path,
    topic_ref: str,
    *,
    full: bool = False,
    doc: str = "",
    cli_research_dir: str | None = None,
    home: Path | None = None,
) -> dict[str, Any]: ...

def sync_index(
    repo_path: str | Path,
    *,
    check_only: bool = False,
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    home: Path | None = None,
) -> dict[str, Any]: ...

def promote_research(
    repo_path: str | Path,
    *,
    topic_ref: str,
    create_topic: bool = False,
    title: str = "",
    date: str = "",
    from_run: str = "",
    artifact_id: str = "",
    task_id: str = "",
    kind: str = "",
    include_notes: bool = False,
    from_worktree: str | Path | None = None,
    worktree_paths: Sequence[str] = (),
    include_ignored: bool = False,
    from_paths: Sequence[str | Path] = (),
    target_name: str = "",
    assets_subdir: bool = True,
    on_conflict: str = "fail",       # fail | overwrite | rename
    privacy_check: str = "block",    # block | warn | off
    dry_run: bool = False,
    cli_research_dir: str | None = None,
    ledger: Any = None,
    home: Path | None = None,
) -> dict[str, Any]: ...

def build_worker_research_persistence_directive(...) -> str: ...
def format_briefing_research_context(...) -> str: ...
def discover_worktree_research(...) -> dict[str, Any]: ...
def audit_run_research(...) -> dict[str, Any]: ...
def salvage_worktree_research(...) -> dict[str, Any]: ...
```

---

## 9. Wave 2 Implementation Plan & Guardrail Sync Checklist

### 9.1 Recommended Wave 2 Parallel Shards

| Shard | Allowed Paths | Core Deliverables & Minimal Targeted Tests |
| --- | --- | --- |
| **Shard R1: Contracts, Rules & Config** | `src/hflow/contracts.py`, `src/hflow/repo_rules.py`, `src/hflow/config_ui.py` | `ResearchPolicy`, `ExecutionSpec.research`, `ENV_HFLOW_RESEARCH_*`, `research_config()`, `WORKER_DATA_PLANE_COMMANDS` (+`"research"`), `WORKER_BLOCKED_SUBCOMMANDS`, `CloseoutResult.research_summary`, `RulePack.research`, `config_ui` `_edit_research` + UI card. |
| **Shard R2: Core Research Engine** | `src/hflow/research.py`, `scripts/build.py` | Complete pure-stdlib `src/hflow/research.py` (7-level root resolver, `O_NOFOLLOW` containment, restricted YAML frontmatter, `init`/`list`/`show`/`index`/`promote`, privacy hygiene gate, directive & context builders, discovery & salvage helpers); register `"research"` in `scripts/build.py:MODULES` right after `"repo_rules"`. |
| **Shard R3: CLI & Worker Airlock** | `src/hflow/cli.py` | `hflow research {init,list,show,index,promote}`, `hflow config set-research`, `--research-dir` on `_run_options`, split-subcommand airlock hardening (`_extract_subcommand_action`), worker repo-pinning on `list`/`show`, `cmd_closeout` `apply=args.apply` fix, `_build_run_cleanup_fn` salvage + empty-only `parent.rmdir()`. |
| **Shard R4: Briefing, Formations & v1 Injection** | `src/hflow/formations.py`, `src/hflow/executor.py`, `src/hflow/v1_driver.py` | Automatic `[项目内研究文档沉淀规范]` injection (v3 `_prompt`, `run_audit`, v1 `launch_hc_worker`), opt-out `INDEX.md` context injection in `_prepare`, race-loser & repair-loser salvage, partial `decompose` `work_dir`/`branch` return, empty-`verify_command` alignment, v1 `close_batch` research guard. |
| **Shard R5: Closeout, Delivery, GC & Prune** | `src/hflow/qa_closeout.py`, `src/hflow/delivery.py`, `src/hflow/worktree_gc.py`, `src/hflow/prune.py` | Closeout `research_summary` + auto-index + glob `allowed_paths`, delivery auto-index & selective-staging fix, `worktree_gc` `unpromoted_research` detection, `prune` `RESEARCH_ARTIFACT_KINDS` protection + `blocked` run shield + unpromoted advisory. |
| **Shard R6: Tests, Docs & Guard Sync** | `tests/test_research.py`, `tests/test_cli.py`, `tests/test_cli_sound.py`, `tests/test_skill_rules.py`, `scripts/check.py`, `README.md`, `README.zh-CN.md`, `skill/SKILL.md`, `rules/AGENTS.md` | Comprehensive L0 test suite + exact inventory updates listed in §9.2. |

### 9.2 Mandatory Guardrail & Inventory Sync Checklist

Cross-checked against live repository guard tests (see also `06-skill-rules-readme-impact.md`):

- [ ] `scripts/build.py:MODULES`: **40 -> 41** (`"research"` inserted right after `"repo_rules"`; `__init__` first, `cli` last).
- [ ] `src/hflow/contracts.py`: `WORKER_DATA_PLANE_COMMANDS` **7 -> 8** (`+"research"`), `CONTROL_PLANE_COMMANDS` stays **37**, disjointness verified by `selftest.py:895`.
- [ ] `src/hflow/cli.py`: Top-level CLI commands **43 -> 44** (`+"research"`), `hflow config` subcommands **15 -> 16** (`+"set-research"`), blocked data-plane subcommands **2 -> 5** (`("board", "apply")`, `("verdict", "compare")`, `("research", "init")`, `("research", "index")`, `("research", "promote")`).
- [ ] `tests/test_cli_sound.py:658`: Update hardcoded top-level choice assertion **`43 -> 44`**.
- [ ] `scripts/check.py`: Append `"tests.test_research"` at the **end** of `TIERS["l0"]` (never between `"tests.test_ui_verify_skydive"` and the 3 Koto test modules, preserving `tests/test_ui_verify_koto.py:494-501`).
- [ ] `tests/test_cli.py` & `tests/test_skill_rules.py`: Add tests for `HFLOW_WORKER=1` allowing `research list|show` (repo-pinned, `--research-dir` blocked) and denying `research init|index|promote` with exit `3`, including flag-before-action variants (`hflow research --json promote`).
- [ ] `README.md` & `README.zh-CN.md`: Sync bilingual counts (`41` pure-stdlib modules, `44` CLI commands, `16` config subcommands, `8` data-plane commands, `20` SQLite tables unchanged, `2` Mods unchanged) and document `hflow research`, `.hflow/research.json`, `HFLOW_RESEARCH_DIR`, `HFLOW_RESEARCH_CONTEXT`.
- [ ] `skill/SKILL.md` & `rules/AGENTS.md`: Document `hflow research` commands, Worker Airlock permissions (`research list|show` allowed; `init|index|promote` forbidden), and `[项目内研究文档沉淀规范]`.
- [ ] Privacy guard verification: `tests/test_generalization_guard.py` scans `src/hflow/research.py`, `docs/research/**`, and all docs with `strict=True, allow_test_placeholders=False`.

### 9.3 Targeted Test Matrix for `tests/test_research.py`

1. **Root resolution precedence**: All 7 layers (`cli > spec > env > .hflow/research.json > rule.json > config.json > docs/research`), worktree vs canonical repo root resolution, and `ResearchRootResolution.source` provenance.
2. **Containment & symlink escape**: Reject `..`, leading `/`, Windows drives, NUL bytes, `.` (repo root), forbidden dirs (`.git`, `.hflow`, `.claude`), existing symlink components (even pointing inside repo), and symlinked target files.
3. **Frontmatter & `INDEX.md`**: Round-trip restricted YAML parsing/serialization, legacy topic dirs without `SUMMARY.md`/frontmatter, deterministic zero-diff `sync_index()`, sentinel preservation of custom user prose, `--check` exit code `1` when stale.
4. **CLI & Worker Airlock**: All 5 subcommands with `--dry-run` and `--json`, `promote` from run artifacts / notes / worktrees (tracked + untracked + `--include-ignored`) / external scratch dirs, SHA-256 idempotency and conflict modes, privacy block on synthetic dirty paths/secrets, `HFLOW_WORKER=1` exit `3` on `init|index|promote` (including `--json` before action) and repo-pinning on `list|show`.
5. **Briefing & context injection**: `[项目内研究文档沉淀规范]` across writable-research, code-scoped, readonly/auditor, qa_fix, v1, and mock roles; header deduplication; `HFLOW_RESEARCH_CONTEXT=0` opt-out; `max_topics`/`max_chars` capping and sanitization; zero overhead when `<research_dir>` absent.
6. **Lifecycle safety**: Closeout plan/apply `research_summary`, auto-index, glob `allowed_paths`, secondary worktree salvage before force-remove, `worktree_gc` `unpromoted_research` keep guard, `prune` protecting `RESEARCH_ARTIFACT_KINDS` and `blocked` runs.
