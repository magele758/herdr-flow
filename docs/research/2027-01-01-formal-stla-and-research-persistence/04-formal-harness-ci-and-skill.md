---
schema_version: 1
topic_id: "2027-01-01-formal-stla-and-research-persistence"
title: "sTLA+ Formal Verification Harness, CI Integration & Project Verify Skill Design"
date: "2027-01-01"
status: "completed"
tags: ["formal-verification", "stla", "tlc", "mutations", "ci", "skill"]
run_ids: ["run-df8d4d71a4be"]
base_sha: "30473418fea44dfd02b17c93d3723329b3e00dd6"
formation: "decompose"
summary: "Empirically verified sTLA+ CLI contract, formal/ layout, scripts/formal_check.py mutation-proof runner, Makefile & L0 unittest wiring, and .agents/skills/verify-herdr-flow-formal/SKILL.md blueprint."
---

# sTLA+ Formal Verification Harness, CI Integration & Verify Skill Design

> Tool baseline: `stla` (`sTLA+ 21.0.13`, `Release 1.43.0`, `TLC 2026.12.16`).
> Repo baseline: `main` @ `30473418fea44dfd02b17c93d3723329b3e00dd6`.

---

## 1. Empirically Verified `stla` CLI Contract

Live probes against `stla` (`~/.local/bin/stla`) confirmed exact exit codes and flags:

| Invocation | Observed Exit Code | Semantics |
| --- | ---: | --- |
| `stla -version` | `0` | Prints `sTLA+ <ver>` & `TLC <date>` to stderr |
| `stla sany <FILE.tla>` (valid) | `0` | Parse + semantic analysis passed |
| `stla sany <FILE.tla>` (syntax/module error) | `255` | Parse or module-name mismatch failure |
| `stla tlc -workers 1 -noGenerateSpecTE -metadir <tmp> -config <cfg> <FILE.tla>` (pass) | `0` | Model checking completed, 0 errors |
| `stla tlc ...` (deadlock) | `11` | Deadlock detected (`CHECK_DEADLOCK TRUE`) |
| `stla tlc ...` (invariant violation) | `12` | Safety `INVARIANT` violated |
| `stla tlc ...` (temporal violation) | `13` | Liveness `PROPERTY` violated |
| `stla tlc ...` (parse/semantic error) | `150` | TLA+ parse/semantic error |
| `stla tlc ...` (config error / missing cfg) | `151` | `.cfg` parse error or missing file |

Critical operational rules:
1. **Never pass `-continue`** for gating — TLC exits `0` even when an invariant or property fails.
2. **Always pass `-metadir <tempdir>` and `-noGenerateSpecTE`** so `states/` and `*_TTrace_*` files never pollute the working tree or trigger `tests/test_generalization_guard.py`.
3. **Always pass `-workers 1`** for deterministic single-thread verification and mutation checks (all 4 specs finish in `< 2s` each!).
4. **Never combine `SPECIFICATION` with `INIT`/`NEXT`** in a `.cfg` file (`rc=151`).
5. **Always bind `stdin=subprocess.DEVNULL` and explicit `timeout=`** in every `subprocess.run()` call inside `scripts/formal_check.py`.

---

## 2. Repository Layout

```text
formal/
├── manifest.json                         # Declarative spec registry: files, modes, coverage map, sync_commit, mutations
├── DeliveryGuardrails.tla                # DeliveryEngine, Release Judge, QA reuse, PR auto-merge CI grace, stale reap
├── DeliveryGuardrails.cfg
├── DagSpeculativePipeline.tla            # Worktree streaming DAG, shared write claims, speculative repair, quota failover
├── DagSpeculativePipeline.cfg
├── WorktreeGcSafety.tla                  # Coordinator lock, watchdog EOF, worktree/branch GC, prune protection
├── WorktreeGcSafety.cfg
├── ComputePoolLease.tla                  # Warm-slot mutex, circuit breaker, sequential verify fail-stop & cache isolation
├── ComputePoolLease.cfg
└── views/                                # Plain-English /statechart view modules
    ├── DeliveryGuardrails.view.mjs
    ├── DagSpeculativePipeline.view.mjs
    ├── WorktreeGcSafety.view.mjs
    └── ComputePoolLease.view.mjs
scripts/
└── formal_check.py                       # Pure-stdlib SANY + TLC baseline + negative-mutation gate runner
tests/
└── test_formal_verification.py           # L0 manifest/coverage/runner unit tests + live stla gate when installed
.agents/skills/verify-herdr-flow-formal/
└── SKILL.md                              # Project-local formal verification skill (follows create-formal-verification-skill)
```

`.gitignore` adds TLC scratch ignores (`formal/states/`, `formal/*.dump`, `formal/*_TTrace_*`, `*.jar`, `*.class`, `metadir/`) as defense-in-depth alongside temporary `-metadir`.

---

## 3. `formal/manifest.json` & `scripts/formal_check.py` Contract

### 3.1 `formal/manifest.json`
Single source of truth for:
- `schema_version`: `1`
- `sync_commit`: Git SHA where models were last verified true to `src/hflow/`
- `tool`: `{"binary": "stla", "min_tlc_release": "1.43.0"}`
- `specs`: list of 4 spec entries, each defining:
  - `id`, `module`, `tla`, `cfg`, `view`
  - `summary`, `promise`, `harm` (plain-language 1-sentence statements)
  - `covered_files` (`path` + `symbols` list)
  - `bounds`, `exclusions`
  - `cases`: one or more baseline configurations to pass (`rc == 0`), e.g. `DagSpeculativePipeline` runs `worktree + quality_gated`, `worktree + best_of_all`, and `shared`
  - `mutations`: negative control cases, each specifying `id`, `constants` (e.g. `{"Mutation": "\"primary_only\""}`), `expected_rc` (`12` or `13`), `expected_property` (exact invariant/property name asserted in TLC output), and `description`
  - `known_findings`: honest catalog of real source-code counterexamples observed against current code (never hidden or weakened)

### 3.2 `scripts/formal_check.py` CLI
- Pure Python 3.10+ stdlib only.
- Discovers `stla` via `--stla-bin`, `HFLOW_STLA_BIN`, `shutil.which("stla")`, or `~/.local/bin/stla`.
- Flags:
  - `--spec <id>` (repeatable; default all 4 specs)
  - `--skip-mutations` (run SANY + baseline TLC only)
  - `--require-stla` (exit `1` if `stla` unavailable; default exits `0` with explicit `status="skipped_no_stla"` so stock Python-only CI stays green)
  - `--timeout <secs>` (default `60` per TLC invocation)
  - `--list` (list registered specs, covered files, and `sync_commit`)
  - `--json` (machine-readable structured report)
- **Strict mutation proof**: For every mutation in `manifest.json`, synthesizes a temporary `.cfg` in `TemporaryDirectory()` overriding the mutation `CONSTANT`(s) (without modifying tracked files), runs `stla tlc -workers 1 -noGenerateSpecTE -metadir <tmp>`, and **fails the gate** unless:
  1. `returncode == expected_rc` (specifically `12` for invariant or `13` for temporal property — NOT `150` syntax error or `151` config error or `0` false pass!), AND
  2. `expected_property` appears in TLC's violation output!
- **Zero-pollution guarantee**: All temporary `.cfg` and `-metadir` directories live inside `tempfile.TemporaryDirectory(prefix="hflow-stla-")` and are deleted automatically.

---

## 4. Build, Test & CI Integration

1. **`Makefile`**: Add `test-formal` to `.PHONY` and target:
   ```makefile
   test-formal:
       $(PYTHON) scripts/formal_check.py --require-stla
   ```
2. **`tests/test_formal_verification.py`** (appended at the END of `scripts/check.py:TIERS["l0"]`, never disturbing Skydive/Koto adjacency):
   - Always runs (even without `stla`):
     - Validates `formal/manifest.json` schema, unique spec IDs, valid `sync_commit` format, every `tla`/`cfg`/`view` file exists, every `covered_files[].path` exists in `src/hflow/`, and every `covered_files[].symbols` exists in that source file (catching silent symbol renames/drift!).
     - Unit-tests `scripts/formal_check.py` exit-code classification (`0/11/12/13/150/151`), `.cfg` constant override generation, graceful `SKIP` when `stla` is missing vs failure under `--require-stla`, and mocked mutation failure detection.
   - Runs when `stla` is available on the host:
     - Executes `scripts/formal_check.py --require-stla --json` across all 4 specs (SANY + all baseline cases + all negative mutations) and asserts `ok is True` and 0 failed baselines and 100% caught mutations!
3. **Privacy compatibility**: All files in `formal/`, `scripts/formal_check.py`, and `.agents/skills/verify-herdr-flow-formal/SKILL.md` are strictly free of OS home paths, private IPs, host aliases, or secrets so `tests/test_generalization_guard.py` passes with `strict=True, allow_test_placeholders=False`.

---

## 5. Project-Local Verify Skill (`.agents/skills/verify-herdr-flow-formal/SKILL.md`)

Follows `create-formal-verification-skill` rules:
- YAML frontmatter (`name: verify-herdr-flow-formal`, `description` stating exactly when to trigger: changes to `delivery.py`, `formations.py`, `memory.py`, `ledger.py`, `worktree_gc.py`, `prune.py`, `compute_pool.py`, `resources.py`).
- Coverage table mapping each spec to exact source files, functions, bounds, exclusions, and `sync_commit`.
- Plain-language promises and harms (readable without knowing TLA+).
- One-command check (`python3 scripts/formal_check.py --require-stla --json` / `make test-formal`).
- Explicit guidance to read TLA+ results and draw state diagrams with `/statechart` (referred to by name only, never copying its internal paths or options), using the paired `formal/views/*.view.mjs` files.
- Explicit pointer to `/maintain-formal-verification-skill` for re-syncing models after commits that skipped the verify skill.
- Explicit record of real source-code findings discovered during initial modeling (so findings stay findings).
- Proven before handoff by introducing a real scratch break in product code, verifying the skill catches it, then reverting the scratch break and confirming green.
