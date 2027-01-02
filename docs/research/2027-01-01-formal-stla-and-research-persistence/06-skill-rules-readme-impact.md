# Contract, Inventory & Guardrail Sync Checklist for Wave 2

> Audit baseline: `main` @ `30473418fea44dfd02b17c93d3723329b3e00dd6` (version `3.0.0`, `SCHEMA_VERSION = 1`).
> Scope: exact invariants Wave 2 must preserve across `scripts/build.py`, `src/hflow/contracts.py`, `src/hflow/cli.py`, `skill/SKILL.md`, `rules/AGENTS.md`, `README.md`, `README.zh-CN.md`, `Makefile`, `.gitignore`, `scripts/check.py`, and the repository guard tests.

---

## 0. Current Baseline Inventory (Verified Live)

| Inventory | Live Count | Authoritative Source | Enforcing Tests (L0/L1) |
| --- | ---: | --- | --- |
| Bundled stdlib modules | **40** | `scripts/build.py:23-64` (`MODULES`) & `src/hflow/*.py` | `tests/test_generalization_guard.py:109-121`, `tests/test_readme_sync.py:217-236`, `tests/test_bundler_and_opc.py:143-148`, `tests/test_ui_verify_koto.py:482`, `tests/test_ui_verify_skydive.py:217`, `tests/test_sre_contracts.py:650` |
| Top-level CLI commands | **43** | `cli.build_parser()` (`src/hflow/cli.py:932`) | `tests/test_readme_sync.py:69-86`, **`tests/test_cli_sound.py:658` (hardcoded `43`)** |
| `CONTROL_PLANE_COMMANDS` | **37** | `src/hflow/contracts.py:184-222` (includes reserved `resume`, `switch`) | `tests/test_skill_rules.py:81-89`, `tests/test_readme_sync.py:188-199`, `tests/test_cli.py:73-88` |
| `WORKER_DATA_PLANE_COMMANDS` | **7** | `src/hflow/contracts.py:224-232` (`mention`, `note`, `wait`, `artifact`, `verdict`, `board`, `status`) | `tests/test_skill_rules.py:37-40,72-79` |
| Meta commands outside both sets | **1** | `version` (`src/hflow/cli.py:1050`) | `SUB - (CP \| WDP) == ['version']`; `(CP \| WDP) - SUB == ['resume', 'switch']`; `CP & WDP == []` |
| Blocked data-plane subcommands | **2** | `("board", "apply")`, `("verdict", "compare")` (`src/hflow/cli.py:85,5201`) | `tests/test_skill_rules.py:85-88`, `tests/test_cli.py:74-77` |
| `hflow config` subcommands | **15** | `src/hflow/cli.py:465-643` | `tests/test_readme_sync.py:88-108` |
| SQLite ledger tables | **20** | `src/hflow/ledger.py` (`CREATE TABLE IF NOT EXISTS`) | `tests/test_readme_sync.py:200-215` |
| Bundled Herdr Mods | **2** | `mods/hflow-graph/`, `mods/hflow-workers/` | `tests/test_readme_sync.py:227,236`, `tests/test_bundler_and_opc.py:342-347` |
| Bundled assets | **1** | `scripts/build.py:65` (`assets/cow-mooing.wav`) | `tests/test_bundler_and_opc.py:173-192` |
| Incident fixtures | **3** | `tests/fixtures/incidents/*.json` | `tests/test_generalization_guard.py:74-84` |

### High-Risk Traps Found During Audit

1. **Hardcoded top-level CLI count outside `test_readme_sync.py`**: `tests/test_cli_sound.py:658` (registered in `scripts/check.py:78`, tier `l0`) asserts `self.assertEqual(len(top_choices), 43)`. Adding `hflow research` breaks L0 unless updated to `44`.
2. **Unchecked prose counts in READMEs**: `test_readme_sync.py` verifies `All <N> CLI commands` / `全部 <N> 个 CLI 命令`, `<N> pure-stdlib modules` / `<N> 个纯标准库模块`, `<N> config CLI subcommands` / `<N> 个 CLI 子命令`, and `<N> tables` / `<N> 张表`, **but does NOT verify**:
   - `README.zh-CN.md:932` (`cli.py` tree comment `（43 条命令）`),
   - `README.md:272` and `README.zh-CN.md:52,272` (`37` blocked / `7` data-plane prose counts),
   - `README.md:651` vs `README.zh-CN.md:657` row descriptions if counts diverge.
3. **Pre-argparse split-subcommand flag ordering edge case**: In `src/hflow/cli.py:5196-5204`, `main()` checks `name, *tail = command; action = tail[0] if tail else None` against `{("board", "apply"), ("verdict", "compare")}`. If `hflow research` becomes a split command (some subcommands allowed for Workers, some denied), flags placed **before** the action (e.g., `hflow research --json <blocked-action>`) bypass the pre-argparse check and only hit the post-parse `check_worker_guard()` at `src/hflow/cli.py:85` (still returning exit `3`, except invalid/missing args could return exit `2` first). Keep this contract explicit and add tests in `tests/test_cli.py`.
4. **L0 target adjacency lock in `scripts/check.py`**: `tests/test_ui_verify_koto.py:494-501` asserts that in `check.TIERS["l0"]`, the 3 entries immediately following `"tests.test_ui_verify_skydive"` are strictly `["tests.test_koto_driver", "tests.test_ui_verify_koto", "tests.test_ui_review_koto"]`. Append new test suites (e.g. `tests.test_research`, `tests.test_formal_check`) at the end of `TIERS["l0"]`, never between Skydive and Koto.
5. **Non-`tests/` files get strict privacy scanning with NO placeholder exemptions**: `.agents/` is **not** in `.gitignore`. `formal/`, `scripts/formal_check.py`, `Makefile`, `.agents/skills/verify-herdr-flow-formal/SKILL.md`, and `docs/research/**` are all scanned with `strict=True, allow_test_placeholders=False`.
6. **TLC scratch files are NOT in `_BINARY_EXTS`**: `tests/test_generalization_guard.py:20-23` does not ignore `.jar`, `.class`, `.zip`, `.dump`, `.dot`, `.state`, `states/`, or `*_TTrace_*`. Run TLC with a temp `-metadir` and add TLC output patterns to `.gitignore`.

---

## (a) Adding `src/hflow/research.py`

### Required Code & Bundler Changes

1. **`src/hflow/research.py`**
   - Python 3.10+ **stdlib-only** imports (plus `hflow` / sibling module names). Enforced by `tests/test_generalization_guard.py:86-107` (`test_src_modules_are_stdlib_only`).
   - Do **not** invoke the shell `timeout` binary (`subprocess.*(["timeout", ...])`). Enforced by `tests/test_generalization_guard.py:123-134`.
   - Every `subprocess.run(...)` or `subprocess.Popen(...)` call **must** specify `stdin=subprocess.DEVNULL` (or `stdin=...` / `input=...`). Enforced by `tests/test_generalization_guard.py:181-204`.
   - Must pass `selftest.assert_privacy_clean(text, strict=True, allow_test_placeholders=False)`.

2. **`scripts/build.py:23-64` (`MODULES`)**
   - Add `"research"` so `len(MODULES)` goes `40 -> 41`.
   - **Hard invariants** (`tests/test_generalization_guard.py:109-121`):
     - Zero duplicates (`len(modules) == len(set(modules))`).
     - `modules[0] == "__init__"`.
     - `modules[-1] == "cli"`.
     - `set(modules) == {p.stem for p in (ROOT / "src" / "hflow").glob("*.py")}`.
   - **Topological import order invariant** (`scripts/build.py:105-106`): the bundle loader executes `for _name in _BUNDLED_SOURCES: import_module(_name)` in dict insertion order. Place `"research"` **after** every module it imports at top level and **before** every module that imports it:
     - Existing reference indices: `[0] __init__`, `[1] contracts`, `[7] repo_rules`, `[9] ledger`, `[11] memory`, `[12] resources`, `[33] formations`, `[34] executor`, `[35] selftest`, `[36] retro`, `[37] evolve_loop`, `[38] notify_sound`, `[39] cli`.
     - Do **not** violate existing ordering tests:
       - `tests/test_sre_contracts.py:650-658`: `contracts < resources`, `contracts < compute_pool`, `sre_bridge < compute_pool`.
       - `tests/test_ui_verify_skydive.py:217-220`: `skydive_driver < ui_verify`.
       - `tests/test_ui_verify_koto.py:482-486`: `desktop_e2e < ui_verify`, `koto_driver < ui_verify`.
     - Recommended placement:
       - If `formations.py` / `executor.py` import `research` at top level: place `"research"` right after `"memory"` (`[11]`) and before `"formations"` (`[33]`), and lazily import `selftest` (if calling `assert_privacy_clean` / `redact_incident_text`) inside functions to avoid circular/load-order issues.
       - If only `cli.py` (or lazy imports elsewhere) imports `research`: place `"research"` after `"selftest"` (`[35]`) and before `"cli"` (`[39]`), e.g. right after `"notify_sound"`.
   - `tests/test_bundler_and_opc.py:143-148`: automatically validates `tuple(manifest["modules"]) == MODULES` and every module's SHA-256 digest in `hflow --build-info` once `make build` / `build.py` runs.

3. **SQLite schema check (if `research.py` persists only to files vs adds ledger tables)**
   - If filesystem-only (`.hflow/` / `docs/research/`): `src/hflow/ledger.py` stays at **20** tables; no ledger count updates needed.
   - If any `CREATE TABLE IF NOT EXISTS ...` is added to `src/hflow/ledger.py`: `tests/test_readme_sync.py:200-215` enforces updating **every** match of `r"([0-9]+) tables\b"` in `README.md` (`L51`, `L246`, `L265`, `L898`) and `r"([0-9]+) 张表"` in `README.zh-CN.md` (`L51`, `L246`, `L265`, `L899`), plus listing every table name as `` `<table>` `` in both READMEs.

4. **Test registration**
   - Append `"tests.test_research"` (and any new L0 suite) at the **end** of `TIERS["l0"]` in `scripts/check.py` (after `"tests.test_turbo_mode"` at L100) so `tests/test_ui_verify_koto.py:494-501` adjacency stays intact.
   - Keep any new `tests/test_*.py` passing `selftest.assert_privacy_clean(text, strict=True, allow_test_placeholders=True)` (note: files under `tests/` except `tests/fixtures/incidents/` allow test placeholders; `src/` and docs do not).

### Required Bilingual README Updates (`40 -> 41` modules + `research.py`)

Both READMEs are checked by `tests/test_readme_sync.py:217-236` (`_assert_inventory_count` requires **ALL** regex matches in each file to equal `len(MODULES)` — missing even one occurrence fails the test):

| File | Line | Current Text / Anchor | Wave 2 Update | Checked by Test? |
| --- | ---: | --- | --- | --- |
| `README.md` | L551 | `all **40 pure-stdlib modules**` | Update to `**41 pure-stdlib modules**` | YES (`r"([0-9]+) pure-stdlib modules\b"`) |
| `README.md` | L888 | `# 40 pure-stdlib modules bundled into ~/.local/bin/hflow` | Update to `41 pure-stdlib modules` | YES (`r"([0-9]+) pure-stdlib modules\b"`) |
| `README.md` | ~L899-L928 | `src/hflow/` tree listing | Add `  research.py             <concise verified role>` at its `MODULES` position | YES (`(?<![\w.-])[\w-]+\.py(?![\w.-])`) |
| `README.zh-CN.md` | L550 | `全部 **40 个纯标准库模块**` | Update to `**41 个纯标准库模块**` | YES (`r"([0-9]+) 个纯标准库模块"`) |
| `README.zh-CN.md` | L892 | `# 40 个纯标准库模块，单文件打包至 ~/.local/bin/hflow` | Update to `41 个纯标准库模块` | YES (`r"([0-9]+) 个纯标准库模块"`) |
| `README.zh-CN.md` | ~L903-L932 | `src/hflow/` tree listing | Add `  research.py             <简洁中文职责>` at matching position | YES (`(?<![\w.-])[\w-]+\.py(?![\w.-])`) |

---

## (b) Adding the `hflow research` CLI Command

### 1. Decide & Enforce the Worker Airlock Boundary (`contracts.py` & `cli.py`)

`src/hflow/contracts.py:184-232` partitions CLI commands between `CONTROL_PLANE_COMMANDS` (currently 37) and `WORKER_DATA_PLANE_COMMANDS` (currently 7). **Wave 2 must pick exactly ONE of these three mutually consistent designs:**

| Design Option | `contracts.py` (`L184-232`) | `cli.py` Guard (`L85`, `L5201`) | `skill/SKILL.md:55-57` & `rules/AGENTS.md:13-15` | `tests/test_skill_rules.py` | Prose Counts (`README*.md`) |
| --- | --- | --- | --- | --- | --- |
| **Option A: Control-plane only** (safest if `research` mutates config, promotes docs, or runs external tools) | Add `"research"` to `CONTROL_PLANE_COMMANDS` (`37 -> 38`). Leave `WORKER_DATA_PLANE_COMMANDS` at `7`. | No change needed to `{("board", "apply"), ("verdict", "compare")}`; pre-argparse rejects `research` with exit `3` regardless of flag order. | Add `` `research` `` to `- **禁用控制面**：...`. Leave `- **受控数据面**：...` and `- **禁用数据面子操作**：...` unchanged. | No change needed (reads `CONTROL_PLANE_COMMANDS` dynamically at `L84`). | `37 -> 38` blocked; data plane stays `7`. |
| **Option B: Pure worker data-plane** (only if **every** subcommand of `hflow research` is safe for `HFLOW_WORKER=1` bound to its run/project) | Add `"research"` to `WORKER_DATA_PLANE_COMMANDS` (`7 -> 8`). Leave `CONTROL_PLANE_COMMANDS` at `37`. | `check_worker_guard` allows all `research` subcommands for bound workers; enforce project/run scope & privacy checks inside handler. | Add each exact form (e.g., `` `hflow research add` ``, `` `hflow research list` ``) to `- **受控数据面**：...`. Leave `- **禁用控制面**：...` unchanged. | **Must update** `WORKER_FORMS` (`L37-40`) to match the exact set of `hflow research <action>` forms (`L75-79` checks both `forms == WORKER_FORMS` and `{form.split()[0] for form in forms} == WORKER_DATA_PLANE_COMMANDS`). | Control plane stays `37`; data plane `7 -> 8`. |
| **Option C: Split command** (like `board` / `verdict`: e.g., read/note subcommands allowed for Workers, init/prune/promote/config blocked) | Add `"research"` to `WORKER_DATA_PLANE_COMMANDS` (`7 -> 8`). Leave `CONTROL_PLANE_COMMANDS` at `37`. | **Must update BOTH** `cli.py:85` AND `cli.py:5201` (currently hardcoded `{("board", "apply"), ("verdict", "compare")}`) to include every denied `("research", "<action>")` pair; also extract a shared constant and beware `tail[0]` flag-before-action bypass at `L5201`. Include `"research"` in the action-extraction check at `cli.py:5202` (`if name in ("board", "verdict", "research")`). | Add allowed forms to `- **受控数据面**：...` AND add denied `research <action>` forms to `- **禁用数据面子操作**：...` (ending before `；`). | **Must update** `WORKER_FORMS` (`L37-40`) AND the hardcoded `{"board apply", "verdict compare"}` set at `tests/test_skill_rules.py:87`. | Control plane stays `37` top-level names (+ document blocked `research <action>`); data plane `7 -> 8`. |

> Note: In `tests/test_skill_rules.py:47-52`, `policy_entries()` parses each rule bullet line with regex `rf"^- \*\*{label}\*\*：([^。]+){suffix}"` and asserts:
> - **Exactly one** bullet line per label (`受控数据面`, `禁用控制面`, `禁用数据面子操作`).
> - **Zero duplicate** backticked entries on that line.
> - Every entry on `受控数据面` starts with `` `hflow ``.
> - For `禁用数据面子操作`, matching stops at the first `；` (`suffix="；"`), so keep denied subcommands strictly before `；`.
> - Both docs must still retain ``退出码为 `3` `` (`EXIT_FORBIDDEN`, `L89`).

### 2. CLI Parser & Unit Tests

- **`src/hflow/cli.py`**:
  - Import `research` alongside sibling modules (`L27-28`).
  - Add `_research_subparser(sub)` following `_sound_subparser` / `_prune_subparser` (`L821-867`, `L1353`) and invoke it inside `build_parser()` (`L932-1053`).
  - Add `cmd_research(args)`.
  - Ensure `research` does not clash with `board`/`verdict` guards or `WATCHDOG_INTERNAL_FLAG` (`L5172`).
- **`tests/test_cli_sound.py:658`**:
  - **MUST update** `self.assertEqual(len(top_choices), 43)` to `44` (otherwise `make test-l0` fails).
- **`tests/test_cli.py`**:
  - `test_worker_blocks_all_control_commands_before_parsing_or_side_effects` (`L72-88`): automatically covers Option A via `CONTROL_PLANE_COMMANDS`. For Option C, append `("research", "<blocked-action>")` to `extra` (`L73-77`) and add a flag-before-action test (`research --json <blocked-action>` -> `EXIT_FORBIDDEN`). For Option B or C, add round-trip worker data-plane tests alongside `test_worker_data_plane_round_trip` (`L113`).
- **`tests/test_bundler_and_opc.py:126`** (recommended):
  - Optionally add `"research"` to `for command in ("graph", "watch", "ui", "models", "selftest", "evolve"):` to verify the standalone bundled binary exposes `usage: hflow research` and enforces the chosen airlock contract.
- **If Wave 2 adds `hflow config set-research`** (optional):
  - Top-level count stays `44`, **but** `hflow config` subcommand count becomes `15 -> 16`.
  - `tests/test_readme_sync.py:88-108` enforces ALL of:
    1. `README.md` `## Reference` `| ... | \`hflow config\` | ... |` row (`L676`) and `README.zh-CN.md` `## 参考手册` row (`L682`) must list `set-research` — **caveat**: regex `r"`([a-z][a-z-]*)`"` extracts EVERY backticked lowercase/hyphen token in that cell, so do NOT add unrelated lowercase backticked words (like `` `auto` `` or `` `json` ``) to that cell.
    2. `README.md:345` (`15 config CLI subcommands` -> `16 config CLI subcommands`) and ALL occurrences matching `r"([0-9]+) config CLI subcommands"`.
    3. `README.zh-CN.md:342` (`15 个 CLI 子命令` -> `16 个 CLI 子命令`) and ALL occurrences matching `r"([0-9]+) 个 CLI 子命令"`.

### 3. Required Bilingual README & Skill/Rules Sync for `hflow research`

| File | Line | Current Text / Anchor | Wave 2 Update | Checked by Test? |
| --- | ---: | --- | --- | --- |
| `README.md` | L272 | `37 blocked control-plane names` / `7-command Worker data-plane allowlist` | Update numbers to match chosen Option A/B/C | **NO** (manual prose sync) |
| `README.md` | L274 | Airlock table command lists | Add `` `research` `` to blocked list (Option A), or data-plane list (Option B/C + blocked subcommands for Option C) | YES for Option A (`tests/test_readme_sync.py:188-199`); manual for B/C |
| `README.md` | L651 | `<summary><strong>All 43 CLI commands</strong></summary>` | Update to `All 44 CLI commands` (must remain **exactly one** match inside `## Reference`) | YES (`tests/test_readme_sync.py:69-86`) |
| `README.md` | ~L678 | Reference command table under `## Reference` | Add row containing `` `hflow research` `` and verified subcommands/flags | YES (`f"`hflow {cmd}`"` anywhere in file) |
| `README.zh-CN.md` | L52 | `**仅 7 条数据面命令**，**37 个控制面命令**` | Update numbers to match chosen Option A/B/C | **NO** (manual prose sync) |
| `README.zh-CN.md` | L272 | `共 37 个 \`CONTROL_PLANE_COMMANDS\`` / `完整 7 条 Worker 数据面许可名单` | Update numbers to match chosen Option A/B/C | **NO** (manual prose sync) |
| `README.zh-CN.md` | L274 | Airlock table command lists | Sync `` `research` `` identically to `README.md` | YES for Option A (`tests/test_readme_sync.py:188-199`); manual for B/C |
| `README.zh-CN.md` | L657 | `<summary><strong>全部 43 个 CLI 命令</strong></summary>` | Update to `全部 44 个 CLI 命令` (must remain **exactly one** match inside `## 参考手册`) | YES (`tests/test_readme_sync.py:69-86`) |
| `README.zh-CN.md` | ~L684 | Reference command table under `## 参考手册` | Add row containing `` `hflow research` `` and verified subcommands/flags | YES (`f"`hflow {cmd}`"` anywhere in file) |
| `README.zh-CN.md` | L932 | `cli.py                  统一 CLI 入口（43 条命令）与 HFLOW_WORKER=1 气闸` | Update `43 条命令` -> `44 条命令` | **NO** (manual prose sync) |
| `skill/SKILL.md` | L55-57 | `- **受控数据面**：`, `- **禁用控制面**：`, `- **禁用数据面子操作**：` | Update per Option A/B/C (plus concise usage docs where relevant) | YES (`tests/test_skill_rules.py:72-89`) |
| `rules/AGENTS.md` | L13-15 | `- **受控数据面**：`, `- **禁用控制面**：`, `- **禁用数据面子操作**：` | Update per Option A/B/C identically to `skill/SKILL.md` | YES (`tests/test_skill_rules.py:72-89`) |

---

## (c) New Env Vars (`HFLOW_RESEARCH_DIR`, `HFLOW_RESEARCH_CONTEXT`) & `config.json` / `.hflow/research.json`

### 1. Environment Variables

- **`src/hflow/contracts.py:271-332`**:
  - Define `ENV_HFLOW_RESEARCH_DIR = "HFLOW_RESEARCH_DIR"` and `ENV_HFLOW_RESEARCH_CONTEXT = "HFLOW_RESEARCH_CONTEXT"` in the appropriate block:
    - Put **user-configurable** override vars in lines `271-299` (alongside `ENV_HFLOW_HOME`, `ENV_HFLOW_VIEW`, `ENV_HFLOW_COMPUTE_POOL`).
    - Put **runtime-injected** worker/hook context vars in lines `325-332` (alongside `ENV_HFLOW_WORKER`, `ENV_HFLOW_RUN_ID`, etc.) if `hflow` injects them automatically.
- **Test-isolation harnesses (already safe — zero changes needed)**:
  - `scripts/check.py:145-150` strips every env var starting with `("HFLOW_", "HC_")`.
  - `tests/test_cli.py:42-44`, `tests/test_cli_evolve_loop.py:42`, and `tests/test_e2e_bundle_formations.py:53` all strip `HFLOW_*` prefixes.
  - Because both names start with `HFLOW_`, they are automatically isolated during staircase CI runs; avoid leaking `HFLOW_RESEARCH_CONTEXT` into unrelated tests by setting it only inside dedicated tests.
- **Documentation (`README.md:704-761` & `README.zh-CN.md:710-767`)**:
  - Add rows `` | `HFLOW_RESEARCH_DIR` | ... | `` and `` | `HFLOW_RESEARCH_CONTEXT` | ... | `` in **both** READMEs under `<details><summary><strong>Environment variables</strong></summary>` / `<details><summary><strong>环境变量</strong></summary>`:
    - Place user-configurable vars in the first table (`User-configurable variables` / `用户可配置变量`).
    - Place automatically injected vars in the second table (`Runtime-injected variables` / `运行时自动注入变量`).
    - Mirror the style of `HFLOW_WORKSPACE_HYDRATION` (`README.md:740`, `README.zh-CN.md:746`), which explicitly documents the paired `.hflow/hydrate.json` file and precedence rule (env var overrides repo config file).

### 2. Repo-Scoped `.hflow/research.json`

- Follows the existing `.hflow/hydrate.json` convention (`src/hflow/workspace_hydration.py:28`, documented at `README.md:199,740`, `README.zh-CN.md:197,746`, `skill/SKILL.md:255`).
- **Critical dirty-tree / closeout interaction**: Existing modules already ignore `.hflow/` paths during dirty-tree checks:
  - `src/hflow/qa_closeout.py:1485`: filters out `entry[3:].startswith(".hflow/")`.
  - `src/hflow/delivery.py:288,303,1322,2408`: ignores `.hflow` / `.hflow/` when parsing `git status --porcelain=v1` and committing dirty files.
  - Wave 2 must verify and document whether `.hflow/research.json` is intended to be committed (project-shared config) or gitignored (local state). Note that `delivery.py:2408` excludes `.hflow/` from auto-commit staging of dirty files.
- **README & Skill/Rules sync**:
  - Document `.hflow/research.json` schema, defaults, and precedence (`CLI flag > env var > .hflow/research.json > $HFLOW_HOME/config.json > built-in defaults`) in both `README.md` and `README.zh-CN.md` (alongside the env-var rows and any new research section).
  - Document the workflow in `skill/SKILL.md` (and concisely in `rules/AGENTS.md` if auto-routing/briefing injection changes).

### 3. Machine-Local `$HFLOW_HOME/config.json`

- **Hard test invariant — `tests/test_readme_sync.py:169-186` (`test_machine_local_execution_profile_schema`)**:
  - In `README.md` (`L764-846`, `<summary><strong>Machine-local <code>$HFLOW_HOME/config.json</code> schema</strong></summary>`) and `README.zh-CN.md` (`L770-852`, `<summary><strong>本机 <code>$HFLOW_HOME/config.json</code> 配置结构</strong></summary>`):
    - There must be **EXACTLY ONE** fenced ` ```json ... ``` ` block inside that `<details>` element. Do NOT add a second JSON example block inside the same `<details>` (put `.hflow/research.json` in its own `<details>` block if showing a JSON example!).
    - That JSON block must be strictly valid JSON (`json.loads` — no comments, no trailing commas).
    - `config["execution_profile"]` must continue to equal `contracts.DEFAULT_EXECUTION_PROFILE`.
    - `config["turbo"]` must continue to equal `contracts.execution_profile_config(config={})` minus `("profile", "local_only", "allow_fast_models")`.
- If Wave 2 adds a `"research": { ... }` key to `$HFLOW_HOME/config.json` (read via `contracts.load_user_config()`), add it to that single JSON block identically in **both** `README.md` and `README.zh-CN.md`, and keep `execution_profile` and `turbo` untouched.

---

## (d) `formal/`, `scripts/formal_check.py`, `Makefile`, and `.agents/skills/verify-herdr-flow-formal/SKILL.md` Compatibility

### 1. Compatibility Matrix with `tests/test_generalization_guard.py`

| Guard Test (`tests/test_generalization_guard.py`) | Exact Scan Scope | `src/hflow/research.py` | `formal/*` (TLA+/CFG/MD) | `scripts/formal_check.py` | `Makefile` | `.agents/skills/verify-herdr-flow-formal/SKILL.md` |
| --- | --- | :---: | :---: | :---: | :---: | :---: |
| `test_tracked_files_have_no_privacy_or_generalization_leaks` (`L61-71`) | ALL tracked + non-ignored untracked files via `git ls-files --cached --others --exclude-standard`, excluding `_BINARY_EXTS` & `dist/` | **SCANNED** (`strict=True, allow_test_placeholders=False`) | **SCANNED** (`strict=True, allow_test_placeholders=False`) | **SCANNED** (`strict=True, allow_test_placeholders=False`) | **SCANNED** (`strict=True, allow_test_placeholders=False`) | **SCANNED** (`strict=True, allow_test_placeholders=False`; `.agents/` is NOT gitignored) |
| `test_incident_fixtures_are_strictly_redacted` (`L74-84`) | `tests/fixtures/incidents/*.json` (`>= 3` files) | N/A | N/A | N/A | N/A | N/A |
| `test_src_modules_are_stdlib_only` (`L86-107`) | `src/hflow/*.py` only (AST import scan vs `sys.stdlib_module_names \| {"tomllib", "hflow"} \| local_stems`) | **SCANNED** (hard fail on 3rd-party imports) | N/A | Outside scan scope; **keep stdlib-only** per repo policy | N/A | N/A |
| `test_bundle_modules_complete` (`L109-121`) | `scripts/build.py:MODULES` vs `src/hflow/*.py` | **SCANNED** (must be in `MODULES`) | N/A (not bundled) | N/A (not bundled) | N/A | N/A |
| `test_no_shell_timeout_binary_in_src` (`L123-134`) | `src/hflow/*.py` only (`subprocess.{run,Popen,check_output,check_call}(["timeout", ...])`) | **SCANNED** (use `timeout=` kwarg) | N/A | Outside scan scope; **still use `timeout=` kwarg** (macOS portability) | N/A | N/A |
| `test_all_headless_subprocess_calls_bind_stdin_or_input` (`L181-204`) | `src/hflow/*.py` only (`subprocess.run`/`Popen` lacking `stdin`, `input`, or `**kwargs`) | **SCANNED** (hard fail unless `stdin=subprocess.DEVNULL` or `input=...`) | N/A | Outside scan scope; **still bind `stdin=subprocess.DEVNULL`** so TLC/Java never hangs headless CI or workers | N/A | N/A |

### 2. Exact Strict Privacy Rules (`selftest.assert_privacy_clean` at `src/hflow/selftest.py:156-430`)

Every new file outside `tests/` — including TLA+ specs/comments, TLC `.cfg` files, formal verification docs, `scripts/formal_check.py`, `Makefile`, `.agents/skills/verify-herdr-flow-formal/SKILL.md`, and `docs/research/**` — is evaluated with `strict=True, allow_test_placeholders=False`. Forbidden patterns:

1. **Home paths (`_HOME_PATH_SCAN_RE`, `L233`)**: POSIX macOS/Linux home directory prefixes or Windows user-profile prefixes preceded by start-of-line or `[\s"'=:(]`. **Zero placeholder exemptions** (even generic names like `worker`, `user`, `alice`, `bob`, `demo`, `ci` fail when `allow_test_placeholders=False`). Use `$HOME`, `~`, `<HOME>/<PATH>`, or repo-relative paths!
2. **Private / Tailscale IPs (`_PRIVATE_IP_RE`, `L239`)**: RFC 1918 (`10.*`, `192.168.*`, `172.16–31.*`) and CGNAT/Tailscale (`100.64–127.*`). Use loopback `127.0.0.1` or RFC 5737 docs IPs (`192.0.2.x`, `198.51.100.x`, `203.0.113.x`) without `user@` prefix.
3. **Internal domains (`_INTERNAL_DOMAIN_RE`, `L247`)**: `*.ts.net`, `*.internal`, `*.corp`, `*.lan`.
4. **Personal host aliases (`_HOST_ALIAS_RE`, `L251`)**: Dynamically built list of machine/jumpbox aliases in `selftest.py:251-255` (case-insensitive word match). Never embed real machine or jumpbox names in examples or comments.
5. **SSH `user@ipv4` (`_SSH_USER_IP_RE`, `L257`)**: With `strict=True` and `allow_test_placeholders=False`, **any** `user@a.b.c.d` (including `127.0.0.1` and RFC 5737) fails!
6. **Webhooks & credential URLs (`_WEBHOOK_RE`, `L260`; `_CRED_URL_RE`, `L270`)**: Feishu/Slack/Discord webhook URLs and `http(s)://user:pass@host`.
7. **Secrets & bearer tokens (`_SECRET_TOKEN_RE`, `L271`; `_BEARER_RE`, `L288`)**: Cloud/API/PAT token prefixes above minimum length and `Bearer <16+ token chars>`. Use `<REDACTED_SECRET>` or `<TOKEN>`.
8. **Private gateway model prefixes (`_GATEWAY_MODEL_RE`, `L302`)**: `<prefix>/<family>/<model>` where `<prefix>` is not in `_PUBLIC_MODEL_PROVIDERS` (`selftest.py:171-204`). Even generic prefixes (`gateway`, `proxy`, `example`, `acme`) fail when `allow_test_placeholders=False`.
9. **Non-safe emails (`_EMAIL_RE`, `L301`, active because `strict=True`)**: Only domains in `_SAFE_EMAIL_DOMAINS` (`example.com`, `example.org`, `example.net`, `example.test`, `example.invalid`, `localhost`, `users.noreply.github.com`) pass.

### 3. `.gitignore`, Bundler, `Makefile`, and CI Details

- **`.gitignore` (currently 11 lines)**: Add TLC/Java artifacts (`formal/states/`, `formal/*.dump`, `formal/*_TTrace_*`, `*.jar`, `*.class`, `metadir/`) so untracked solver outputs are never scanned as UTF-8 text by `test_generalization_guard.py:_repo_text_files()` (lines `20-47`).
- **`scripts/formal_check.py`**:
  - Run TLC inside a `tempfile.TemporaryDirectory()` (`-metadir`) and pass `stdin=subprocess.DEVNULL` and explicit `timeout=` to every `subprocess.run`.
  - Keep pure Python 3.10+ stdlib.
  - Handle missing `java` / `tla2tools.jar` cleanly (explicit `SKIP` / informative non-hanging exit contract, never auto-download unsigned binaries or mutate host homes).
- **`scripts/build.py` & `tests/test_bundler_and_opc.py`**:
  - `build.py` bundles **only** `src/hflow/{name}.py` for `name in MODULES` plus `BUNDLED_ASSETS` (`assets/cow-mooing.wav`). It does **NOT** bundle `formal/`, `scripts/formal_check.py`, or `.agents/skills/verify-herdr-flow-formal/SKILL.md`.
  - `build.py:381-395` installs **only** `skill/SKILL.md` (to `~/.agents/skills/herdr-flow/SKILL.md` and `~/.gemini/skills/herdr-flow/SKILL.md` if `~/.gemini/skills` exists) and `rules/AGENTS.md` (to `~/.gemini/config/plugins/herdr-flow/rules/AGENTS.md`), validated by `tests/test_bundler_and_opc.py:236,384,399`.
  - `.agents/skills/verify-herdr-flow-formal/SKILL.md` is a **repo-local skill** — it is NOT auto-synced by `build.py --install`. Document that explicitly in README/docs if Wave 2 wants users to invoke it.
- **`Makefile` (currently 28 lines) & both READMEs**:
  - `.PHONY` (`Makefile:3`) currently lists: `test-l0 test-l1 test test-l2 build install release ci`.
  - When adding formal target(s) (e.g., `formal-check`): update `.PHONY`, add the target, and sync **both** READMEs:
    - `README.md:935` (`Makefile                  test-l0 · test-l1 · test · test-l2 · build · install · release · ci`) and Make table (`L940-947`).
    - `README.zh-CN.md:939` (`Makefile                  test-l0 · test-l1 · test · test-l2 · build · install · release · ci`) and Make table (`L944-951`).
    - Also add `formal/` and `scripts/formal_check.py` (and `.agents/skills/verify-herdr-flow-formal/SKILL.md` if shipped) to the `Repository layout` tree (`README.md:933`, `README.zh-CN.md:937`).
- **`.github/workflows/ci.yml` (currently 61 lines)**:
  - Stock `ubuntu-latest` / `macos-latest` jobs install only Python 3.10/3.12/3.13 and Node 20 — **no Java / `tla2tools.jar`**. Either keep `formal-check` as an optional/separate job that installs Temurin Java + pinned verified `tla2tools.jar`, or have L0/L1 tests skip gracefully when TLC is absent.
- **`pyproject.toml` (currently 16 lines)**:
  - Single-file bundled distribution (no package file list / `MANIFEST.in`); no inventory update required.

---

## Wave 2 Pre-Closeout Verification Checklist

Run these targeted checks before opening closeout / delivery:

```bash
# 1. Exact inventory, README sync, Skill/Rules contract, privacy & stdlib guards
PYTHONPATH=src python3 -m unittest \
  tests.test_readme_sync \
  tests.test_skill_rules \
  tests.test_generalization_guard \
  tests.test_cli_sound.CliConfigSetSoundTests.test_parser_subcommand_json_top_level_count_and_worker_airlock \
  tests.test_sre_contracts.SreBundleOrderTests \
  tests.test_ui_verify_skydive.BundleTests \
  tests.test_ui_verify_koto.BundleTests \
  tests.test_ui_verify_koto.CheckRegistryTests

# 2. Full staircase + standalone bundle verification (at integration/closeout stage, not per shard)
python3 scripts/check.py --tier all --jobs 4 --build-verify
```

### Quick Sign-Off Matrix

- [ ] `src/hflow/research.py` added to `scripts/build.py:MODULES` in topological import order (`__init__` first, `cli` last), stdlib-only, no shell `timeout`, every `subprocess.run`/`Popen` binds `stdin=subprocess.DEVNULL` or `input=...`.
- [ ] `README.md` (`L551`, `L888`, tree) and `README.zh-CN.md` (`L550`, `L892`, tree) updated from `40` to `41` modules and list `research.py`.
- [ ] `hflow research` placed consistently in `contracts.py` (`CONTROL_PLANE_COMMANDS` vs `WORKER_DATA_PLANE_COMMANDS`), `cli.py:85,5201` (if Option C split), `skill/SKILL.md:55-57`, `rules/AGENTS.md:13-15`, and `tests/test_skill_rules.py:37-40,87` (if Option B/C).
- [ ] Top-level CLI count updated `43 -> 44` in `README.md:651`, `README.zh-CN.md:657`, `README.zh-CN.md:932`, AND `tests/test_cli_sound.py:658`.
- [ ] Airlock prose counts (`37` / `7`) synced in `README.md:272` and `README.zh-CN.md:52,272`, plus `hflow research` documented in airlock list and `## Reference` / `## 参考手册` tables.
- [ ] If `hflow config set-research` is added: `config` subcommand count updated `15 -> 16` in `README.md:345`, `README.zh-CN.md:342`, and both `hflow config` reference rows (with no stray backticked lowercase tokens).
- [ ] If `src/hflow/ledger.py` adds any table: `20` table counts (`README.md:51,246,265,898`, `README.zh-CN.md:51,246,265,899`) and table names updated in both READMEs.
- [ ] `HFLOW_RESEARCH_DIR` and `HFLOW_RESEARCH_CONTEXT` added to `contracts.py` and both READMEs' Environment variables tables (matching user-configurable vs runtime-injected classification), alongside `.hflow/research.json` precedence and dirty-tree (`qa_closeout.py:1485`, `delivery.py:288,303,1322,2408`) behavior.
- [ ] `$HFLOW_HOME/config.json` `<details>` block in both READMEs keeps **exactly one** valid JSON block preserving `execution_profile` and `turbo` defaults.
- [ ] `formal/`, `scripts/formal_check.py`, `Makefile`, and `.agents/skills/verify-herdr-flow-formal/SKILL.md` pass `assert_privacy_clean(..., strict=True, allow_test_placeholders=False)`; TLC scratch artifacts are gitignored / written to temp `-metadir`; `scripts/formal_check.py` is stdlib-only and binds `stdin=subprocess.DEVNULL` + `timeout=`.
- [ ] `Makefile` targets and repo layout trees updated identically in `README.md:933-947` and `README.zh-CN.md:937-951`.
- [ ] Any new L0 test targets appended at the **end** of `scripts/check.py:TIERS["l0"]` (never splitting Skydive/Koto).
