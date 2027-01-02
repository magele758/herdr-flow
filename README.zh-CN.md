<p align="center"><a href="README.md">English</a> | <strong>简体中文</strong></p>

<h1 align="center">herdr-flow (<code>hflow</code>)</h1>

<p align="center">
  <strong>把一群异构 Coding Agent，带成一支纪律严明的工程团队。</strong><br/>
  Codex、Claude、Cursor、Grok、OMP、AGY 在同一套持久化 SQLite WAL 底座上赛马、接力、结对、拆解、审计；<br/>
  每次交接都钉在冻结的 SHA 上，按 run 收尾默认先出计划、再显式落地。
</p>

<p align="center">
  <a href="https://github.com/magele758/herdr-flow/actions/workflows/ci.yml"><img alt="Staircase CI" src="https://github.com/magele758/herdr-flow/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Version 3.0.0" src="https://img.shields.io/badge/version-3.0.0-2f81f7">
  <img alt="Python 3.10+ POSIX" src="https://img.shields.io/badge/python-3.10%2B%20(macOS%2FLinux)-3776ab">
  <img alt="零运行时依赖" src="https://img.shields.io/badge/runtime%20deps-0-2ea043">
  <img alt="单文件分发" src="https://img.shields.io/badge/ships%20as-one%20file-8957e5">
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-eab308"></a>
</p>

<p align="center">
  <a href="#why">为什么</a> ·
  <a href="#sixty-seconds">60 秒速览</a> ·
  <a href="#formations">五种队形</a> ·
  <a href="#substrate">底座与气闸</a> ·
  <a href="#surfaces">实时可视化</a> ·
  <a href="#platform">平台能力</a> ·
  <a href="#quick-start">快速开始</a> ·
  <a href="#reference">参考手册</a>
</p>

---

`hflow` 是面向 macOS / Linux 上异构 Coding Agent CLI 的本地优先编排控制面。你（或替你统筹的主控 Agent）选定一种**队形**，其余交给 `hflow`：冻结基线 commit，为每个 Worker 派发书面简报与受控工作区（默认独立 git worktree，路径互斥时可选共享工作区；默认 `hidden` 后台运行不抢焦点），运行统一的硬验收 `verifyCommand`，再引入**另一个模型族**以只读身份复核；全过程落入 **20 张表**的 SQLite WAL 账本，并在 Herdr Desktop、终端或本机浏览器中实时投影 Pipe 与 DAG。v3 中 `closeoutPolicy.mode` 与自主交付级别默认均为 `manual`：按 run 执行 `hflow closeout --run "$RUN_ID"` 会先预览计划，只有在显式加 `--apply`（或启用自动收尾策略）时才改动 Git 分支或创建 PR；启用 `judge` / `strict` 自主交付后，可通过 `hflow deliver --run "$RUN_ID"` 由异构高档 Release Judge 与确定性 Python 安全护栏按仓库标准完成落地。

纯 **Python 3.10+ 标准库** 实现（零第三方运行时依赖；依赖 POSIX `fcntl` 文件锁），构建后只有**一个独立可执行文件**（`~/.local/bin/hflow`）。

<a id="why"></a>

## 为什么是 herdr-flow

单个 Agent 等于自己出题、自己阅卷；临时多开终端往往换来合并冲突、基线分叉和滚动即逝的上下文；单一厂商的 Swarm 依然共享同一模型族的盲区。`hflow` 把「多 Agent 协作」变成一套可重复、可追溯的工程流程：

| 维度 | 单 Agent | 临时多开终端 | 单厂商 Swarm | **herdr-flow (`hflow`)** |
| :--- | :--- | :--- | :--- | :--- |
| **模型与 CLI 异构** | 1 个 CLI、1 个模型族 | 人工切换 | 绑定单一厂商池 | **6 款 Coding CLI**（`codex`、`claude`、`cursor-agent`、`grok`、`omp`、`agy`）真正跨模型族赛马与盲审 |
| **多方案探索** | 每次只赌一种思路 | 开 N 个窗口人工比 diff | 扁平任务队列 | `race`：同一冻结 SHA 并行 **2–16** 路异构候选 → `Best` / `unique_pass` / `no_best` |
| **谁来评判结果** | 作者本人 | 谁盯着屏幕谁说了算 | 同族模型自评 | 配置的硬验收 `verifyCommand` 优先，再由**另一模型族**只读审计 |
| **并行施工** | — | 合并时才发现冲突 | 靠提示词软约束 | 契约桩先行的 **`FIRST_COMPLETED` 流式 DAG**，自动交接上游结果，跨配额桶复用 Runner，适合拆 **4–16** 路。单机默认 **16** 路 / Turbo 本机默认 **32** 路，钳制在 **1–64**。Turbo 的内部多 Agent 指令也覆盖 `simple` 任务与全深度审计。 |
| **局部卡死破局** | 盲目重试 | 整批推倒重来 | 全局重跑 | 同错指纹触发 `escalation.triggered`，主控**只把卡住的分片**切为 `pair` 或 `race` 攻坚 |
| **会话与配额上限** | 从头再来 | 手动复制粘贴摘要 | 状态易失 | 启动期与运行中即时识别配额/额度耗尽（`quota_exhausted`），自动切换到另一健康 Runner（**跨配额桶**优先于同桶，桶外先同档位再相邻档位，仅无跨桶候选时回退同桶；保持严格跨模型族异构与工作区进度）；`relay` 发布不可变 `Next` 检查点（单次消费 CAS），`hflow run --from-next` 无缝续跑 |
| **权威状态存储** | 对话上下文 | 终端屏幕 | 私有云端状态 | **20 张表的 SQLite WAL 账本**（事件、任务板、Claim、检查点、SHA-256 Manifest、验测缓存、判决、遥测、故障域与交付记录） |
| **Worker CLI 边界** | 无限制调用 | 可能递归派工 | 软性提示词 | `HFLOW_WORKER=1` CLI 气闸：**仅 8 条数据面命令**，**37 个控制面命令**（及 5 个禁用数据面子操作）在**参数解析前**即以退出码 `3` 拦截 |
| **合入落地** | 手工 | 手工 | 往往自动提交 | v3 默认 `manual` 收尾：`hflow closeout --run "$RUN_ID"` 先看计划，`--apply` 才落地；启用 `judge` / `strict` 时可经 `hflow deliver` 由异构高档 Release Judge + Python 确定性安全护栏自主落地，撞红线发 Inbox 决策卡升级人工 |

<a id="sixty-seconds"></a>

## 60 秒看懂一次完整的多 Wave 协作

下面是一段示意性的多 Wave 主控交付流程：让多路异构 Agent 合力交付一个新子系统，同时全程有据可查、绝不失控。每一波（Wave）就是一次原子队形执行；波间**只**通过不可变证据衔接（冻结 `SHA`、`Next` 检查点 ID 或 `Verdict` ID），`GraphSnapshot v1` 会自动把整条 Pipe 串起来。

```mermaid
flowchart LR
    W0["Wave 0 · 主控<br/>落契约桩<br/>跑绿基线"]
    W1["Wave 1 · race 赛马<br/>3 路异构候选<br/>硬验收 + 异族审计"]
    W2["Wave 2 · decompose（worktree）<br/>16 路 DAG 分片并行"]
    ESC{{"escalation.triggered<br/>shard-07 重试后<br/>再撞同一错误指纹"}}
    W3["Wave 3 · pair 结对<br/>Driver + Navigator<br/>只攻 shard-07"]
    REINT["回流集成与全量验收<br/>合并 15 个健康分片 + shard-07<br/>（可内置集成 uiVerify）"]
    W4["Wave 4 · audit 审计<br/>分离式跨族只读盲审"]
    CO["closeout<br/>先看计划，再 --apply"]

    W0 -- "基线 SHA" --> W1
    W1 -- "验收通过的 Best SHA" --> W2
    W2 -.-> ESC
    ESC -.-> W3
    W3 -- "修复后分片 SHA" --> REINT
    W2 -- "15 个已验收分片" --> REINT
    REINT -- "集成 SHA" --> W4
    W4 -- "pass 判决" --> CO
```

```bash
# 示意性多 Wave 主控编排脚本（假设已在仓库外的 /tmp/ 下备好对应 spec 文件）。
set -euo pipefail

# Wave 0 —— 主控先落可编译的契约桩，提交一个干净跑绿的基线。

# Wave 1 —— 赛马：同一冻结基线拉起 3 路异构候选。
# 校验 ok == true 后取顶层 subject_sha（涵盖 QA 返修后的最新提交，图谱血缘同样优先该字段）。
RACE_OUT=$(hflow race --spec-file /tmp/race.json --json)
BEST_SHA=$(printf '%s' "$RACE_OUT" | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d.get("ok") and d.get("subject_sha"), d.get("reason")
print(d["subject_sha"])
')

# Wave 2 —— 以 worktree 隔离拆解为 16 路契约优先 DAG 分片。
# 若 15 片通过、shard-07 重试后仍撞同一错误指纹，run 以 failed 退出，
# 同时 15 个已合并的健康分片仍保留在 PARTIAL_SHA。
DECOMPOSE_RC=0
DECOMPOSE_OUT=$(hflow decompose --spec-file /tmp/decompose.json --target-sha "$BEST_SHA" --json) || DECOMPOSE_RC=$?
PARTIAL_SHA=$(printf '%s' "$DECOMPOSE_OUT" | python3 -c '
import json, sys
d = json.load(sys.stdin)
if not d.get("ok"):
    assert d.get("reason") == "shards_failed" and "shard-07" in (d.get("failed_tasks") or {}), d
print(d["subject_sha"])
')

# Wave 3 —— 主控只对卡住的 shard-07 发起 pair 攻坚，15 个健康分片成果完整保留；
# 如需在交付 worktree 上做单测后录像验证，可在 /tmp/shard-07-pair.json 中配置 uiVerify。
PAIR_OUT=$(hflow pair --spec-file /tmp/shard-07-pair.json --target-sha "$PARTIAL_SHA" --json)
read -r LAND_RUN INTEGRATION_SHA < <(printf '%s' "$PAIR_OUT" | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d.get("ok") and d.get("status") == "awaiting_closeout", d
print(d["run_id"], d["subject_sha"])
')

# Wave 4 —— 对冻结的集成 SHA 执行独立跨族只读盲审。
# 在 set -e 下，验收或盲审失败会以非零退出并阻断下方收尾。
hflow audit --spec-file /tmp/audit.json --target-sha "$INTEGRATION_SHA" --json >/dev/null

# 收尾 —— 先对待落地 run 预览计划，核对无误后再显式 --apply 落地。
hflow closeout --run "$LAND_RUN"
hflow closeout --run "$LAND_RUN" --apply
```

与此同时，`hflow graph`（以及 Herdr Desktop 面板和 `hflow ui`）会根据 `--target-sha`、`--from-next`、`--mainline-verdict` 自动推导跨波 Pipe 血缘，无需额外 `--pipe` 参数（`manual` 收尾策略下待落地的成功 run 状态显示为 `awaiting_closeout`）：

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

这里**刻意不设 `wave` 命令，也没有刚性的流水线 DSL**。多波次编排策略留在外层主控（人，或遵循 [`skill/SKILL.md`](skill/SKILL.md) 的 Agent），`hflow` 专注把五种原子队形与持久化交接底座做到极致。

<a id="formations"></a>

## 五种队形，一张决策表

按**主要交付目标**选队形。只有下面五种提供独立快捷命令；`auto`（自动路由）与 `solo`（单 Worker 执行）位于统一入口 `hflow run --mode auto|solo` 之下，并非顶层子命令。

| 当你需要…… | 队形 | 快捷命令 | 核心机制 | 完成证据 |
| :--- | :--- | :--- | :--- | :--- |
| 试探多条技术路线并择优 | **race 赛马** | `hflow race` | 冻结基线、独立 worktree、异构候选、同一硬验收 + 跨族盲审 | `Best` / `unique_pass` + 亚军引用笔记 |
| 跨会话、跨天接续长工程 | **relay 接力** | `hflow relay` | 不可变 `NextCheckpoint`、单次消费 CAS 续跑 | 检查点消费记录 + 续作验收（或达上限 `paused`） |
| 两个脑子紧咬一个疑难瓶颈 | **pair 结对** | `hflow pair` | 写范围 Driver + 跨族只读 Navigator，持久化 `@mention` 往返 | 共识通过，或死锁退出并落 `Next` |
| 多模块并行施工或并行调研 | **decompose 拆解** | `hflow decompose` | 契约桩先行、事件驱动 `FIRST_COMPLETED` 流式 DAG、自动上游交接、互斥 `shared` 或独立 `worktree` | 任务板全数验收 + 集成验收通过 |
| 独立核实某个冻结提交 | **audit 审计** | `hflow audit` | 冻结 SHA（或干净 `HEAD`）、隔离只读验证与审计 | 通过判决及可选 `verdict compare` 结论 |

<details>
<summary><strong>race 赛马</strong> —— 同基线异构并行探索，硬验优先择优</summary>

- 从同一冻结 `base_sha` 拉起 **2–16** 路候选（默认 **3** 路），各占一个独立 git worktree；默认每个真实模型族只出一路，并在 Balanced 与 Turbo 档下均按生效 `model_stack.tiers` 顺位且优先选择健康 Runner（非显式指定的经验降级槽位下沉到健康槽位之后）；`--allow-same-family` 可放宽候选去重（审计仍保持跨族）。
- 每路候选执行同一条 `verifyCommand`，通过后再由跨模型族只读审计员打分。候选必须**同时通过硬验收（`verification.passed`）与审计判决**才能入围。通过的候选判决仍保留非阻断建议。审计同分时，优先比较建议数量，再比较 Runner 档位和可靠度，建议越少排名越靠前。
- 产出三种结果：`Best`（≥ 2 路入围按分择优）、`unique_pass`（仅 1 路入围）、`no_best`（0 路入围）。存在亚军时，主控笔记会记录亚军的 Runner、假设、摘要、分支与 `git diff <base> <sha>` 比对命令。
- 支持在胜者上继续衔接：`--post-mode audit` 追加独立复审（优先选择不同于候选审计员的模型族，无其它健康模型族时才复用）；`--subtasks-file` 直接以胜者工作区为起点拆解施工。

</details>

<details>
<summary><strong>relay 接力</strong> —— 跨会话传递不可变接力棒</summary>

- Worker 通过 `hflow note next` 发布 `NextCheckpoint`：`snapshot_sha`、已完成/待完成项、已证伪死胡同、已通过测试与下一棒指令。
- 每个检查点按 ID 不可变，且仅能通过 CAS 消费一次（重复消费触发 `LedgerConflictError`，退出码 `6`）。
- 新会话通过 `hflow run --from-next "$CHECKPOINT_ID"` 续接，下一棒直接从冻结的 `snapshot_sha` 切出工作树。若达到 `max_relays` 仍未 `done=true`，会以退出码 `0` 返回 `ok=true`、`passed=false`、`status="paused"` 与最新 `Next` ID 供后续续跑。

</details>

<details>
<summary><strong>pair 结对</strong> —— 常驻 Driver 编码 + 跨族只读 Navigator 评审</summary>

- 拥有写范围的 **Driver** 在独立 worktree 中迭代；来自另一模型族的 **Navigator** 在分离式只读克隆中审阅每个快照（若无常驻 Navigator 会话提交判决，则自动回退到无头只读审查）。
- 双方通过持久化 `@mention` 往返（`hflow mention` + `hflow wait --for mention`），受 `max_pair_cycles`（默认 `4`）和 `pair_timeout_secs`（默认 `1200`）约束。
- 同错指纹检测死锁：连续撞上相同错误指纹即以 `pair_deadlock` 停下，并生成未完成的 `Next` 检查点供主控接管或升级为 `race`。

</details>

<details>
<summary><strong>decompose 拆解</strong> —— 契约优先流式 DAG 任务板，推荐 6–16 路并发（单机最高 64 路）</summary>

- **事件驱动 `FIRST_COMPLETED` 流式 DAG 流水线**：子任务声明 `depends_on`、`allowed_paths`、`runner_hint`、`required_checks` 与 `priority`。在 `worktree` 模式下，上游分片一完工并通过 `required_checks` 即合入集成工作树、标记 `accepted` 并**立刻解锁下游就绪分片**，无需等待同批最慢分片；失败分片的隔离重试与 `shared` 模式下的分片自检/重试亦并发执行。
- **自动上游交接与防踩踏协作边界**：上游分片验收合入后，调度器自动将其已合入 SHA、`changed_files`、已登记 `artifacts` 与最近 2 条 `hflow note add` 交接笔记注入下游简报；同时自动注入同 run 兄弟分片的 `allowed_paths` 写边界以防跨分片踩踏，并引导 Worker 完工前写简短交接笔记。
- **跨配额桶负载均衡、耗时感知路由与本地优先**：调度结合历史耗时、任务复杂度与经验可靠度（`rank_runners_by_latency_and_complexity`）及活跃并发/配额桶动态分配 Runner（高吞吐槽位跨多路并发复用，健康 Runner 排在经验降级 Runner 之前，同负载时按 `model_stack.tiers` 配置顺位择优），中大型多模块任务推荐拆为 **6–16** 路（总体 **4–16** 路）；单机默认 **16** 路并发（Turbo 档本地默认 **32** 路），可通过 `HFLOW_MAX_CONCURRENT_JOBS`、`default_max_concurrent` 或按主机 `machine_concurrency` 调整，单机钳制在 **1–64**。`balanced` 与 `turbo` 默认均保持本地优先（`target_host="auto"` 不自动溢出 Coding Agent 到远端，除非显式传非本机 `--host` 或启用 `fleet.allow_remote_spillover=true`；显式启用溢出时才累加在线主机槽位）。隔离 `decompose`（`>= 4` 分片）在 `>= 75%` 分片合入后，若最后残余分片超 `2×` 中位耗时（且 `>= HFLOW_STRAGGLER_MIN_SECS`，默认 `60s`）且尚无本地提交，可触发轻量异构热备对冲并严格过质量门禁。
- **宿主原生内部多 Agent 自适应协作**：均衡档对非 `simple` 的非 mock 任务按复杂度注入适配各 CLI 的内部多 Agent 指令；Turbo 按复杂度与角色自适应调控（`simple` 0–2、`medium` 2–4、`complex` 3–4 / 最高 4–8，只读审计员在全深度审计下限制为 0–2 路避免 900s 审计超时）。两个档位均可通过 `HFLOW_INTERNAL_MULTI_AGENT=0` 关闭注入。
- **隔离语义差异**：`worktree` 模式下各分片隔离施工，只有验收通过的分片才会并入集成工作树；`shared` 模式在校验并行写路径互斥后直接写入集成工作区（并在分片自检前对整棵脏树打快照，不会自动回滚失败分片的改动）。`check_shard` 验收克隆会按任务板组件级 `allowed_paths` 规则（`_ScopePattern.matches_path`，同时支持整仓范围 `["."]`、`["./"]` 与归一化 `[]`，原始 NUL 分隔文件名不做去空白处理，默认跳过 `.hflow`、`.agent-state`、`__pycache__`、`.pytest_cache`、`node_modules`、`.venv`、`venv`、`.tox`、`.mypy_cache`、`.ruff_cache`、`.nox`，除非显式指定，并带路径越界与含 `.git` 目标检查的符号链接逃逸防护）镜像 `.gitignore` 产物；存在镜像或源仓库符号链接产物时强制本地无缓存验收（`force_local=True`、`use_cache=False`）。同一提交上的连续 `required_checks`（多于 1 条命令）会关闭单步 `verify_cache`（`use_cache=False`）并在单个持有的计算槽位内顺序执行（`ComputePool.run_command_sequence` / `ResourceManager.run_verification_sequence`），步骤间不做 `git clean`，遇首个非通过步骤（含远端写日志失败或 `subject_sha` 不匹配）立即中止且整体 `verify_passed` 绝不掩盖前置错误，远端故障转移或回退本机时从首条命令重跑（失败目标优先复测命中 `index > 1` 时亦先执行前置构建命令）。隔离 worktree 与分片验收克隆会用写时复制水合被 git 忽略的依赖（含 monorepo `node_modules` 及符号链接依赖源）和编译产物（`dist/`、`build/`、`out/`、`.next/`、`*.tsbuildinfo`）：macOS 为 APFS clonefile，Linux 为 reflink，并自动重写仓内相对 workspace 与 `.bin/*` 符号链接使 monorepo 包在隔离 worktree 内直接可用。没有写时复制的文件系统上，依赖回退为符号链接，产物回退为有界复制。水合完成后执行轻量预检与自动修链（`preflight_hydrated_workspace`），在 Worker 开写前暴露或修复缺失的依赖/工具链链接（记录 `warnings`/`repaired_links`）。水合路径保持被忽略，因此后续写入留在工作区且 `git status` 干净。用 `HFLOW_WORKSPACE_HYDRATION=auto|cow|symlink|copy|off` 或可选的 `.hflow/hydrate.json` 控制。
- **分片作用域 `repo_rules` 简报**：`decompose` 中非只读 Worker 分片（不含 `integrator`、`auditor`、`judge`）启用 `shard_scoped=True`，保留编码/安全约束并注入 `SHARD_SCOPE_TEST_CONSTRAINT`，同时剥离仓库级验收标准、额外验收命令与简报块，将全仓测试、构建与评估收敛到集成/QA/`closeout`/`deliver` 阶段；`integrator`、`auditor`、`judge` 与非 `decompose` 队形仍接收完整仓库规则。
- 启用 `qaPolicy.enableAutoEscalation`（默认 `true`）时，失败分片会并发发起一次同 Runner 隔离重试（携带错误反馈）；若重试再次命中**相同错误指纹**，则发出 `escalation.triggered`（`next_mode=pair`），由外层主控只对这一片局部变阵。

</details>

<details>
<summary><strong>audit 审计</strong> —— 冻结提交的隔离式只读盲审</summary>

- 对显式 `targetSha` 进行审计；未指定时冻结已提交的干净 `HEAD`（自动排除工作区未提交脏文件）。硬验收运行在钉死 `subject_sha` 的分离克隆中，只读审计 Agent 运行在独立临时 worktree 中。
- 整体 `ok`/`passed` 要求同时满足硬验收通过（`verify_passed`）与审计判决通过（省略 `verifyCommand` 时仍可产出审计判决，但 `verify_passed` 为 `false`）。Code blind-audit 按 P0 红线校准：仅经证据确认的 P0 严重缺陷可阻断 PASS；P1/P2（包括极端对抗环境下的建议性发现）只作建议并可适度扣分，不能单独否决 PASS。结构化评分提供四个子分：`correctness`、`architecture`、`edge_cases`、`tests`；新增字段与旧版 verdict JSON 向后兼容，缺失的子分不使旧判决失效。超大差异（总计超过 3,000 行或单文件超过 1,500 行）仅发出非阻断的拆分 PR 提示，不作为 PASS 否决条件。
- 增量复审使用 `--incremental-from <sha>` 与 `--prior-verdict <id>`；审计会自动加载前次判决的 `prior_defects`，并从指定 SHA 起检查变更。QA 的 `qa_round>=2` 自动进行增量重审；内置 QA 与重复外层审计调用在连续 2 轮不收敛后均会结构化返回 `needs_human_triage` 并提前停止，避免无效循环。
- 可在 `hflow audit` 中传 `--mainline-verdict` 自动比对，或单独执行 `hflow verdict compare --run "$RUN_ID" --audit "$AUDIT_ID" --against "$MAINLINE_ID"` 在相同 `subject_sha` 与 `criteria_rev` 上得出 `match_pass`、`match_fail`、`mismatch`、`stale` 或 `inconclusive`。

</details>

### 多 Wave 编排剧本

以下五套实战剧本随 [`skill/SKILL.md`](skill/SKILL.md) 提供（[`rules/AGENTS.md`](rules/AGENTS.md) 则提供精炼的主控路由与 Worker 边界规则）。Worker 绝不自行开启下一波；每波结束，主控先核对实际产出的冻结 SHA、文件路径与验收日志，再决定下一波队形：

| 实战场景 | 推荐 Wave 序列 | 不可变波间交接证据 |
| :--- | :--- | :--- |
| **大需求从破题到落地** | 契约桩（绿基线）→ `race` → `decompose` → `audit` → `closeout --apply` | `Best` SHA → 集成 SHA → 审计 `Verdict` |
| **并行遇阻，局部变阵** | `decompose`（`worktree`）→ `escalation.triggered` → 仅对失败分片起 `pair` 或 `race` → 回流集成 | 失败分片 SHA + 错误指纹 → 修复后 SHA |
| **模糊大题，先调研再施工** | `decompose`（`shared` 只读并行调研，各占独立报告路径）→ 契约桩 → `decompose` → `audit` | 调研报告 Manifest → 契约桩 SHA → 集成 SHA |
| **跨会话 / 跨天续跑** | 任意已验收 Wave → `relay` 发布 `Next` → `hflow run --from-next` | 不可变 `Next` ID + 冻结 `snapshot_sha` |
| **UI / 自动化工作流闭环** | 开发试跑 + `ui-verify` → 卡壳切 `pair` → 集成 `uiVerify`（或指向交付 worktree 的 `ui-verify`）→ `ui-verify show --open` → `closeout` | 录像/遥测 Manifest + `ui_visual` 判决 |

<a id="substrate"></a>

## 一套底座，一道气闸

五种队形共用同一套零依赖三层底座，所有 Worker 通过严格的 CLI 气闸与 `hflow` 交互。

```mermaid
flowchart TB
    C["主控 + Skill<br/>选队形 · 写简报 · 负责收尾"]

    subgraph FM["五种原子队形（+ hflow run --mode auto|solo）"]
        direction LR
        F1["race"] --- F2["relay"] --- F3["pair"] --- F4["decompose"] --- F5["audit"]
    end

    subgraph WK["HFLOW_WORKER=1 CLI 气闸内的 Worker"]
        direction LR
        K1["codex"] --- K2["claude"] --- K3["cursor-agent"] --- K4["grok · omp · agy"]
    end

    subgraph SB["统一三层底座 · 纯 Python 3.10+ 标准库"]
        L1["L1 事件通信<br/>简报 · @mention · 游标/法定数等待 · 合入/PR 通告"]
        L2["L2 共享记忆<br/>SQLite WAL（20 表）· DAG 任务板 · Claim · Next · SHA-256 Manifest · 验测缓存 · 判决 · 交付记录"]
        L3["L3 运行资源<br/>影子沙箱探针 · 故障域退避 · Herdr hidden/split/tabs · 无头 · SSH + tmux"]
    end

    G["GraphSnapshot v1<br/>SQLite mode=ro 只读投影"]

    C --> FM
    FM --> WK
    WK -- "仅 8 条数据面命令" --> SB
    FM --> SB
    SB --> G
    G --> V1["Herdr GPUI Mod"]
    G --> V2["hflow graph · hflow watch"]
    G --> V3["hflow ui"]
```

| 层级 | 工程保证 |
| :--- | :--- |
| **L1 事件通信** | SQLite 优先的持久化事件账本——终端屏幕永远不是事实来源。超长事件载荷（`> 16 KiB` 或带 `payload_ref`）自动压缩，`execution_finished` 仅保留精简摘要不再重复落盘大段转录。书面 `Briefing`、有界 `@mention`（每次 attempt 最多 50 条、每条上限 8,000 字符）配合建议性 `hc send --if idle` 唤醒、`wait --for`（支持游标、quorum、异构过滤），以及 `merge.announced` / `pr.opened` 通告。 |
| **L2 共享记忆** | 权威 SQLite WAL（`PRAGMA journal_mode=WAL`、`BEGIN IMMEDIATE`）共 **20 张表**（`runs`、`events`、`boards`、`board_tasks`、`attempts`、`write_claims`、`briefings`、`notes`、`next_checkpoints`、`manifests`、`verify_results`、`verify_cache`、`verdicts`、`runner_health`、`quota_buckets`、`quota_leases`、`event_acks`、`runner_telemetry`、`incidents`、`deliveries`）。防符号链接的 SHA-256 产物 Manifest（`O_NOFOLLOW`，单文件上限 100 MiB）与带租约的写入 Claim。 |
| **L3 运行资源** | 声明式 6-CLI 清单驱动的按二进制去重单飞 `--help` 与模型目录探针，带 300 秒落盘 TTL 热缓存（`$HFLOW_HOME/cache/cli-probe-cache.json`，覆盖 CLI 探针、目录发现、Cursor 方言探测与 `herdr-app` 探针；L2 与 `executors probe` 默认在影子主目录沙箱中只读运行），按主机隔离故障域退避（`cli_compat` / `missing_key` / `quota_exhausted` 封禁 1,800 秒，`auth` 封禁 900 秒，`rate_limit` 降级 180 秒，`network` 降级 30 秒）。运行期配额/额度耗尽（`QUOTA_EXHAUSTED`）仅针对派发后的增量屏幕输出做检测（自动剥离输入提示词、中性 `[Failover Handoff]` 交接词、引用块与代码片段以防误杀）——在启动期与运行中都会被快速识别：耗尽的槽位写入跨 run 持久 30 分钟 `quota_exhausted` 冷却（显式 `cli:model` 键保持按模型隔离），Worker 自动故障转移（发出脱敏的 `runner.failover` 事件）到健康替补——跨配额桶候选一律排在同桶之前（桶外优先同档位、再相邻档位，仅在无跨桶候选时才回退至同桶槽位）——在原工作区继续（远端节点尽力抢救部分改动）并保持严格跨模型族异构。Herdr 下 Worker 默认以 `hidden` 视图后台运行不抢焦点（可选每列 `4` 行的 `split` 多列分屏或 `tabs` 多标签页），亦支持无头进程组、远端 SSH + tmux 放置，以及对进程组、面板和中止 worktree 的 `SIGTERM` 安全清理。 |

### Worker CLI 气闸（`HFLOW_WORKER=1`）

气闸通过环境变量绑定的身份实施 **`hflow` CLI 访问控制**——防止 Worker 经由 `hflow` 递归派工或篡改主控状态（它属于 CLI 控制面守卫，而非操作系统级 Shell 沙箱或密码学身份认证）。v3 Worker 启动时注入 `HFLOW_WORKER=1` 与必需的 `HFLOW_RUN_ID`、`HFLOW_TASK_ID`、`HFLOW_ATTEMPT_ID`（`HFLOW_ACTOR` 未设时默认回退 `HFLOW_TASK_ID`，`HFLOW_ROLE` 可选；旧版 v1 `spawn` 仅设置 `HFLOW_WORKER=1` 而不注入 v3 绑定变量）。

| 控制面禁用名单（共 37 个 `CONTROL_PLANE_COMMANDS`，**参数解析前**直接拒绝，退出码 `3`） | 完整 8 条 Worker 数据面许可名单 |
| :--- | :--- |
| `run`、`race`、`relay`、`pair`、`decompose`、`audit`、`spawn`、`retry`、`fix`、`merge`、`close`、`closeout`、`stop`、`deliver`、`prune`、`agy-switch`、`tail`、`doctor`、`cursor-models`、`graph`、`watch`、`ui`、`models`、`executors`、`rules`、`config`、`selftest`、`evolve`、`retro`、`ui-verify`、`nodes`、`sync-nodes`、`compute`、`sound`、`verify`、保留名 `switch`/`resume`，以及 **`board apply`**、**`verdict compare`**、**`research init`**、**`research index`** 和 **`research promote`** | • `hflow mention <target> --text ...` —— 给绑定 run 的参与者发消息<br/>• `hflow note add` / `hflow note next` —— 记录进展或发布 `Next` 检查点<br/>• `hflow wait --for <type>` —— 等待绑定 run 事件（禁止 `--batch`，退出码 `3`）<br/>• `hflow artifact add` / `hflow artifact list` —— 登记或查看 SHA-256 Manifest<br/>• `hflow verdict submit` / `hflow verdict show` —— 提交或查看判决（禁止提交 `ui_visual`，退出码 `3`）<br/>• `hflow board show` —— 只读查看绑定 run 的 DAG 任务板<br/>• `hflow status` —— 仅查看绑定 run（Worker 路径忽略 `--batch`，跨 run `--run` 返回退出码 `3`）<br/>• `hflow research list` / `hflow research show` —— 只读查看项目研究主题与文档（禁止 `init` / `index` / `promote`，退出码 `3`） |

参数解析后的运行时身份校验（缺少 `HFLOW_RUN_ID`/`HFLOW_TASK_ID`/`HFLOW_ATTEMPT_ID`、跨 run 指定 `--run`、`wait --batch` 或提交 `ui_visual` 判决）同样返回退出码 `3`（`EXIT_FORBIDDEN`）。

**标准退出码（`0`–`6`）**

| `0` | `1` | `2` | `3` | `4` | `5` | `6` |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `OK` | `FAILED` | `INVALID_INPUT` | `FORBIDDEN` | `TIMEOUT` | `COMPAT_ERROR` | `CONFLICT` |
| 成功 | run / 门禁失败 | spec 或参数非法 | CLI 气闸 / 身份越权 | 事件等待超时 | L2 CLI / 模型漂移 | 账本写入冲突（CAS） |

### 验收优先的 QA 与收尾语义

- **先硬验，后评价**：只要配置了 `verifyCommand`，它就在审计之前执行（`race` 候选必须满足 `verification.passed` 才能入围；省略命令时 QA 或独立 `audit` 仍可调用只读审计员）。失败进入带硬上限的有界返修循环（`max_fix_rounds` 默认 `2`，QA 内钳制 `1–10` 绝不为无上限；`trivial` 档上限 `3`），审计按严重级别门控（`classify_audit_defects` 仅 P0 阻断，显式 P1/P2 作为非阻断建议），配合同错指纹、连续 2 轮不收敛早停汇总（`qa_non_convergence`）、`high`/`critical` 的时长熔断与 CLI 上报费用熔断、QA 分数平台期检测（`plateau_delta` 默认 `0.05`、`plateau_switch_rounds` 默认 `2`、`plateau_abort_rounds` 默认 `3`，兼容驼峰键名），以及 `switch_runner` / `escalate_formation` 信号。第 2 轮起 QA 审计自动采用增量 Diff（`incremental_base_sha..HEAD`）+ 上轮缺陷清单定点复核，显著缩短复审时长；审计侧还可传 `--incremental-from <sha>` 与 `--prior-verdict <id>`，自动加载 `prior_defects`。Code blind-audit 划清 P0 红线：P0 缺陷阻断 PASS；极端对抗环境仅为建议性 `[P1]`/`[P2]`，可适度扣分且不能单独否决 PASS。判决提供四维子分 `correctness`、`architecture`、`edge_cases`、`tests`，并兼容无维度字段的旧版 verdict JSON。超大差异（总计超过 3,000 行或单文件超过 1,500 行）仅发出非阻断拆分 PR 提示。内置 QA 在 `qa_round>=2` 起自动增量重审；内置 QA 与重复外层审计在连续 2 轮不收敛后结构化返回 `needs_human_triage` 并提前停止。有效评分未相对历史最高分提升至少 `plateau_delta` 时累加停滞计数（无分轮次保持计数不重复触发切换）：达到 `plateau_switch_rounds` 触发 `switch_runner`，达到 `plateau_abort_rounds` 以 `action="abort_plateau"`（`qa_score_plateau`）提前熔断。第 `4`/`7` 轮及连续 4 轮同错的队形升级同样携带 `next_runner`，当建议 Runner 缺失、为空、耗尽、无效、与主 Runner 相同或属于 `escalate_formation` 时，编排器会经 `_pick_failover_runner` 切至健康备选 Runner。干净 Git 树上的通过结果可跨隔离 worktree 与审计克隆复用基于规范仓库标识的 SQLite `verify_cache` 缓存，重试时优先定向复测失败目标（Fail-First Rerun），远程环境故障（`remote_env_error`）则与代码失败严格隔离（详见下方「[远程计算池与多机验证](#compute-pool)」）。QA 修复器（`role="qa_fix"`）会跳过内部多 Agent 扇出以及全仓 `verify_command` / 收尾 `repo_rules` 重复注入，直接原地修复缺陷并仅运行最小定向单测，随后由外层 QA 统一执行全量验收与独立审计。
- **CLI 实际上报费用**：`runner_telemetry` 增加可空列 `input_tokens`、`output_tokens`、`cache_read_tokens`、`cache_write_tokens`、`cost_usd_micros`、`usage_source`（`cli_json`、`cli_text` 或 `absent`）和 `run_id`。Worker 完成时从日志与输出尾部解析主流 CLI（codex、claude、cursor、grok、agy/Gemini、omp）的结构化 JSONL 与纯文本 usage 摘要，绝不凭空估算缺失 Token。仅 `high` / `critical` 会在 CLI 实际上报（`cli_json` / `cli_text`）的美元累计达到 `max_cost_usd` 时熔断。`usage_source=absent` 不触发熔断，也不会用时长估算美元。
- **前缀亲和**：`relay --from-next` 在检查点 Runner 仍可用时沿用该 Runner，否则优先同一 CLI 与同一 `model_family`。同一 attempt 的配额故障转移只在跨桶与档位排序之后使用这一偏好。`race` 与 `audit` 仍保持跨族硬排除，前缀亲和不能覆盖它。
- **发布连续通过与正交安全分**：`qaPolicy.minConsecutivePasses`（默认 `1`，也接受 `min_consecutive_passes`）会跳过缓存、每次使用独立临时目录重放验测，任一次失败立即停止。`qaPolicy.safetyCommand` 只在功能验测全部通过后执行。功能通过但 `safety_status=fail` 会挡住 ship。验测日志路径写入 `evidence_files`。verify、safety 或 rules 硬门禁已失败时，不会调用 Release Judge。
- **配额耗尽自动故障转移**：子 Coding Agent 额度/Credit 耗尽（启动期或运行中）时，hflow 快速识别并让该 Runner 进入 30 分钟 `quota_exhausted` 退避，改派另一健康 Runner——跨配额桶候选优先于同桶（桶外优先同档位、再相邻档位，仅在无跨桶可用时才回退至同桶槽位），保持严格跨模型族异构与已有工作区进度（远端节点尽力抢救部分改动），并发出脱敏的 `runner.failover` 事件（旧版 v1 同样核对 `ledger.db` 中的 Runner 健康与退避状态）。次数由 `qaPolicy.maxQuotaFailovers` 约束（默认 `2`，钳制 `0–8`）；用 `--no-quota-failover`（v3）或 `--no-auto-failover`（旧版 v1）关闭，`--max-quota-failovers N` 限次。同一 attempt 的补位可以再优先原 CLI 与模型族；`race` 与 `audit` 不使用该偏好。
- **按 run 计划优先收尾**：v3 中 `closeoutPolicy.mode` 默认 `manual`，因此带非空 `--run` 的 **`hflow closeout --run "$RUN_ID"`** 以计划预览模式运行——核对目标分支、已验收 `HEAD`、写范围、仓库规则（会以 `HFLOW_RULE_APPLY=0` 执行已配置的 `closeout` 阶段检查，钩子本身副作用取决于钩子实现）、UI 门禁与待清理范围，不改动 Git 分支、提交或 PR。只有显式 **`--apply`** 才落地：本地执行 `git merge --ff`（可快进则快进，分叉时合并提交，冲突自动中止），`--protected` 仓库执行 `gh pr create`。`Task-ID`、`Formation`、`Verify-Digest` trailer 仅附加在收尾新建的暂存提交上（不包含 Git 自动生成的合并提交）。
- **无需 `--apply` 即可落地的情形**：不带 `--run` 的旧式 `hflow closeout` 保留 `apply=True`；队形执行中显式传入 `--auto-closeout`、编排参数 `--protected`、v2 spec 或未指定 `"mode": "manual"` 的非空 `closeoutPolicy` 也会启用自动落地。
- **自主交付衔接（`hflow deliver`）**：收尾完成后（或在自主交付级别为 `judge` / `strict` 时），可执行 `hflow deliver --run "$RUN_ID"`，由异构高档 Release Judge 与确定性 Python 安全护栏联合复核硬门禁并按仓库交付标准自动落地（PR + CI 自动合入 / 推送分支 / `ship_steps`）；默认 `manual` 仅输出计划，触发无法自动化解的红线时停在 `needs_human` 并向 Plannotator Inbox 发送 `:::question` 决策卡等待 `--approve` / `--resume`（详见下方「[自主交付与高档 Release Judge](#autonomous-delivery)」）。

<a id="surfaces"></a>

## 实时可视化与 Worker 浮层监看

运行时会尽力（best-effort）发布一份只读 **`GraphSnapshot v1`**（SQLite `mode=ro` 投影 + 原子写入的 `<账本目录>/viz/*.json` 缓存，默认 `~/.herdr/hflow/viz/*.json`）。加 `--no-viz` 或设置 `HFLOW_VIZ=0` 可关闭自动发布与后台开页。可视化只对主控开放。

在 Herdr 中，Worker 默认以 **`hidden` 视图**在后台运行、绝不抢占键盘焦点（可在 Herdr 原生 `Helpers` 面板查看，也可通过 `HFlow Workers` 浮层 Mod 随时巡检）；如需改为原位分屏或多标签页，可通过 `--view hidden|split|tabs`（或 `auto`）、环境变量 `HFLOW_VIEW`、`hflow config set-view` 或配置中心调整。

| 界面 | 入口 | 亮点与交互 |
| :--- | :--- | :--- |
| **Herdr Desktop GPUI 图谱 Mod** | 在 Herdr 中自动准备（[`mods/hflow-graph/`](mods/hflow-graph/mod.json)） | 基于 Herdr `gpui-kit` JS API（`mods/hflow-graph/main.js`）：`PathBuilder` 绘制三次贝塞尔 DAG 连线；后台以 `focus: false` 打开 `Herdr Flow` 标签页（绝不抢焦点）；`watchFolder` 实时监听 + 5 秒兜底轮询；Wave/Pipe 导航栏；宽度 `< 680 px` 自动切换时间线；点击节点直接跳转分屏/终端（`pane.focus` / `terminal.peek`）。监听默认路径 `~/.herdr/hflow/viz/`，无缓存时手动刷新可回退调用 `hflow graph`。 |
| **`HFlow Workers` GPUI 浮层 Mod** | `Cmd+Shift+P` → `HFlow Workers` 或 `herdr-app do mod.open --name hflow-workers`（[`mods/hflow-workers/`](mods/hflow-workers/mod.json)） | 专为默认 `hidden` 后台 Worker 打造的只读状态浮层与实况窗：支持「当前 Space / 全部」筛选与状态优先级排序（`blocked` 待介入 → `working` 运行中 → `done` 已完成 → `idle` 空闲）；一键窥视（`terminal.peek`）、聚焦或转为普通标签页（`pane.focus` / `terminal.keep`）；独立实况窗支持**单格放大**与 **2×2 实况墙**（同屏监看最多 4 路活跃 Worker 终端）。 |
| **终端 CLI 与交互 TUI** | `hflow graph` · `hflow watch` | `hflow graph` 支持 `unicode`、`ascii`、`mermaid`、`json`（`--json` 等同 JSON 格式）与离线独立 `html`。`hflow watch` 提供零依赖 ANSI 备用屏观察器，本机、tmux、SSH 下均可流畅使用。 |
| **本机回环 Web UI** | `hflow ui [--run "$RUN_ID"]` | 仅监听 `127.0.0.1` 的 `ThreadingHTTPServer`，由 SQLite `PRAGMA data_version`（0.3 秒周期）驱动 SSE 实时推送；支持最高 300% 缩放的交互式 SVG、离线 HTML/SVG 导出（自动剥离令牌）、令牌鉴权 `POST /api/focus` 跳回终端；顶栏链接直达独立的 `/config` **配置中心**，**节点检查器内嵌 UI-Verify 录像播放面板**。 |

`hflow watch` 快捷键：`j` / `k` / `↑` / `↓` 移动 · `Enter` / `p` 窥视 40 行 · `f` 聚焦分屏 · `v` 证据 · `m` Mermaid · `r` 刷新 · `q` 退出

```bash
# 从 `hflow status --runs` 取最近一次 run ID
RUN_ID=$(hflow status --runs | head -n 1 | awk '{print $1}')

hflow graph --run "$RUN_ID"                    # 终端 Unicode Pipe & DAG
hflow graph --run "$RUN_ID" --format mermaid   # 直接贴入 Markdown 或 PR
hflow graph --run "$RUN_ID" --format html > /tmp/run-report.html
hflow watch --run "$RUN_ID"                    # 交互式 TUI 观察器
hflow ui --run "$RUN_ID"                       # 127.0.0.1 交互式 SVG + SSE
```

<a id="platform"></a>

## 围绕队形的完整平台能力

### 自适应模型栈与可视化配置中心

编排通常面向**逻辑槽位**（同时也支持显式 `cli:model`，如 `omp:openrouter/deepseek/deepseek-v4`）。六款内置 Coding CLI（`codex`、`claude`、`cursor-agent`、`grok`、`omp`、`agy`）映射到三档共 **11 个内置槽位**外加审计池：

| 档位池 | 内置逻辑槽位 | 典型适用场景 |
| :--- | :--- | :--- |
| `high` 高难攻坚 | `codex` · `claude` · `agy` · `cursor-high` | 核心状态机、架构设计、疑难故障、高风险审计 |
| `mid` 中坚主力 | `cursor-mid` · `grok` · `agy` · `cursor-sonnet` | 独立 Feature、集成接线、日常 Review |
| `low` 轻量快跑 | `omp` · `omp-glm` · `cursor-low` · `cursor-glm` | 单测、文档、样板与胶水代码 |
| `audit` 审计池 | `cursor-mid` · `codex` · `claude` · `agy` · `cursor-high` · `cursor-sonnet` | 跨模型族独立只读判决 |

- **实时发现 + 贝叶斯经验可靠度**：并发探测本机已安装 CLI 的模型目录（`$HFLOW_HOME/model-catalog.json`，TTL 6 小时），基于 7 天滚动窗口做指数衰减评分（半衰期 3.5 天、先验 `0.75`），自动下调退化模型顺位，同时维持跨族异构覆盖并标注配额桶。
- **`show` / `diff` 过期目录自动刷新**：`hflow models show` 与 `hflow models diff` 会读取该目录，并只刷新 TTL 已过期或已记录 `source_mtimes` 与本机 CLI 配置/缓存文件不一致的 CLI。目录文件不存在时不探测。刷新失败时保留该 CLI 已缓存的模型，并写入带有逐 CLI 失败状态的合并快照，不会用空的失败条目替换仍可用的模型列表。失败探测在本次写入的 TTL 下仍视为过期：旧发现时间缺失、无法解析，或本次把 `catalog_ttl_secs` 调长时，也不会把条目标成新鲜。目录探测保留宿主 CLI 认证与配置环境、注入禁止自动更新环境变量（`NO_UPDATE_NOTIFIER=1` 与清单 `disable_autoupdate_env`），绝不改写宿主 CLI 主目录。同一次命令不会再次探测，即使合并快照改写了目录文件；下一次 `hflow models show` 或 `diff` 会重试。`ResourceManager` 在普通调度和执行路径上使用同一套过期目录探测，除非 `HFLOW_WORKER=1`。刷新采用 `model_stack.catalog_ttl_secs`（默认 6 小时），不沿用快照里旧的 TTL。`HFLOW_WORKER=1` 不探测。`hflow models show --refresh`、`hflow models list --refresh` 与 `hflow models refresh` 仍会完整探测。解析结果会去掉匹配 `model_stack.global_exclude_patterns` 的模型。目录已经落盘时，OMP 原生默认模型只读叠加 `modelRoles.default`（来自 `OMP_CODING_AGENT_DIR`、`$OMP_HOME/agent` 或 `~/.omp/agent` 的 `config.yml` / `config.yaml` / `config.json`），绝不写入 `~/.omp`。`cursor-agent` 只有在 `--help` 以 0 退出且输出能识别方言时，才把 `{status: verified, verified: true, dialect: unified|legacy}` 写入 `$HFLOW_HOME/adapt/caps.json`。帮助探测超时、输出为空，或输出没有清单要求的 legacy 旗标时，模型列表成功也不会验证方言，更不会覆盖已有的已验证记录。仅含 `--login` 的认证提示不算，只含 `--model` 或 `--permission-mode` 的输出也不算。`HFLOW_WORKER=1` 不写这份缓存。`show`、`diff` 与这次刷新都不会改写 pin。
- **槽位固定与零改源码扩展**：支持固定槽位（`model_stack.pins`），也支持自由新增执行器、模型、槽位与档位池；显式 `model_stack.tiers` 成员归属（按 `high` > `mid` > `low` 优先，忽略 `audit`）决定各槽位的生效档位，并优先于 `model_stack.slots.<slot>.tier`。可通过 `hflow models register --discover` 查看尚未注册模型，再用 `hflow models register <cli> <model_id>` 或 `hflow models register <cli>:<model_id>` 创建槽位；默认策略为 `pin`，并将槽位追加到推断或指定档位池。`hflow models diff --json` 返回 `unregistered_count`，文本输出在发现候选时提示运行 `hflow models register --discover`。
- **本机可视化配置中心（`hflow config`、`hflow config ui` 或 `hflow ui` 的 `/config`）**提供 **4 个标签页**。「执行器与可用模型」包含执行性能档位（Balanced / Turbo）、Worker 默认视图 `hidden|split|tabs`、自主交付配置、项目研究策略与计算池（Compute Pool）设置卡片，同时展示执行器清单来源与弃用/拒收旗标。其余三页为「逻辑槽位与档位池」、「仓库 Rules 插件（只读）」和「视觉验证」。「执行器与可用模型」与「逻辑槽位与档位池」中的「发现的新模型（一键注册 Slot）」卡片可调整建议槽位、档位与策略后点「一键注册 Slot」；档位选项在执行器不支持只读时不提供 `audit`。非只读模型仍不能在未加 `--force` 时直接注册到 `audit`。仅已启用执行器下已启用、未绑定槽位且无需 `--force` 即可注册的模型行可点「+ 注册 Slot」（非禁用、非 Cursor `auto`/`composer` 与不允许的 Grok 等策略禁用、不匹配 `model_stack.global_exclude_patterns`、也不是 Claude 别名绑定排除）。「+ 注册 Slot」与「一键注册 Slot」均可注册未出现在缓存 CLI 目录中的已配置 `custom_models`。`new_flagship` 漂移仅在目标模型出现在执行器状态且可注册时提供「注册为新 Slot」，均调用 `register_model_slot`。CLI 可用 `--dry-run` 预览，`--overwrite` 覆盖同名槽位并去掉 `Lab`、`cursor` 等大小写或别名残留键，`--force` 忽略目录缺失或策略拦截。`--discover` 不能与位置参数同时使用；直接注册会拒绝发现专用旗标 `--cli`、`--include-fast`、`--include-disabled`；发现模式会拒绝注册专用旗标 `--slot`、`--tier`、`--extra-tier`、`--policy`、`--prepend`、`--no-tier`、`--include-pattern`、`--overwrite`、`--force`、`--dry-run`。「逻辑槽位与档位池」展示生效档位并保存已编辑的档位池。保存时按生效 `high` / `mid` / `low` 档位同步已有 `model_stack.slots` 条目的 `tier`；若槽位从全部显式池移除，则自动恢复其默认档位；未涉及槽位沿用自身配置档位。各页顶部均附只读「模型漂移」与「适配事件」横幅。界面与[完整 16 个 CLI 子命令](#参考手册)共用本机 `$HFLOW_HOME/config.json`，更新以原子方式写入。
- **任务完成提示音。** 默认仅在终态交付触发点（`deliver` 为 `delivered`、`closeout --apply` 为 `completed`）播放内置 `cow-mooing.wav`（来源 `hyper-vibekanban`，Apache-2.0，由 `scripts/build.py` 打包），避免多 Wave 中途的 `run` / `audit` / `awaiting_closeout` / `v1_batch` 提前误报；如需多 Wave 收口后兜底提醒，可显式调用 `hflow sound play [--sound PRESET] [--file PATH] [--force]`。可选 `--on-failure` 在失败、中止或取消时也播放。在 `HFLOW_WORKER=1`、`CI`、dry-run 或 `HFLOW_SOUND=0` 时抑制播放。可用 `hflow config set-sound [--enable|--disable] [--sound cow-mooing] [--file PATH] [--triggers LIST|none] [--on-failure|--no-on-failure] [--test] [--reset]` 或配置中心卡片配置。`HFLOW_SOUND_FILE` 可指向自定义音频文件，`HFLOW_SOUND_TRIGGERS` 可覆盖触发点列表。
- **无感切换 AGY 账号与本机 Herdr 批量重载（`hflow agy-switch`）**：仅调用官方 OAuth 切号流程（`agy logout` / `agy login --no-browser` / `agy usage`，绝不触碰 Keychain），登录成功后对符合条件的本机 Shell 托管 Herdr `agy` 终端执行优雅批量退出与原地重载（检测到进程会话 UUID 时以 `agy -r <uuid>` 精准恢复以防同目录多标签页串会话，否则回退 `agy -c`）。默认安全跳过 `working`、`blocked`、`hf-*`、当前终端自身与远端会话；支持 `--dry-run`、`--reload-only`、`--include-working`、`--continue-only`、`--no-reload`、`-f`、`--json`，也可在 `~/.zshrc` 添加可选薄封装 `agy-switch() { hflow agy-switch "$@"; }`。

```bash
hflow models show --verbose                 # 查看槽位实时解析；TTL 过期或源文件 mtime 变化时自动刷新
hflow models refresh                        # 并发刷新全部已安装 CLI 的模型目录
hflow models diff                           # 自动刷新过期目录后检测漂移；可能写入模型目录和 Cursor 能力缓存，不改 pin
hflow models register --discover            # 查看目录中尚未注册的模型（可加 --cli omp --refresh）
hflow models register omp:openrouter/deepseek/deepseek-v4 --slot omp-deepseek --tier mid --dry-run
hflow models register omp:openrouter/deepseek/deepseek-v4 --slot omp-deepseek --tier mid # 注册并追加到 mid 池
hflow models doctor                         # 诊断跨模型族覆盖与退化槽位
hflow config                                # 打开 127.0.0.1 可视化配置中心

# 从实时目录动态选取模型 ID 并固定（不硬编码模型版本号）
MODEL_ID=$(hflow models list --cli cursor-agent --family claude --json \
  | python3 -c 'import json,sys; ms=json.load(sys.stdin)["models"]; assert ms; print(ms[0]["model_id"])')
hflow models pin cursor-high "$MODEL_ID"
```

### Turbo Execution Profile（本地全速执行档）

默认执行档是 `balanced`。可通过 `--turbo`、`--profile turbo`、`HFLOW_PROFILE=turbo`、`HFLOW_TURBO=1` 或 `hflow config set-profile turbo` 切到 Turbo。`--profile` 取值为 `auto`、`balanced`、`turbo`。`HFLOW_TURBO` 的 `true` / `yes` / `on` / `turbo` 同样开启 Turbo，`0` / `false` / `no` / `off` / `balanced` 切回均衡档。两个环境变量同时设置时，合法的 `HFLOW_PROFILE` 优先。`hflow config set-profile` 把 `execution_profile` 写入 `$HFLOW_HOME/config.json`。spec 可写 `"profile": "turbo"`，或在 `profile` 为 `auto` 时写 `"turbo": true`。`decompose` 可用 `--max-concurrent` 覆盖当次调用的本机分片并发上限，允许低于 Turbo 默认值。例如 `--turbo --max-concurrent 9` 将本机并发限制在 9 路。

单机并发上限钳制在 **1–64**。Turbo 默认将本机并发上限提升至至少 `turbo.local_max_concurrent`（默认 **32**，可在 1–64 内配置）。同时打开并行健康探针、并行 worktree 建树水合（`parallel_worktree_prep`，默认开）、并行赛马的验证与审计，以及并行 QA（`parallel_qa`，默认开，verify 与 audit 一起跑）。worktree 模式下，符合条件的失败分片由不同模型族竞速修补（`speculative_repair` 默认开，`speculative_repair_runners` 默认 2，可配 2–4）。实际修补路数受可用并发槽位和符合条件的模型族数量限制。赛马默认候选数为 **5**（可配 `2–64`）。Worker 内部原生多 Agent 按复杂度与角色自适应调控（`simple` 0–2、`medium` 2–4、`complex` 3–4 / 最高 4–8，只读审计员在全深度审计下限制为 0–2 路避免 900s 超时）。`HFLOW_INTERNAL_MULTI_AGENT=0` 仍可关闭该注入。均衡档默认是单机 **16** 路，拆片按 **4–16** / **6–16**、赛马 **2–16**。

**Quality-First Gates（质量优先门禁）**在拉满并发时仍按质量准入。Turbo 在配额桶之间铺开候选时按各槽位的生效档位（`model_stack.tiers` 按 `high` > `mid` > `low` 优先于 `slots.<slot>.tier`）保持档位顺序（`high` → `mid` → `low` → `other`），因此低档槽位（`omp`、`omp-glm`、`cursor-low`、`cursor-glm`）不会插到高档或中档前面；未显式指定的经验降级 Runner 也会下沉到健康 Runner 之后（Turbo 下在独立尾部组内交错铺开，`decompose` 均衡分配中排在健康槽位之后，质量门禁准入中同档位亦排在健康槽位之后），避免降级槽位抢跑健康候选。赛马与投机修补默认排除 `low` 档，以及低可靠度 Runner（样本数 `n >= 3` 且可靠度 `< min_quality_reliability`，默认 **0.65**）；显式指定 runners 可以覆盖该过滤。若过滤后候选不足，则优雅回退，仍优先留下更强的剩余池。赛马与修补的最低质量分为 `min_race_quality_score`（默认 **0.70**）。

投机修补默认 `speculative_repair_mode` 为 `quality_gated`。当存在不同模型族的健康只读审计员时，每个修补候选都要经过异构**分片隔离**严格审计——仅向审计员传入当前分片的 `title`、`description`、`allowed_paths`、`required_checks` 与 `shard_base..HEAD` 差异，严禁因尚未合入的兄弟分片而误驳。只有验收通过、**0 个缺陷**且分数 `>= speculative_repair_min_score`（默认 **0.85**）时才提前胜出并取消兄弟候选；否则把已通过的候选先留住，等兄弟跑完再选最高分。运行会发出 `speculative.audited` 与 `speculative.rejected`。`best_of_all` 会等全部修补候选结束，再合入分数最高的胜者。分片 `required_checks` 为空时，修补回退到本次运行的 `verify_command`。失败 Runner 属于低档或不可靠时，修补会换成更强模型。`hflow config set-profile` 另接受 `--speculative-repair-mode`（`quality_gated` 或 `best_of_all`）、`--speculative-repair-min-score`、`--min-race-quality-score` 与 `--min-quality-reliability`。

硬护栏不可配置：`local_only` 恒为真（且均衡档在 `target_host="auto"` 时默认同样留在本机，除非显式开启 `fleet.allow_remote_spillover=true`），Turbo 严格在本机执行，不会自动溢出到远端 SSH 主机，除非该次调用显式传入 `--host`（该约束仅针对 coding-agent 派发；显式开启 `compute_pool` 时，重构建、验测与 UI 录制仍可卸载至远程计算节点，AI CLI 与凭据始终留在本机）。`allow_fast_models` 恒为假，Turbo 绝不启用 `*-fast` 或 `build-fast` 模型（non-fast 硬护栏）。

### 非侵入 6-CLI 自适应执行器与影子沙箱（`hflow executors`）

六款外部 Coding CLI 会随上游版本持续演进参数、模型目录与错误输出；`hflow` 将适配层沉淀为声明式清单与零侵入观测闭环：

- **声明式 `ExecutorManifest` 注册表与安全本机覆盖**：内置 6 款 CLI（`codex`、`claude`、`cursor-agent`、`grok`、`omp`、`agy`）的探测、模型发现、调用参数、错误正则与隔离策略清单，支持在 `$HFLOW_HOME/executors/*.json` 放置本机 JSON 覆盖并经严格 schema 校验。
- **严格非侵入承诺**：绝不自动升级宿主 CLI（清单校验显式拒绝 `update` / `upgrade` / `self-update` 等词元，且自动注入禁用自动更新环境变量）；绝不写入 6 个宿主 CLI 主目录（`~/.codex`、`~/.grok`、`~/.cursor`、`~/.claude` 及 `~/.claude.json`、`~/.gemini`、`~/.omp`）及其环境覆盖目录。
- **影子主目录沙箱（`shadow_sandbox`）**：通过 macOS `sandbox-exec` 配合临时 `$HFLOW_HOME/sandbox/<probe_id>/` 影子主目录隔离只读探针写入（非 macOS 或未启用内核沙箱时，自动对宿主 CLI 主目录做前后元数据快照校验零修改，篡改或截断即失败）。`hflow selftest --tier l2`（含 `--live-smoke`）与 `hflow executors probe` 默认均在 `--sandbox shadow` 下运行（支持 `--sandbox shadow|host`）。
- **零额外 Token 非阻塞被动观测（`adapt_observer` + `adapt_hooks`）**：常规任务运行期间通过有界内存队列被动旁路解析 JSONL / stderr / 屏幕输出，零额外 Token、零阻塞自动捕获 `cli_flag_deprecation`、模型服务变更、退役提示与错误信号，经任务后/运行后本地钩子将脱敏漂移事件落盘到 `$HFLOW_HOME/adapt/events.jsonl`（设置 `HFLOW_DISABLE_ADAPT_HOOKS=1` 可关闭）。`hflow executors events` 与配置中心「适配事件」横幅展示每条事件的 `created_at`、`cli`、`slot`、`kind`（或 `signal_kind`）、`model_id`、`status`，以及 `detail` / `reason` / `message`（有 `flags` 时一并显示）。结合 `hflow executors list|show|probe|events` 与 `hflow models diff` 随时审计而不静默改写用户 `pin`。
- **故障域账本与自动销账**：SQLite `incidents` 表记录结构化 `failure_domain` 字段（如 `cli_compat`、`cli_flag_deprecation`、`probe_timeout` 等）；对应 CLI 的 L2 探针（含 `--live-smoke` 与模型目录探针）通过（`PASS`）后自动销账已恢复的开放故障。

```bash
hflow executors list                        # 列出 6 款内置与本地覆盖的执行器清单
hflow executors show codex                  # 查看单个执行器的完整声明式清单
hflow executors probe agy --sandbox shadow  # 在影子沙箱中执行只读能力探针
hflow executors events --limit 20           # 查看运行期捕获的执行器适配漂移事件
hflow models diff                           # 比对模型目录与槽位漂移；可能写入模型目录和 Cursor 能力缓存，不改 pin
```

### 私有仓库 Rules 引擎

有些仓库需要额外的本地硬门禁（例如「收尾或发布前能力评估不得降级」或专属发布流水线），但这些私有规则绝不应提交到目标仓库：

- 规则包仅存放在本机 `$HFLOW_HOME/rules/<pack>/`，包含 `rule.json`、`RULES.md` 及可选的 `check.py` / `check.sh` 钩子（也支持单文件 `$HFLOW_HOME/rules/<pack>.rule.json`）。
- 跨主仓、worktree 与共享克隆解析规范仓库身份，支持按 `repo_names`、`remotes`、`package_names`、`root_commits`、`path_globs` 匹配。
- 支持 **5 个阶段**（由 `stages.<stage>.commands`、`skip_script` 与钩子结果 JSON 控制）：`briefing`、`verify`、`qa`、`closeout` 在编排与收尾期间自动触发，`release` 通过 `hflow rules check --stage release` 手动触发（`make release` 不会自动调用）。命中后自动注入约束与验收标准、提升 `min_risk_tier`、提供 `ui_verify` 默认配置与仓库自主交付标准（`delivery`），并拦截 `closeout --apply`。
- 规则命令与检查脚本默认超时为 **300 秒**，带 `--produce`（`produce=True`）时默认放宽至 **1800 秒**。可在 `rule.json` 中通过 `timeout_secs` / `produce_timeout_secs`（`30–7200` 整数）按规则包配置，或通过环境变量 `HFLOW_RULE_CHECK_TIMEOUT` / `HFLOW_RULE_PRODUCE_TIMEOUT` 单次覆盖（正整数钳制在 `30–7200` 秒；非法或非正值回退至规则包配置或内置默认值）。
- 未安装任何启用规则包时直接跳过 Git 身份探测；存在启用规则包但未命中当前仓库时跳过所有钩子（`no_rules`）。

```bash
hflow rules init my-pack --repo .
hflow rules init-delivery --repo . --target pr_auto_merge --autonomy judge
hflow rules match --repo .
hflow rules check --repo . --stage closeout
hflow rules check --repo . --stage release
```

<a id="autonomous-delivery"></a>

### 自主交付与高档 Release Judge（`hflow deliver`）

当团队希望在验证全部通过后减少重复的手工开 PR / 等 CI / 发布操作，同时守住底线安全时，可开启按 run 编排的自主交付：

- **入口与三档自主级别**：运行 `hflow deliver --run "$RUN_ID" [--plan|--approve|--resume]`，支持三档自主级别——**`manual`**（默认，只输出交付计划，绝不改动 Git 或远端）、**`judge`**（1 名异构高档 Release Judge；若 `risk_tier` 为 `high`/`critical` 且启用 `dual_for_high_risk` 则自动升格为双 Judge 共识）、**`strict`**（始终要求 2 名异构高档 Release Judge 全票一致放行）。可用 `hflow config set-delivery`、编排参数 `--delivery` / `--delivery-target` 或环境变量 `HFLOW_DELIVERY*` 配置。
- **异构高档 Release Judge + 确定性 Python 安全护栏**：裁判默认从 `high` 档位（优先异于主执行器模型族）以无头只读方式输出结构化裁决（`ship | fix | ask_human | abort`），并叠加 LLM 裁判不可绕过的确定性 Python 护栏：硬门禁（`verify` / `qa` / `closeout` / `ui_verify` 等）任一未过一律禁发、脏 WIP 写边界隔离、最低置信度下限 `0.8`（`min_confidence`）、高风险/严格模式双 Judge 共识、敏感与破坏性模式扫描（拦截强推 `git push --force`、`rm -rf /`、生产确认参数与删库语句等），以及 PR 自动合入的 **CI 检查注册宽限窗口（45 秒）与精确截止时间控制**（防止 CI 尚未注册就过早自动合入，并以 `--match-head-commit` 锁定提交）。
- **确定性 QA 判决复用快速路径（`reuse_qa_verdict`）**：仅在 `judge` 档位（永不跳过 `strict`）且布尔 `reuse_qa_verdict` 为 `true`（默认 `true`，由 `DeliveryPolicy` 解析并按 `spec` > 规则包 > `config.json` `delivery` 生效）时，`DeliveryEngine._try_reuse_qa_verdict()` 可在全部 fail-closed 条件同时满足时跳过冗余 Release Judge LLM 调用：风险档位无需双裁判（`dual_for_high_risk`）、Git 强制报告未跟踪文件与子模块（`--untracked-files=all --ignore-submodules=none`）严格证明工作树干净且 `HEAD == subject_sha`、目标分支实时 ref 尖端与该 run 记录的 `base_sha` 未漂移（diff 采集前后双校验）、完整已提交差异 `run_base_sha...subject_sha` 采集成功（任一 Git 失败均回退完整裁判）、账本验测记录按 `(task_id, check_id, command)` 汇总且绝不允许后续分片或 `ui_verify`/`*-fail-first` 掩盖失败或顶替 `spec.verify_command`、所有已存在与必需门禁（`closeout`、`verify`/账本验测结果、`qa`、`ui_verify` 及必需的 `release`）均呈一致的终态正向通过（拒绝缺失、空对象、非终态或自相矛盾字段如 `status="pass"` 且 `state="not_run"`）、可确立明确的作者已知模型族（由账本 attempt 与 `primary_runner` 推导，未知/缺失/mock 一律 fail-closed），且账本中存在绑定同一 `run_id` 与 `subject_sha` 的异构通过且已验测（`verify_passed=True`）的 `qa`/`audit`/`independent_audit` 判决（已知非同族审计员、无阻断缺陷/发现、有分时满足有限 `score >= min_confidence`、非 `skipped_audit`，且遇更新的非通过/未验测/低分判决立即 fail-closed 回退完整裁判）。复用后的判决仍须经过 `enforce_delivery_guardrails()`，并在 `delivery.judged` 事件与 `judged` 步骤日志记录 `reused_qa_verdict=True` 与 `reused_verdict_id`。
- **可配置裁判超时**：无头 Release Judge 默认超时 **300 秒**（钳制 `30–1800`）。可用 `hflow config set-delivery --judge-timeout <秒>`、单次 `hflow deliver --judge-timeout <秒>`、本机 `delivery.judge_timeout_secs`，或环境变量 `HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS` 覆盖。
- **裁判弹性、故障转移与并行双审**：无头裁判若因无效 `--model` 失败（例如 `agy` 账号未识别已固定模型），会自动剥离 `--model` 并重试一次。遇到超时、认证失败、无效模型、配额异常或进程崩溃时，自动异构故障转移到健康候选；已解析出的真实裁决（`ship` / `fix` / `ask_human` / `abort`）不会触发故障转移。双裁判并行执行。
- **`judging` 崩溃安全与过期回收**：裁判过程中断或异常时，交付记录会从 `judging` 收敛，避免留下僵尸行。`hflow deliver` 与 `hflow prune` 会按 `max(900 秒, 3 × 裁判超时)` 回收过期 `judging`；`prune` 默认只出计划，`--apply` 才把过期记录标为 `failed`，且从不删除交付行或判决。
- **交付记录管理**：`hflow deliver --list [--run] [--status]` 列出记录并先收敛过期 `judging`；`--status` 配合 `--list` / `--dismiss-stale` 按状态筛选（支持逗号分隔）；`--dismiss <DELIVERY_ID> [--reason ...]` 将未完成记录标为 `cancelled`（已 `delivered` 不可驳回）；`--dismiss-stale [--plan] [--older-than-hours N] [--reason ...] [--status ...]` 批量归档未完成历史记录，`--plan` 仅预览。
- **6 种交付目标与发布/回滚闭环**：支持 `local_commit`、`local_merge`、`push_branch`、`open_pr`、`pr_auto_merge`（默认目标）与 `custom_ship`；结合仓库私有规则（`hflow rules init-delivery`）可声明 `ship_steps`（或 agent 模式的 `ship_instructions`）、`post_ship_verify` 发布后验证与失败自动执行的 `rollback_command`，交付记录持久化在 SQLite `deliveries` 表。
- **红线升级人工（`needs_human`）**：遇到硬门禁失败、脏 WIP 冲突、裁判分歧、低置信度或命中敏感动作时，立即暂停在 `needs_human`，在终端输出结构化升级报告，并向 Plannotator Inbox 发送幂等 `:::question` 决策卡；人工审核确认后通过 `hflow deliver --run "$RUN_ID" --approve` 或 `--resume` 继续执行。
- **子 Worker 禁止直发 Plannotator Inbox**：所有非 mock 子 Worker 简报（v1 / v3 / `audit`，含 `simple` 任务与远端 Worker）都会自动注入 `[禁止直发 Plannotator Inbox]`，禁止 `HFLOW_WORKER=1` 及其内部原生 subagent 直接调用 `plannotator-inbox` MCP 或 `plannotator inbox` / `plannotator card` CLI 发消息、卡片或 `:::question`。所有进展与待人工决策项统一经 `hflow note add` / `hflow mention` / `verdict`（v1 写最终回复）回传主控，由主控去重汇总后在自身可续跑会话线程统一发送。

```bash
hflow config set-delivery --autonomy judge --default-target pr_auto_merge --judge-timeout 300
hflow rules init-delivery --repo . --target pr_auto_merge --autonomy judge
hflow deliver --run "$RUN_ID" --plan        # 先预览自主交付计划，零副作用
hflow deliver --run "$RUN_ID" --judge-timeout 300  # 由异构高档 Release Judge 评审并按标准落地
hflow deliver --run "$RUN_ID" --approve     # 人工审核 Inbox 决策卡后批准放行
hflow deliver --run "$RUN_ID" --resume      # 从中断或 needs_human 的交付记录续跑
hflow deliver --list --status needs_human,judging  # 列出记录并先回收过期 judging
hflow deliver --dismiss "$DELIVERY_ID" --reason "过期人工升级"
hflow deliver --dismiss-stale --plan --older-than-hours 24
```

### UI 与自动化工作流录像验证（`hflow ui-verify`）

单测全绿，页面却可能白屏、弹窗挡住主按钮，或自动化工作流中途卡死。在 `hflow` 队形 run 内部，集成的 `uiVerify` 挂在 **QA 通过之后**（纯后端非空 diff 自动以 `non_ui_diff` 跳过）；独立执行 `hflow ui-verify` 则可随时直接录屏或复核已有录像（不检查前置单测），当无 `--dev-server` 的目标 `base_url` 不可达时在 `<= 2.5 s` 内以 `target_unreachable` 快速失败，配置了 dev server 但进程提前退出时立即以 `dev_server_exited(<code>)` 快速失败。

```mermaid
flowchart LR
    In["三条直通入口<br/>--url（+ --dev-server / --scenario-file）<br/>--command（$HFLOW_UI_VERIFY_DIR）<br/>--video（+ --telemetry / --context）"]
    S0["Stage 0 · 零 Token 预检<br/>媒体完整性 · 标准库 PNG 白屏检测 ≥99.5%<br/>pageerror · console.error · HTTP 5xx"]
    S1["Stage 1 · 隔离只读多模态 VLM 审查<br/>auto | hybrid | video | keyframes<br/>原生视频自动降级关键帧 · 1 次故障转移"]
    Gate["防抖动判决门禁<br/>blocking_p0（置信度 + 证据双门槛）<br/>advisory_p1（不进自动修复循环；可选 block_on=p1）"]
    Out["回放与收尾门禁<br/>ui-verify show --open（HTTP 206 播放）<br/>ui-verify waive · 按策略阻断 closeout --apply"]

    In --> S0 -->|干净| S1 --> Gate --> Out
    S0 -->|预检短路| Out
```

- **录制驱动与入口**：
  - `--url`（内置 Playwright 录屏，需要可用的 Node 或 Python Playwright 及 Chromium；可选 `--dev-server` 与 `--scenario-file`）；
  - `--command`（注入 `$HFLOW_UI_VERIFY_DIR` 执行 Shell 命令，测试/工作流脚本须把 `.mp4`/`.webm` 及可选 `telemetry.json` 写入该目录）；
  - `--video`（直接审查已有 `.mp4`/`.webm`，可选 `--telemetry` 与 `--context`）；
  - `--driver skydive`（在本机 macOS 桌面运行 OpenAI Skydive E2E；需要已安装 Skydive 和 macOS 辅助功能权限，不能远程采集。使用 `--skydive-prompt` 或 `--skydive-prompt-file`，文件优先；任一提示词参数都会隐含选择此驱动。默认超时 360 秒，`--skydive-timeout` 范围为 30–1800 秒。窗口探测优先使用 CoreGraphics `CGWindowListCopyWindowInfo`（`osascript` 回退），冷启动唤起后会等待稳定并在 Launcher 仍停留在空闲态时重试提交一次。每帧截图会通过 macOS Accessibility（后台 CLI 会话下自动回退 `lsappinfo` + `CGWindowListCopyWindowInfo`）读取前台应用的焦点窗口，并按窗口与各活跃显示器的最大可见交叠面积，用 `screencapture -x -D <display>` 截取对应显示器；窗口不可用时，用最后一次定位的 Launcher 中心映射到当前显示器布局，仍无法选屏时回退到默认 `screencapture`。UI Verify 遥测 `skydive_keyframe_displays` 与保留的 `keyframe_paths` 同序；1 起编号表示成功应用 `-D`，`null` 表示默认或未知截图。Skydive 返回结构化 PASS/FAIL/BLOCKED 验收结果及带时间戳截图，供 Stage 0/VLM 审查。协同规则：凡涉及 UI 界面与交互逻辑的改动，在本机 macOS 且 Skydive 可用时，单测后应主动配合 `hflow ui-verify --driver skydive` 检测，不要仅靠无 URL 的 `auto` 占位放行；纯静态/无头、远程/CI 或并行无人值守场景继续使用 Playwright。）
  - `--driver koto`（对接本机 Koto 回环 HTTP 服务的无额度限制桌面 E2E 驱动，默认 `http://127.0.0.1:8790`，可用 `--koto-url` 或 `HFLOW_KOTO_URL` 配置；严格限定 `127.0.0.1` / `localhost` / `::1` 回环主机、绕过系统代理并禁止重定向以防 SSRF，且永不路由到远端采集主机。Koto 无 4000 字符输入框上限与调用额度限制。支持 `--koto-prompt` / `--koto-prompt-file`（文件优先且任一隐含 `--driver koto`）、`--koto-target-app`、`--koto-max-turns`（`1–200`）、`--koto-timeout`（`30–1800` 秒，默认 `360`）与 `--koto-confirm-policy fail_closed`（默认）。默认非侵入探活 `GET /api/health` 与 `GET /api/computer-use/status`（未运行时返回 `skipped_unavailable` 与恢复提示）；未激活时自动 `POST /api/computer-use/start`，提交 `{text, mode?, targetApp?, maxTurns?, confirmPolicy: "fail_closed"}`，并在轮询或任务响应中观测到 `pendingConfirm` 非空时立即按 fail-closed 拦截：存在确认 ID 时发送 `POST /api/computer-use/confirm {id, approve: false}`，随后统一调用 `POST /api/computer-use/emergency-stop` 将报告标为 `BLOCKED` 绝不挂死（`koto_confirm_blocked` 不可被 `on_fail=warn`、`block_on=never`、`skip_review` 或 VLM `PASS` 绕过，仅同 SHA 的显式人工 `hflow ui-verify waive` 可在收尾放行）；任务期间复用焦点窗口跟屏 `screencapture -x -D <display>` 定时采样关键帧（记录 `koto_keyframe_displays`），汇总 Koto `/logs`、`/telemetry`、`/snapshot` 与增量 `--server-log` / `--server-log-command` 日志，并将结构化 `agent_report` 送入 Stage 0 与 VLM 交叉评审。）
- **服务端日志关联**：重复传入 `--server-log <path>` 可把文件日志与 Skydive 或 Koto 桌面采集关联；仅收集采集开始后的新增字节。`--server-log-command <cmd>` 在采集结束后执行一次并合并其输出。每个来源均有大小上限，送入遥测/VLM 前会脱敏；不会收集此前的历史日志。
- **功能验收标准**：重复传入 `--ui-criteria "<标准>"`（`run` 与各队形快捷命令同样支持），审查模型会逐条返回 `criteria_results`——`pass`、`fail` 或 `unverified`，附证据与时间戳，而不只是泛化的视觉缺陷。`--ui-dual-review` 启用第二审查员复核关键帧。自动 VLM 链为 `agy`（Gemini 族，原生视频）→ `codex` → `grok`（仅关键帧图像）；可用 `--reviewer` 与 `--review-mode auto|hybrid|video|keyframes` 覆盖。
- **远程录屏 + 本机评审（`--ui-host`）**：支持通过 `--ui-host auto|local|<ssh>`（或 `run` / 五队形的 `--ui-host` 与环境变量 `HFLOW_UI_HOST`）将 Playwright / 自定义录制卸载到远程计算节点并安全回传录制产物，多模态 VLM 评审始终在本机运行以保凭据不出本机（详见下方「[远程计算池与多机验证](#compute-pool)」）。
- **维护清理（`hflow prune`）**：计划优先的磁盘与终端回收，覆盖 UI 草稿、过期或超额录像媒体与 UI 关键帧（`.mp4`、`.webm`、`.png`、`.jpg`、`.jpeg`、`.webp`）、`rule-evidence` 规则评估产物及遗留临时快照（`settings-pinned`、`baseline-*`）、遗留的 `hflow-*` 临时目录（含已过期的只读 `hflow-audit-*` 审计快照，以及超龄未入账的 `hflow-*` 关联 git worktree 如 `hf-verified-*` / `hf-integration-*`，均走安全 Git GC 而非盲删）、已结束或失联 run 的孤儿活跃 `hf-*` Worker 终端、已结束的 `hf-*` Herdr 终端（通过 `hc rm` 清理，默认开启），以及账本中过期僵尸 `judging` 交付（阈值 `max(900 秒, 3 × 裁判超时)`），并回收过期复盘包、演进备份与压缩 `evolve/queue.json`（保留全部 `pending`/`snoozed`/`applying`、有效 undo 备份引用及最近 30 天内最多 200 条终态记录）。macOS 临时目录扫描会以超时/错误容忍方式查询 `getconf DARWIN_USER_TEMP_DIR`，并将路径与 `tempfile.gettempdir()`、`/tmp` 按 realpath 去重，避免覆写 `TMPDIR` 时遗漏系统临时目录。默认会扫描演进产物；从不删除演进队列文件本身、复盘 checkout 或仍有效的 undo 备份。未传 `--apply` 时只打印 dry-run 计划；用 `--days`（默认 `7`）、`--max-mb`（默认 `500`）、`--tmp-hours`（默认 `24`）、`--rule-evidence-days`（默认 `7`）、`--rule-evidence-max-mb`（默认 `1024`）、`--retro-days`（默认 `30`）、`--awaiting-closeout-days`（默认 `14`；负数关闭超期）调整，并以 `--no-scratch`、`--no-media`、`--no-rule-evidence`、`--no-tmp`、`--no-terminals`（仅跳过孤儿活跃 `hf-*` Worker 终端）、`--no-finished-terminals`（跳过已结束 Herdr 终端）、`--no-evolve`（跳过复盘包、演进备份与 `evolve/queue.json` 压缩）跳过对应类别；`--all-finished-terminals`（与 `--no-finished-terminals` 互斥）额外纳入非 `hf-*` 的已结束 Herdr 终端。仅在显式传 `--apply` 时执行删除/回收并把过期 `judging` 标为 `failed`。全程保留 JSON 判决、交付行、活跃 run（孤儿活跃终端保护 `running`/`paused`，其余类别含 `rule-evidence` 与已结束终端清理另保护保护期内的 `awaiting_closeout` 及持有活跃 `ui-verify/.active.pid` 锁的 run）与调用方自身终端（`HC_TERMINAL_ID`），且从不删除演进队列文件或仍有效的 undo 备份；`hc rm` 不杀活面板，且从不跟随符号链接。已结束终端清单只读 Herdr 会话目录中的 `terminals.json`，不启动 core、不占用 start lock。未关闭的 legacy spawn 批次中的 worker 会保留。机器限定地址以及绑定到其它账本的终端，仅在该账本显示其 run 已非活跃或已不存在时才会移除。清单读取失败是错误而不是空的成功计划。`hc rm` 之前会重读 SQLite，而不是沿用打开时的快照。设置了 `HC_SOCKET` 时，清单与 `hc rm` 使用同一会话。`HFLOW_HOME` 不会挡住默认家目录里未关闭的 legacy 批次。任一别名属于活跃 run 时，该终端会保留。
- **门禁策略与收尾衔接**：支持 `on_fail`（`block` | `once` | `warn`）、`block_on`（`p0` | `p1` | `never`）、`on_inconclusive`（`warn` | `block`）及 CLI `--required`（使 `not_run`/`skipped_unavailable` 以退出码 `1` 失败）。采集退出码与收尾门禁相互独立：例如采集报错若写入了 `inconclusive` 判决，在默认策略下仍可阻断 `closeout --apply`；缺少必需证据或过期的 `waive` 同样阻断。独立调用 `hflow ui-verify --run "$RUN_ID"` 时，请将 `--repo` 指向交付 worktree（或直接在队形 spec 中启用集成 `uiVerify`），确保判决 `subject_sha` 与收尾核对的 worktree `HEAD` 一致。
- **可回放证据与可审计放行**：`hflow ui-verify show --run "$RUN_ID" --open` 启动启用媒体回放的 `hflow ui`，在图中选中带 `ui_visual` 判决的节点即可在检查器中播放 SHA-256 校验的 HTTP 206 `<video controls>`（超限视频或 `keyframes` 模式可能只发布关键帧）并按时间戳跳转缺陷；人工放行通过 `hflow ui-verify waive --run "$RUN_ID" --reason "已核实录屏符合预期"` 记录。
- **安全边界**：内置 `--url` 录制默认将目标 URL 与经 Playwright 路由的 HTTP(S) 子请求限定在回环地址（远端需显式 `--allow-remote`；该拦截基于路由过滤而非浏览器级全网隔离，Service Worker 仍启用）。自定义 `--command` 以 Shell 命令执行。自动脱敏覆盖文本遥测、日志与判决，录像和关键帧作为常规媒体产物发布（`O_NOFOLLOW`、SHA-256 校验）。自动化试跑遵循 [`skill/SKILL.md`](skill/SKILL.md) 护栏：停在不可逆提交、扣费、登录墙与验证码之前。

```bash
# 内置回环 Playwright 录屏（需要 Playwright + Chromium）
hflow ui-verify --repo . --url http://127.0.0.1:3000 --scenario-file flow.json --context "提交后应出现确认弹窗"

# 自定义命令将录像产出写入 $HFLOW_UI_VERIFY_DIR
hflow ui-verify --repo . --command 'sh -c "npx playwright test flow.spec.ts && cp test-results/*/video.webm \"$HFLOW_UI_VERIFY_DIR/recording.webm\""'

# 直接审查已有录像
hflow ui-verify --repo . --video ./artifacts/trial.webm --context "排查主按钮是否被弹窗遮挡"

# OpenAI Skydive 桌面 E2E（本机 macOS 桌面 + 辅助功能权限）
hflow ui-verify --repo . --driver skydive --skydive-prompt "打开应用并验证保存流程" --ui-criteria "页面显示成功确认" --server-log ./logs/app.log --server-log-command "tail -n 80 ./logs/app.log" --context "排查保存失败"

# 本机 Koto 无额度限制桌面 E2E（回环 HTTP + fail_closed 确认阻断）
hflow ui-verify --repo . --driver koto --koto-target-app "DemoApp" --koto-prompt "打开应用并验证保存流程" --koto-confirm-policy fail_closed --ui-criteria "页面显示成功确认" --server-log ./logs/app.log --context "验证桌面保存流程"
```

### 一键复盘与隔离自修复（`hflow retro`）

- `hflow retro` —— 只读聚合账本统计并读取归档的 Herdr Worker 终端转录（可用时最多 400 行），按启发式规则聚类失败模式，写入 `$HFLOW_HOME/retros/<retro_id>/report.json` 与 `report.md`。存在待审演进提案时，终端输出末尾追加待审提示。
- `hflow retro --review` —— 调用只读根因审查 Agent（默认 `agy`；`runner="auto"` 自动选择健康的跨家族只读 Runner），以 `readonly=True`、`HFLOW_WORKER=1`、`HFLOW_REVIEW_WORKER=1` 在分离临时 worktree 中审查并在结束后校验 `repo_untouched`；若创建分离 worktree 失败则立即中止，绝不回退到源码工作树。
- `hflow retro --fix` —— 在隔离 worktree 内自动修复，并以 `python3 scripts/check.py --tier l0 --build-verify` 硬验收把关。
- `hflow retro --fix --apply` —— 仅在干净 `main` 上受保护合入（优先快进；若 `main` 已前进则内部回退到非快进合并并在合入后重跑验收，失败时执行 `git reset --hard` 回滚；若验收超时则会在回滚前抛出异常）。随后重打包安装 `~/.local/bin/hflow`，若 `scripts/build.py --install --verify` 失败同样通过 `git reset --hard` 回滚 `main`，并分别上报合入（`applied`）与安装（`installed`）状态。

### 运行后自动审查与人工门禁演进（`hflow evolve`）

- 终端态 `hflow run`、成功的 `hflow closeout --apply`（`committed` / `merged` / `pr_open` / `cleaned`）、非 `--plan` 且交付状态为终态的 `hflow deliver`（`delivered` / `failed` / `needs_human` / `aborted`），以及已完成的 v1 批次 `hflow wait` 结束后，会执行确定性运行后审查：不调用 LLM，也绝不自动落地。成功收尾会先把 run 标为 `completed` 再审查。交付会先把 run 写成 `completed` / `blocked` 再审查，以便分析读到更新后的账本。v1 批次 wait 只分析该 `batch_id` 范围内的运行。stderr 可能打印待审提案数量，但 `HFLOW_EVOLVE_NOTIFY=off` 时不打印。`HFLOW_EVOLVE_NOTIFY` 取 `inbox`、`terminal` 或 `off`；未设置或非法值回退为 `inbox`。仅 `inbox` 会发送 Plannotator Inbox；`terminal` 只在 stderr 提示待审数量。Inbox 发送失败会在审查落盘后重试，不会被去重直接丢弃。
- 以下情况跳过运行后审查：`HFLOW_DISABLE_EVOLVE`、`HFLOW_WORKER`、`HFLOW_REVIEW_WORKER` 或 `HFLOW_SELFTEST` 为真值（`1`/`true`/`yes`/`on`）、`--dry-run`、`origin=evolution`，或缺少终态状态（fail-closed）。
- 已批准的经验最多向后续非只读简报注入 3 条约束；审计员跳过。
- `hflow evolve status [--all]` 查看故障账本、生效经验、审查摘要与待审提案；`recommend [--id]` 生成建议或查看单条提案；`apply [--id] [--out DIR] [--plan|--dry-run]` 在省略 `--id` 时保留原有本机自愈，`--plan` / `--dry-run` 无论是否带 `--id` 都只预览不落地；`config_fix` / `code_fix` 仅返回可复制的手工命令（`executed=false`，保持 `pending`，绝不自动执行）；`export-fixture --id [--out DIR]` 导出夹具；`dismiss --id [--reason STR] [--plan|--dry-run]` 在 ID 以 `prp-` 开头时驳回提案，否则把该 ID 当作故障事件并标为 `ignored`（故障 ID 形如 `inc-*`）；`snooze --id [--days N] [--reason STR] [--plan|--dry-run]` 默认暂缓 7 天；`undo --id [--plan|--dry-run]` 撤销已落地提案（校验备份 `sha256`、禁止符号链接；SQLite 仅用 `backup()` 快照且不包含 `-wal`/`-shm` 旁路文件），支持 `rule`、`fixture`、`evolve_apply` 还原与 `lesson` 停用；备份缺失或被篡改时撤销失败，过期 `applying` 回收回滚失败时标记 `recovery_failed` 而非重置为 `pending`，损坏的 `queue.json` 不会被静默覆盖。后续运行会按落地前成功率基线评估已应用提案（最多 20 次运行 / 45 天），判定回退时会撤销仍生效的变更。`review [--run] [--repo] [--llm] [--runner auto] [--plan|--dry-run]` 默认 runner 为 `auto`：未加 `--llm` 时只做 Layer A 分析；`--llm` 启用只读 LLM 审查，并要求返回经证据包校验的 `evo.review/1` JSON 发现；仅当审查 Agent 成功退出时才接受发现；`--plan` / `--dry-run` 跳过 LLM 仅预览。

### L0–L3 阶梯自检与自进化

| 层级 | 仓库级阶梯套件（`scripts/check.py` / `Makefile`） | 单文件内置自检（`hflow selftest`） | 失败契约 |
| :--- | :--- | :--- | :--- |
| **L0** | `make test-l0`（`scripts/check.py --tier l0`）：精选快速单测/契约目标、全仓隐私扫描、仅标准库 AST 检查、打包模块完整性、故障夹具回放（加 `--fail-fast` 可按目标早停） | `hflow selftest --tier l0`：7 项极速内置离线契约与脱敏器自检（`< 0.4 秒`）；`--repo-tests` 委托 `scripts/check.py` | 提交与派发前快速失败 |
| **L1** | `make test-l1`（`scripts/check.py --tier l1 --jobs 4`）：并行集成测试（五队形、收尾、Fleet、Herdr Mod、Web/PTY）。`make ci` 与 `make release` 额外执行 `--build-verify`；`make build` / `make install` 跑的是 `scripts/build.py --verify` | `hflow selftest --tier l1`：5 项临时沙箱端到端闭环（WAL 账本、CAS、图谱、回环 Web、Worker 退出码 `3`） | 阻断构建与发布 |
| **L2** | `make test-l2`（从源码运行 `hflow selftest --tier l2`） | `hflow selftest --tier l2 [--require-cli ...] [--live-smoke] [--smoke-runner ...] [--model ...] [--sandbox shadow\|host] [--no-record]`：默认在 `--sandbox shadow`（macOS `sandbox-exec` + `$HFLOW_HOME/sandbox/<probe_id>/` 影子主目录）下并行只读探测 `hc`、`herdr-app`、6 款 CLI（零修改 6 个宿主 CLI 主目录）、实时模型目录与异构覆盖，并内置只读 `l2.core.shell_hygiene` 检查（仅报 `WARN` 从不 `FAIL`，进程表与 Herdr 终端列表均不可用时返回 `SKIP`；当孤儿 `zsh`（`ppid=1`，`>= 15`）、总 `zsh`（`>= 60`）、`gitstatusd`（`>= 12`）或已结束 Herdr 终端（`>= 25`）达阈时发出 `WARN`，提示在 `~/.zshrc` 检测到 `$HC_TERMINAL_ID` 时跳过 Powerlevel10k/`gitstatusd` 等重型提示并懒加载 shell 管理器，以及先用 `hflow prune` 预览、再用 `hflow prune [--all-finished-terminals] --apply` 清理已结束终端）；L2 `PASS` 后自动按 `incidents.failure_domain` 销账已恢复故障 | 当全部失败均为 L2 且包含 `cli_compat` 或 `model_not_found` 时退出码 **`5`**（含非 L2 失败则退出 `1`；仅 `WARN` 仍退出 `0`） |
| **L3** | — | `hflow selftest --tier l3` · `hflow evolve status\|recommend\|apply\|export-fixture\|dismiss\|snooze\|undo\|review` | 脱敏故障审计、本机安全自愈、过隐私门禁的 L0 回归夹具导出，以及运行后确定性审查与人工门禁提案（`apply --id` 批准、`--plan` 仅预览；省略 `--id` 仍走本机自愈，但 `--plan` / `--dry-run` 只预览不落地）。跨模型的 `evolve apply` / `models pin` 必须先在 `$HFLOW_HOME/adapt/sim.jsonl` 有目标族的 `observed` 记录（`edit_id`、`problem_cluster`、`predicted_outcome`、`observed_outcome`、`eval_context`、`diff_ref`、`status`），否则发出 `harness_edit.blocked` 并拒绝应用。没有迁移来源的普通 pin 保持不变。 |

`scripts/check.py` 在临时 `HFLOW_HOME` 下运行仓库测试与构建验证，并在本次运行中清除继承的 hflow Worker、账本和 Herdr 会话环境变量，以及宿主 CLI 的模型覆盖（`ANTHROPIC_MODEL`、`ANTHROPIC_DEFAULT_*`、`ANTHROPIC_BASE_URL`）。

<a id="compute-pool"></a>

### 远程计算池与多机验证（`hflow compute`）

当本机需要保留所有 Coding Agent 与认证凭据、同时把重编译、测试套件或浏览器录屏卸载到更空闲的 Linux / Windows WSL2 机器时，可按需开启远程计算池：

- **显式开启、AI Worker 留在本机**：计算池默认关闭（`enabled: false`、`mode: "off"`）。保留 coding-agent CLI 与模型凭据在本机（含 Turbo 的 `local_only` 硬护栏），通过 `hflow compute list|doctor|run|enable|disable|clear-cache`、`hflow config set-compute`、可视化配置中心或 `HFLOW_COMPUTE_POOL` / `HFLOW_VERIFY_HOST` / `HFLOW_UI_HOST` 将重构建、验测、分片测试与 UI 录制卸载到远程计算节点。
- **可选 SRE 告警 Webhook 桥接**：使用 `hflow config set-sre` 配置，通过 `hflow compute doctor --notify-sre` 检查并上报节点故障，或用 `hflow compute test-sre [--host <alias>]` 发送测试告警。`hflow config set-sre` 支持 `--enable` / `--disable`、`--url`、`--token-env`、`--token-file`、`--timeout`、`--node-map`、`--clear-node-map`、`--notify-on-doctor` / `--no-notify-on-doctor` 与 `--reset`；`sre_webhook.notify_on_doctor` 控制 doctor 是否启用上报。`hflow config` 可视化配置中心提供 SRE Webhook 配置卡片，其中 `token_configured` 仅为只读状态，不保存或回显令牌明文。`HFLOW_SRE_WEBHOOK_URL`、`HFLOW_SRE_TOKEN_ENV` 与 `HFLOW_SRE_TOKEN_FILE` 配置端点及令牌来源；令牌环境变量默认名为 `AEGIS_WEBHOOK_TOKEN`。令牌绝不写入 `config.json`（需要时使用权限为 0600 的令牌文件）。桥接以 best-effort 方式向 `POST /webhooks/alert` 上报计算池熔断器 CLOSED→OPEN 边沿、恢复事件，以及 `doctor --notify-sre` 发现的真实故障节点（过滤 `slots_full`）；绝不上报普通代码测试失败（`verify_fail`）。熔断与恢复事件通过异步、非阻塞、有序队列上报，不占用远端槽位，也不阻塞本机回退；进程内熔断状态仅在单次 `ComputePool` 生命周期内追踪，因此独立短命 CLI 调用可用 `hflow compute doctor --notify-sre` 巡检并上报。远端 Webhook 不可达不会阻塞本机任务。
- **Windows/WSL2 自动探测与 stdin 流式同步**：POSIX SSH 探测非 `255` 失败（或配置了 `host_wsl_distros`）时，`fleet.py` 通过 `wsl -l -q` 自动探测 WSL2 Linux 发行版（过滤 `docker-desktop` 等工具发行版），采用 base64 进程替换包装远程命令以保留 SSH `stdin`，并复用 SSH `ControlMaster`；`hflow sync-nodes` 针对 WSL2 节点直接经 SSH `stdin` 流式写入 `~/.local/bin/hflow`，无需 `scp`。
- **多机共享验证与测试分片**：各队形在单次 run 内共享同一个 `ComputePool`，复用持久化 warm slot（`~/.hflow-compute/<repo-slug>/slot-<N>`，带跨进程槽位文件锁）、SSH `stdin` 增量 `git bundle` 同步、能力路由（`python3`、`node`、`docker`、`playwright`、`ffmpeg`、`xvfb`、`gui`、`gpu`、`wsl` 及 OS/架构）与节点级熔断器。`hflow verify` / `hflow compute run` 支持 `--host auto|local|<ssh>` 与 `--shards [auto|N|1]`（`N>1` 是数值上限，`auto` 用空闲槽位，`1` 关闭分片；显式 `--shards auto|N` 会覆盖配置中已保存的 `shard_verify: false`）。空余远程槽位 `>= 2` 时分片执行 `unittest`、`pytest`、`jest`、`vitest`、`playwright` 及 `&&` 串联的 lint/typecheck 命令。`hflow compute run` 必填 `--repo`，另接受 `--require`、`--timeout`、`--no-cache`（跳过 `verify_cache` 读写），以及 `--command` 或 `-- <command>`（命令中的字面量 `--` 会保留，例如 `git log -- README.md`）。`hflow config set-compute` 同时支持关闭开关 `--no-shard-verify`、`--no-cache`、`--no-fallback-local` 以及 `--verify-host ""` 清空固定验测主机。脏工作区不会被报告成已提交 `HEAD` 的远程通过：验测改为在脏树上本机执行；`compute run` 在 `fallback_local` 为真时本机执行，为假时返回错误。远程分片直接基于目标提交的 Git 树（`git ls-tree -r -z`）发现目标，确保仅存在于目标提交的测试与含特殊字符的路径都不会漏跑。暂时占满的槽位会等待，不会被当成 `remote_env_error`。`ComputePool.sync_workspace`、`run_command`、`run_command_sequence` 与 `run_sharded_verification` 支持 `clean_untracked`（默认 `True`）和 `preserve_build_outputs`（默认 `False`）：仅在温槽位 `HEAD` 已等于 `subject_sha` 时跳过 `git clean`（切换提交始终清理），`run_command_sequence` 则在连续命令期间持有同一个 `(node, slot)` 租约并在故障转移时从首步重跑；`ResourceManager.run_verification` 与 `run_verification_sequence` 会按签名兼容性将相关参数连同 `prefer_host`、`force_local` 一并透传。
- **干净树 `verify_cache`**：落盘 SQLite `verify_cache` 表，按干净 Git 树 SHA（`HEAD^{tree}` 且 `git status --porcelain` 为空）、命令哈希、规范仓库标识（`canonical_verify_repo_key`，基于归一化 `remote.origin.url` 或 `git-common-dir` 加 `--show-prefix`，使同一仓库的隔离 worktree 与审计克隆可共享缓存命中，而不同仓库/子目录仍严格隔离）与按执行目标隔离的环境指纹（本机与远程主机/能力标签互不串用，默认 TTL 24 小时 / `86400s`）缓存通过结果。脏工作区或 `--no-cache` 跳过缓存；失败与 `remote_env_error` 永不入缓存。可用 `hflow compute clear-cache [--repo PATH]` 清理。
- **失败目标优先复测（Fail-First Rerun）**：从失败输出中自动提取最多 16 个失败目标（`unittest`、`pytest`、`playwright`、`jest`、`vitest`），写入 `[Fail-First Targets]` 反馈并在重试时先定向复测失败目标，通过后再跑全量验证（若返修已删除或重命名旧失败用例，定向复测缺失时自动回退执行完整测试套件）。用 `--from-next` 恢复暂停的接力且验证命令未变时会保留上一次验测结果，恢复后的第一次检查会先重跑失败目标。
- **`remote_env_error` 隔离**：远端传输中断、退出码 `255`/`126`/`127`、同步失败及磁盘/WSL/shell 环境报错自动归类为 `failure_domain="remote_env_error"`，触发节点熔断（`circuit_cooldown_secs`，默认 `300s`）并切换其他可用节点，全部失败且 `fallback_local=true` 时回退本机。失败分片不会掩盖另一分片的 `remote_env_error`。若 `fallback_local=false` 或不可恢复，则与代码失败严格隔离（不触发 Worker 重试、投机修补或升级循环，不扣减 Runner 可靠度——结对验测中断也不会把 Driver 记成可靠度失败，不写入缓存）。`hflow compute disable` 与 `hflow config set-compute --disable` 会写入 `enabled=false`、`mode=off` 并清空 `verify_host`，普通验测因此留在本机。
- **`--ui-host` 远程 UI 录制 + 本机评审**：`hflow ui-verify --ui-host auto|local|<ssh>`（以及 `run`/五队形 `--ui-host` 或 `HFLOW_UI_HOST`）将 Playwright/自定义录制命令卸载到远程节点，仅通过 SSH tar 流回传经过校验的常规文件（`recording.*`、`telemetry.json`、`keyframes/*`，无符号链接，总计 `<= 100 MiB`），VLM 视觉评审始终在**本机**运行以保凭据不出本机（`fallback_local=true` 时失败自动回退本机录制）。

```bash
hflow compute list                                        # 查看计算池节点、架构、WSL 与能力标签
hflow compute doctor                                      # 探测远程工具链、空闲资源与就绪状态
hflow config set-sre --enable --url <url> --token-env <name> --token-file <path> --timeout <seconds> --node-map <mapping> --notify-on-doctor # SRE 参数示例；令牌不写入 config.json
hflow config set-sre --disable --clear-node-map --no-notify-on-doctor # 关闭/清除映射/关闭 doctor 自动上报
hflow config set-sre --reset                             # 重置 SRE 配置
hflow compute doctor --notify-sre                         # 尽力上报真实节点故障
hflow compute test-sre [--host <alias>]                    # 发送测试告警，可指定节点别名
hflow compute enable --mode auto --hosts linux-host,win-wsl --exclude gpu-* --max-slots linux-host=3 --ui-host linux-host --verify-host local
hflow compute run --repo . --host auto --require python3,docker --timeout 600 --no-cache -- python3 -m pytest -q
hflow verify --host auto --shards 4 -- python3 -m unittest discover -s tests
hflow config set-compute --enable --mode remote --hosts alpha,beta --exclude gpu-* --max-slots alpha=3 --ui-host alpha --verify-host local --shard-verify --cache --fallback-local
hflow compute disable                                     # enabled=false、mode=off，并清空 verify_host
hflow ui-verify --repo . --url http://127.0.0.1:3000 --ui-host auto
hflow compute clear-cache --repo .                        # 清理当前仓库的 verify_cache 缓存
```

### 无守护进程 SSH + tmux 集群、OPC OS 与单文件分发

- **多机 SSH + tmux Fleet 与 Windows/WSL2 支持**：`hflow nodes` 并发探测本机与 `~/.ssh/config` 主机（支持 `ssh_skip_patterns` 过滤）；POSIX 探测非 `255` 失败或配置 `host_wsl_distros` 时自动经 `wsl -l -q` 发现 WSL2 Linux 发行版并复用 SSH `ControlMaster`。用 `--host auto|local|<alias>` 放置任务，用 `machine_concurrency` 设每机上限，可选配置 SSH 裸仓 Git Hub（`git_hub_host` / `git_hub_base`），用 `hflow sync-nodes`（或 `make release` / `auto_sync_nodes`）同步已验证单文件至远端节点（针对 WSL2 节点直接经 SSH `stdin` 流式写入 `~/.local/bin/hflow`，无需 `scp`）；`sync_skip_patterns` 过滤默认同步目标，而显式 `--hosts` 与配置的 `auto_sync_hosts` 会绕过 `sync_skip_patterns`。
  - **跨 run 主机并发感知、本地优先放置与远端基建熔断**：`Ledger.list_running_attempts` / `count_running_attempts_by_host`（零 SQLite 表结构变更；读取 `running`/`paused` run 中的 `running` attempt，过滤超过 `max_age_secs=7200.0` 或不可解析的陈旧记录，空主机名归一化为 `local`）会与探测到的 `FleetNode.active_sessions` / `active_jobs` 对账去重（避免重复计算已在远端运行的 `hf-*` tmux Worker，同时保留外部会话、探测后新启任务及与 tmux 互斥的本机 Herdr 任务），再注入 `FormationOrchestrator._compute_wave_budget()`（保底 `>= 1`）与 `_prepare` 的 `planned_jobs`。`balanced` 与 `turbo` 在 `--host auto` 时默认均留在本机，除非显式指定非本机 `--host` 或启用 `fleet.allow_remote_spillover=true`。`RemoteInfraCircuitBreaker` 在单节点连续 `3` 次远端基建失败（`Prepare remote worktree` / `Launch remote worker`）后自动冷却隔离（默认 `600s`）并回退本机；未检测到 WSL 发行版的 Windows 节点直接拒绝（`windows_missing_wsl_distro`）不再发送原始 POSIX shell 指令；超长 WSL/远端命令（`> 3,500` 字符）改走 `wsl -d <distro> -- bash -s` stdin / 远端临时脚本规避 Windows 命令行长度上限。
  - **远端 `git bundle` 流式回退与 `poll` 真实错误摘要**：Worker 无法直连 Git Hub（非 `255` 退出码且命中连接错误）时，`GitBranchHub.prepare_remote_worktree` 自动经 SSH `stdin` 流式导入 `git bundle`（`transport="bundle"`），跳过 hub 推送，故障转移抢救仅提交不推送（`push=False`），回收提交时经 SSH `stdout` 以 base64 bundle 拉回（`pull_remote_branch_bundle`）。`RemoteTmuxExecutor.poll` 在失败时附带去除 ANSI 的 `$marker.log` 尾部（`log_tail`）与单行摘要（最多 240 字符）写入 `error`，并在 `poll`、`read_log`、`tail`、`salvage_git_work`、`send`、`kill` 中统一透传 `wsl_distro`。
- **远端 CoW 缓存**：Linux SSH worktree 检出成功后，若 `~/.hflow-worktrees/<slug>/.warm-cache` 存在，会尽力用 `cp -a --reflink=always` 水合其中被 git 忽略的顶层及下一层 `node_modules`、`dist`、`build`、`out`。文件系统不支持 reflink 时，依赖回退为符号链接，构建产物做有界复制或干净跳过。水合不向 stdout 输出，也不导致 worktree 创建失败。`HFLOW_WORKSPACE_HYDRATION=off` 关闭该行为。
- **OPC OS 与 v1 兼容**：`--json-events` 输出 NDJSON 生命周期事件流；全面兼容 v2 `ExecutionSpec`（`repoPath`、`verifyCommand`、`qaPolicy`、`closeoutPolicy`）与 v1 `spawn` 批次。
- **零依赖单文件分发**：刻意**不是** `pip install` 包。[`scripts/build.py`](scripts/build.py) 将全部 **45 个纯标准库模块** 打进单个自包含可执行文件（`dist/hflow` → `~/.local/bin/hflow`，约 **4.9 MB**），内嵌 SHA-256 构建清单（`hflow --build-info`），原子替换并留存 `hflow.prev` 备份，同步 Skill/规则并安装两款 Herdr Mod（`mods/hflow-graph/` 与 `mods/hflow-workers/`，本机检测到 `herdr-app` 时自动执行 `herdr-app check` 校验）。

### 项目级研究文档沉淀（`hflow research`）

将调研、架构设计、RFC 与分析报告沉淀在目标仓库内，避免散落在临时或工具私有目录：

- **模块化实现**：`research.py` 是兼容门面，重导出公开研究 API。实现分布在 `research_io.py`（路径策略、fd 锚定文件操作与同步）、`research_index.py`（主题元数据与生成的 `INDEX.md`）、`research_ops.py`（主题初始化与主控沉淀）以及 `research_lifecycle.py`（简报上下文、worktree 发现、审计与抢救）。
- **统一 worktree 删除**：`worktree_gc.safe_remove_worktree()` 是带锁保护的统一删除原语，供 GC、closeout、executor、formations、v1 close 与 retro 共用。它持有已沉淀研究保护锁（或调用方提供的 `remove_guard`），复核受保护路径后再执行 `git worktree remove`。
- **7 级目录解析与路径围栏**：按优先级从高到低解析项目研究目录：`--research-dir` > `ExecutionSpec.research.root_dir` > `HFLOW_RESEARCH_DIR` > 仓库 `.hflow/research.json` > 命中的 `$HFLOW_HOME/rules/<pack>/rule.json` > `$HFLOW_HOME/config.json` 的 `research` > `docs/research`。配置文件（`.hflow/research.json`、`rule.json`、`$HFLOW_HOME/config.json`）、`ExecutionSpec.research.root_dir` 与 `HFLOW_RESEARCH_DIR` 拒绝绝对路径；CLI `--research-dir` 支持工作区内绝对路径（归一化为仓库相对路径），且所有读写仍执行逐层 `O_NOFOLLOW` 围栏，拒绝 `..`、符号链接与禁用目录。（提示：`qa_closeout.py` 与 `delivery.py` 在脏树暂存/自动提交时会忽略 `.hflow/`，如需共享 `.hflow/research.json` 请显式提交到 Git。）
- **标准主题结构与幂等索引**：主题目录固定为 `<research_dir>/<YYYY-MM-DD>-<slug>/`，含受限 YAML 1.2 frontmatter、`SUMMARY.md`（发布与索引扫描均受 **16 MiB** 上限约束；手工放入的 `>16 MiB` 摘要会在扫描索引时跳过，但不阻塞后续无关文档沉淀或更小摘要的 `--overwrite` 替换）与哨兵围栏管理的幂等 `INDEX.md`（`<!-- hflow-research-index:start -->` / `<!-- hflow-research-index:end -->`）。刷新已有 `INDEX.md` 依赖文件系统原子交换（macOS `renameatx_np` `RENAME_SWAP` / Linux `renameat2` `RENAME_EXCHANGE`），底层不支持时 fail-closed 拒绝覆写以防丢失并发保存。通过 `hflow research init <slug>|list|show <topic>|index|promote` 管理（`list` 与 `show <topic> [--full] [--doc]` 属于 Worker 只读数据面；`init <slug>`（其 `--doc` 在 `--dry-run` 与落盘前均拒绝 `SUMMARY.md` 及 `SUMMARY.md/*` 嵌套子路径）、`index [--check]`、`promote` 仅限主控）。`promote --topic <id|slug>`（配 `--create` 可新建主题）支持从 run 产物/笔记（`--from-run`、`--artifact`、`--task`、`--kind`、`--include-notes`）、隔离 worktree（`--from-worktree`、`--path`、`--include-ignored`）或外部文件（`--from`、`--as`、`--assets-subdir` / `--no-assets-subdir`）沉淀，内置 SHA-256 幂等去重、冲突策略（`--overwrite` / `--rename-on-conflict`）、`--dry-run` 预览与隐私检查（`--privacy-check block|warn|off`）；`research.promoted` 账本事件严格执行单条 12 KiB UTF-8 JSON 预算（大批量自动分片，单条超限或会被账本截断时在写盘前 fail-closed 中止）；本机默认策略通过 `hflow config set-research` 配置。
- **简报规范与连续上下文注入**：非 mock Worker 简报自动注入按角色和写范围定制的 `[项目内研究文档沉淀规范]`，严禁将报告写入 `.claude/`、`~/.claude/plans/`、宿主 `brain/scratch`、`/tmp` 等目录；可在 `ExecutionSpec.research` / `.hflow/research.json` / `rule.json` / `$HFLOW_HOME/config.json` 中可选设置 `research.topic_slug`（`topicSlug`，须为 `<research_dir>` 下的单个安全目录名，严格校验防路径逃逸）以引导 Worker 写入指定主题目录，也可在 `ExecutionSpec` 中设置可选的 `designDocPath`（`design_doc_path`）将设计文档路径直接附入简报目标；非 `qa_fix`、非 mock Worker 还会注入有界且已脱敏的只读 `[项目已有研究索引摘要]`（由扫描 `<research_dir>` 下各主题 frontmatter/元数据生成，默认 `max_context_topics=8`、`max_context_chars=1600`，可用 `HFLOW_RESEARCH_CONTEXT=0|1` 覆盖）。
- **自动索引、抢救与清理保护**：`auto_index_on_closeout` 开启且研究目录有变更时，`closeout` 与 `deliver` 自动刷新 `INDEX.md`。`worktree_gc.py` 在未显式传入 v3 `hflow stop --apply --discard-unmerged`（直接移除 worktree 且不做抢救）时保护含未沉淀研究文件的 worktree（原因 `unpromoted_research`）以及 SQLite 账本记录的已沉淀研究目标（含单次 `--research-dir` 写入的被忽略文件，`hflow stop --apply` 在 `ledger_io_lock` 下实时复核），而旧版 v1 `hflow close --batch <id>` 遇未合并研究默认保留并部分关闭，除非显式传入 `--force`（直接移除 worktree 且不做抢救）；`salvage_worktree_research()` 在 closeout 清理主/辅助 worktree 与保留赛马落败分支时（默认 `preserve_race_losers=true`）将未合并/未跟踪/被忽略研究文件归档为 `research_salvage` 产物，同时按 run 收尾、独立 closeout、队形自动收尾与活跃协调器中止清理也都会在 `ledger_io_lock` 下保留含 SQLite 账本已沉淀研究目标（含单次 `--research-dir` 写入的被忽略文件与沉淀后修改副本）的 worktree；`hflow prune` 默认保护未沉淀研究产物并输出带 `promote` 提示的 `unpromoted_research` 提醒，同时在目录级建议锁下串联实时静默 SQLite 重载与销毁动作，全程保护所有 SQLite 账本记录的已沉淀研究目标（含沉淀后被用户修改过的副本），覆盖媒体、`pruned.json`、规则证据、UI 临时目录、retro 归档、evolve 备份/队列、临时目录清理以及托管 Git worktree。

### sTLA+ 形式化验证（`formal/`）

- **4 份有界规格、27 个负向变异**：[`formal/`](formal/) 对 `herdr-flow` 最高风险并发状态机进行 sTLA+ 建模（`DeliveryGuardrails`、`DagSpeculativePipeline` 含 3 种基线模式、`WorktreeGcSafety` 与 `ComputePoolLease`），共 **6** 组基线 TLC 配置、**27** 个定向负向变异对照（`4 + 6 + 9 + 8`，在 `DagSpeculativePipeline` 上新增 `drop_sibling_cancel` 与 `wrong_merge_finish`）以证明被建模的关键安全不变量与活性属性在护栏遭破坏时确实触发、**4** 份白话视图模块（`formal/views/*.view.mjs`）以及记录 `sync_commit` 与 `19` 项基线源码发现（`18` 项待修、`1` 项已解：`DG-05`）的 `formal/manifest.json`。
- **零依赖校验器与优雅跳过**：运行 `make test-formal`（执行 `python3 scripts/formal_check.py --require-stla`）、`python3 scripts/formal_check.py --list` 或 `python3 scripts/formal_check.py --spec <id> --skip-mutations --json`。按 `--stla-bin` > `HFLOW_STLA_BIN` > `PATH` > `~/.local/bin/stla` 查找 `stla`（将 `PATH` 中发现的相对路径二进制解析为绝对路径）；遇到空清单时 fail-closed（`status="invalid_manifest"`，退出码 `1`）；TLC 在临时 `-metadir` 中以 `-workers 1 -noGenerateSpecTE` 运行（不在仓库残留 `states/` 或 `*_TTrace_*`）；未加 `--require-stla` 且缺少 `stla` 时以 `0` 退出并返回 `status="skipped_no_stla"`。
- **仓内本地 Skill**：[`.agents/skills/verify-herdr-flow-formal/SKILL.md`](.agents/skills/verify-herdr-flow-formal/SKILL.md) 汇总了白话属性表、覆盖映射、漂移维护流程与如实记录的已知问题。该 Skill 仅保留在**本仓库内**，**不会**被 `scripts/build.py --install` 自动同步到宿主目录。

<a id="quick-start"></a>

## 快速开始（90 秒）

**前置要求**：macOS 或 Linux（POSIX `fcntl`）、Python 3.10+、Git，以及至少一款已认证的 Coding CLI（`codex`、`claude`、`cursor-agent`、`grok`、`omp` 或 `agy`）。运行真实 `race` 或跨族 `audit` 需要**至少两个健康模型族**及跨族只读审计员。Herdr Desktop（`herdr-app` + `hc`）可选（提供可视化分屏与原生 GPUI 图谱页，未安装时可用无头或 SSH + tmux）。仅受保护仓库走 PR 收尾时才需要 `gh`。

```bash
# 1. 克隆、构建、校验并安装 ~/.local/bin/hflow（连同 Skill、规则与 Herdr Mod）
git clone https://github.com/magele758/herdr-flow.git
cd herdr-flow
./scripts/install.sh --no-sync-nodes
export PATH="$HOME/.local/bin:$PATH"

# 2. 体检本机 CLI、逻辑槽位解析与离线契约
hflow doctor
hflow models show
hflow selftest --tier all-offline
```

```bash
# 3. 直接在本仓库内零副作用预览赛马计划（不产生任何未跟踪文件）
hflow race '优化安装指引的可读性与首屏清晰度' \
  --paths README.md \
  --hypothesis '先给环境要求与 doctor 体检，再给安装命令' \
  --hypothesis '先给一键安装与可运行的 dry-run 示例' \
  --verify 'python3 scripts/check.py --tier l0' \
  --host local --dry-run
```

想直接跑通一次**完整、可复制执行的沙箱实战**？在 `/tmp/hflow-demo` 建一个临时小仓库，并把 spec JSON 写在仓库之外（`/tmp/race-demo.json`），避免脏工作区快照把临时 spec 一并打进分支：

```bash
set -euo pipefail

# 创建一个自带真实单测的临时演示 Git 仓库
DEMO_REPO=/tmp/hflow-demo
rm -rf "$DEMO_REPO" && mkdir -p "$DEMO_REPO"
git -C "$DEMO_REPO" init -q
printf 'def add(a, b):\n    return a + b\n' > "$DEMO_REPO/calc.py"
printf 'import unittest, calc\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(calc.add(2, 3), 5)\n' > "$DEMO_REPO/test_calc.py"
git -C "$DEMO_REPO" add calc.py test_calc.py
git -C "$DEMO_REPO" commit -q -m "init: calc baseline"

# 把赛马 spec 写在目标仓库之外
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

# 先预览，再正式执行；校验 ok 与 awaiting_closeout 后再调用收尾
hflow race --spec-file /tmp/race-demo.json --dry-run
RACE_JSON=$(hflow race --spec-file /tmp/race-demo.json --json)
RUN_ID=$(printf '%s' "$RACE_JSON" | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d.get("ok") and d.get("status") == "awaiting_closeout" and d.get("run_id"), d
print(d["run_id"])
')

hflow closeout --run "$RUN_ID"             # 预览计划（须传入非空 --run）
hflow closeout --run "$RUN_ID" --apply     # 核对无误后再显式落地

# 自主交付预览（manual 默认只出计划；启用 judge / strict 后经异构高档 Release Judge 落地）
hflow deliver --run "$RUN_ID" --plan

# 执行器清单与模型漂移巡检（零侵入、默认影子沙箱只读探测）
hflow executors list
hflow models diff

# UI 录像门禁：功能验收标准与双轨审查
hflow ui-verify --run "$RUN_ID" --ui-criteria "主操作可成功完成" --ui-dual-review

# 磁盘与终端回收（未传 --apply 仅 dry-run；默认清理已结束 hf-* Herdr 终端，保留 JSON 判决、活跃 run 与当前终端）
hflow prune
hflow prune --days 7 --max-mb 500 --apply
hflow prune --all-finished-terminals --apply # 额外清理非 hf-* 已结束 Herdr 终端（hc rm，不杀活面板）

# 停止 v3 run（先出计划；--apply 才执行；仅在明确允许丢弃独有提交时加 --discard-unmerged）
hflow stop --run "$RUN_ID"
hflow stop --run "$RUN_ID" --apply
hflow stop --run "$RUN_ID" --apply --discard-unmerged

# AGY 官方 OAuth 切号 + 本机 Herdr agy 标签页优雅原地重载
hflow agy-switch --dry-run
hflow agy-switch                           # 官方 logout/login/usage，随后重载符合条件的标签页
hflow agy-switch --reload-only             # 不重新登录，仅原地重载本机符合条件的 Herdr agy 标签页

# 随时打开本机回环交互图谱（前台运行，Ctrl-C 退出）
hflow ui --run "$RUN_ID"
```

<a id="reference"></a>

## 参考手册

<details>
<summary><strong>全部 44 个 CLI 命令</strong></summary>

| 分组 | 命令 | 用途 |
| :--- | :--- | :--- |
| 编排调度 | `hflow run` | 通用入口（`--mode auto\|solo\|race\|relay\|pair\|decompose\|audit`、`--from-next`、`--host`、`--json-events`） |
| 编排调度 | `hflow race` | 异构多候选赛马快捷命令 |
| 编排调度 | `hflow relay` | 跨会话 `Next` 检查点接力快捷命令 |
| 编排调度 | `hflow pair` | Driver + Navigator `@mention` 结对快捷命令 |
| 编排调度 | `hflow decompose` | 契约优先流式 DAG 分片拆解快捷命令 |
| 编排调度 | `hflow audit` | 冻结 SHA 隔离只读盲审快捷命令 |
| 编排调度 | `hflow closeout` | v3 按 run 计划优先收尾；仅加 `--apply` 改动 Git / PR |
| 编排调度 | `hflow stop` | v3 按 run 先出停止计划；`--apply` 才请求停止与安全回收，`--discard-unmerged` 显式允许丢弃独有提交，`--keep-git` 跳过 Git 回收 |
| 编排调度 | `hflow deliver` | 自主交付与异构高档 Release Judge（`--plan`、`--approve`、`--resume`、`--autonomy`、`--delivery-target`、`--no-inbox`、`--judge-timeout`、`--list`、`--status`、`--dismiss`、`--dismiss-stale`、`--older-than-hours`、`--reason`） |
| 数据面 | `hflow mention` | 在绑定 run 内发送持久化 `@mention` |
| 数据面 | `hflow note` | `add` · `next`（发布不可变 `Next` 检查点） |
| 数据面 | `hflow wait` | 等待 run 事件（`--for`、`--quorum`、`--heterogeneous`）或 v1 `--batch` |
| 数据面 | `hflow artifact` | `add` · `list` SHA-256 产物 Manifest |
| 数据面 | `hflow verdict` | `submit` · `show` · `compare`（`compare` 仅主控，接收 `--audit` 与 `--against`） |
| 数据面 | `hflow board` | `show` · `apply`（`apply` 仅主控） |
| 数据面 | `hflow status` | 查看绑定 run、`--runs` 列表或 v1 `--batch`（动态展示 Cursor 槽位实际解析模型） |
| 数据面 | `hflow research` | `init <slug>`（`--title`、`--date`、`--tags`、`--status`、`--summary`、`--run`、`--doc`、`--reuse`、`--dry-run`）· `list`（`--status`、`--tag`、`--run`、`--since`、`--limit`）· `show <topic>`（`--full`、`--doc`）· `index`（`--check`、`--dry-run`）· `promote`（必填 `--topic`，支持 `--create`、`--title`、`--date`、`--from-run`、`--artifact`、`--task`、`--kind`、`--include-notes`、`--from-worktree`、`--path`、`--include-ignored`、`--from`、`--as`、`--assets-subdir`/`--no-assets-subdir`、`--overwrite`、`--rename-on-conflict`、`--privacy-check`、`--dry-run`）—— 项目级研究文档沉淀（`list` 与 `show` 允许 Worker 只读调用且固定绑定当前 run 仓库，跨仓 `--repo` 与 `--research-dir` 返回退出码 `3`；`init`、`index` 与 `promote` 仅限主控，Worker 调用返回退出码 `3`；主控支持 `--repo`、`--research-dir`、`--json`） |
| 可视化观测 | `hflow graph` | 导出快照（`unicode`、`ascii`、`mermaid`、`json`、`html`） |
| 可视化观测 | `hflow watch` | 交互式备用屏终端观察器 |
| 可视化观测 | `hflow ui` | 本机回环 Web UI（`127.0.0.1`，SVG + SSE + `/config` + 视频检查器） |
| 模型与规则 | `hflow models` | `show` · `refresh` · `list` · `pin` · `unpin` · `stats` · `doctor` · `diff` · `register`（`--discover` 或省略目标进入发现；注册支持 `CLI MODEL_ID` / `CLI:MODEL_ID`、`--slot`、`--tier` / `--extra-tier`、`--policy`，默认 `pin`；默认追加档位池，`--prepend` 改为前插，`--no-tier` 不加入；`--include-pattern` 可重复；发现可用 `--cli`、`--include-fast`、`--include-disabled`；`--discover` 不能与位置参数并用，直接注册会拒绝这些发现专用旗标，发现模式会拒绝 `--policy`、`--slot`、`--tier`、`--extra-tier`、`--prepend`、`--no-tier`、`--include-pattern`、`--overwrite`、`--force`、`--dry-run` 等注册专用旗标；`--refresh` 先刷新目录，`--dry-run` 只预览，`--overwrite` 覆盖同名槽位并去掉大小写或别名残留键，`--force` 忽略目录缺失或策略拦截；`--json` 输出 JSON） |
| 模型与规则 | `hflow executors` | `list` · `show` · `probe`（默认 `--sandbox shadow`，支持 `--model`）· `events`（6-CLI 声明式清单、只读探针与漂移事件） |
| 模型与规则 | `hflow config` | `ui`（默认可视化配置中心）· `show` · `set-executor` · `add-model` · `remove-model` · `set-slot` · `delete-slot` · `restore-slot` · `set-ui-verify` · `set-view` · `set-profile` · `set-delivery` · `set-compute` · `set-research`（`--default-dir`、`--inject-context`、`--max-context-topics`、`--max-context-chars`、`--auto-index`、`--privacy-check`、`--reset`、`--json`）· `set-sre` · `set-sound` |
| 模型与规则 | `hflow sound` | `play [--sound PRESET] [--file PATH] [--force] [--json]` — 显式播放完成提示音（适合多 Wave 终局兜底）；默认遵守 `HFLOW_SOUND=0`、`CI` 与 `enabled=false`，传 `--force` 强制播放 |
| 模型与规则 | `hflow rules` | `list` · `match` · `show` · `check` · `init` · `init-delivery` |
| 模型与规则 | `hflow cursor-models` | 列出 `cursor-agent` 本机可用模型 ID |
| 模型与规则 | `hflow agy-switch` | 官方 `agy` OAuth 切号（`logout` / `login --no-browser` / `usage`）+ 本机 Shell 托管 Herdr `agy` 终端优雅原地重载（`agy -r <uuid>` / `agy -c`；`--dry-run`、`--reload-only`、`--include-working`、`--continue-only`、`--no-reload`、`-f`、`--json`） |
| 验证与演进 | `hflow verify` | 独立验测入口，支持干净树 `verify_cache`、远程计算池卸载（`--host auto\|local\|<ssh>`）、测试自动分片（`--shards [auto\|N\|1]`）与 `--no-cache` |
| 验证与演进 | `hflow ui-verify` | UI / 工作流录像验证（`--driver playwright\|skydive\|koto`；Skydive 为本机 macOS 桌面 E2E，支持 `--skydive-prompt` / `--skydive-prompt-file` / `--skydive-timeout`；Koto 为无额度限制本机回环桌面 E2E，支持 `--koto-prompt` / `--koto-prompt-file`、`--koto-url`、`--koto-target-app`、`--koto-max-turns`、`--koto-timeout` 与 `--koto-confirm-policy fail_closed`；可用重复 `--server-log` 关联新增服务端日志，或用 `--server-log-command` 合并采集后命令输出；`--ui-criteria`、`--ui-dual-review`、`--reviewer`、`--review-mode`、Playwright/自定义驱动的 `--ui-host auto\|local\|<ssh>` 远程录屏 + 本机评审；自动 VLM 链 `agy` → `codex` → `grok`）；子命令 `show`、`waive` |
| 验证与演进 | `hflow prune` | 计划优先的磁盘与终端回收：UI 草稿、过期/超额录像媒体与 UI 关键帧（`.mp4`/`.webm`/`.png`/`.jpg`/`.jpeg`/`.webp`）、`rule-evidence` 规则评估产物及遗留临时快照（`settings-pinned`、`baseline-*`）、遗留 `hflow-*` 临时目录（含已过期的只读 `hflow-audit-*` 审计快照，以及超龄未入账 `hflow-*` 关联 git worktree 交由安全 Git GC；macOS 临时目录扫描会容忍 `getconf DARWIN_USER_TEMP_DIR` 超时/错误，并将其路径与 `tempfile.gettempdir()`、`/tmp` 按 realpath 去重，避免覆写 `TMPDIR` 时遗漏系统临时目录）、已结束/失联 run 的孤儿活跃 `hf-*` Worker 终端与已结束 `hf-*` Herdr 终端（`hc rm`，不杀活面板），并规划/回收过期僵尸 `judging` 交付（阈值 `max(900 秒, 3 × 裁判超时)`）以及过期复盘包与演进备份。支持 `--days`（默认 `7`）、`--max-mb`（默认 `500`）、`--tmp-hours`（默认 `24`）、`--rule-evidence-days`（默认 `7`）、`--rule-evidence-max-mb`（默认 `1024`）、`--retro-days`（默认 `30`）、`--awaiting-closeout-days`（默认 `14`）、`--no-scratch` / `--no-media` / `--no-rule-evidence` / `--no-tmp` / `--no-terminals`（仅跳过孤儿活跃终端） / `--no-finished-terminals`（跳过已结束终端） / `--no-evolve`（跳过复盘包与演进备份清理），以及与 `--no-finished-terminals` 互斥的 `--all-finished-terminals`（额外纳入非 `hf-*` 已结束终端）；`--apply` 才执行删除/回收并将过期 `judging` 标为 `failed`；Git worktree/分支 GC 先出计划，仅处理 `hf-` worktree 与 `opc/`、`hf-` 分支；执行前检查协调器活性并对协调器已死亡的 run 做 reconciliation。回收保留含独有提交的分支；只有 `hflow stop --apply --discard-unmerged` 才显式允许丢弃这些提交；保留 JSON 判决、交付行、活跃 run（孤儿活跃终端保护 `running`/`paused`，其余类别含 `rule-evidence` 与已结束终端另保护保护期内的 `awaiting_closeout` 与活跃 `ui-verify/.active.pid` 锁）与调用方自身终端（`HC_TERMINAL_ID`），从不删除演进队列或仍有效的 undo 备份，且不跟随符号链接。已结束终端清单只读 `terminals.json`（不启动 core）；未关闭的 legacy 批次会保留，机器限定地址或其它账本上的终端仅在该账本证明 run 已非活跃或已不存在时才移除。清单读取失败是错误。删除前会重读 SQLite。`HC_SOCKET` 决定会话；`HFLOW_HOME` 不会挡住默认家目录中未关闭的 legacy 批次 |
| 验证与演进 | `hflow doctor` | 本机主机、Herdr、CLI 与模型栈实时体检，含只读 `l2.core.shell_hygiene` 检查（针对孤儿 `zsh` `ppid=1`、总 `zsh`、`gitstatusd` 风暴与已结束 Herdr 终端堆积仅报 `WARN` 从不 `FAIL`，`WARN` 时文本输出打印 `fix:` 修复建议；`--json` 在磁盘上的 Herdr 终端清单可读时附带顶层 `finished_hc_terminals` 字段（含 `hc` 不在 PATH；会话由 `HC_SOCKET` 决定，否则为 `HC_SESSION`；该检查不启动 Herdr core）） |
| 验证与演进 | `hflow selftest` | `--tier l0\|l1\|l2\|l3\|all-offline\|all`、`--repo-tests`、`--require-cli`、`--live-smoke`、`--smoke-runner`、`--model`、`--sandbox shadow\|host`（默认 `shadow`）、`--no-record` |
| 验证与演进 | `hflow evolve` | `status [--all]` · `recommend [--id]` · `apply [--id] [--plan\|--dry-run]`（省略 `--id` 保留本机自愈；`--plan` / `--dry-run` 只预览）· `export-fixture --id` · `dismiss --id`（`prp-*` 驳回提案，否则将 `inc-*` 故障标为 `ignored`）· `snooze --id [--days]`（默认 `7`）· `undo --id` · `review [--run] [--repo] [--llm] [--runner]`（默认 `auto`）`[--plan]` |
| 验证与演进 | `hflow retro` | 一键复盘分析；存在待审演进提案时追加提示；`--review`、`--fix`、`--fix --apply` |
| 多机集群 | `hflow nodes` | 探测本机与已配置 SSH 主机 |
| 多机集群 | `hflow sync-nodes` | 将已验证单文件 `hflow` 同步至纳管 SSH 主机 |
| 多机集群 | `hflow compute` | `list` · `doctor [--notify-sre]` · `run --repo --host --require --shards --timeout --no-cache -- <command>` · `test-sre` · `enable` · `disable` · `clear-cache`，管理远程计算池节点探测、能力路由、分片执行、可选 SRE 告警测试/上报、开关配置与 `verify_cache` 清理 |
| v1 兼容 | `hflow spawn` | 拉起 v1 Worker 批次（`shared` 或 `worktree`，上限 16 路；含 120 秒启动卡死快速失败检测） |
| v1 兼容 | `hflow tail` | 查看 v1 批次 Worker 实时状态与终端尾部 |
| v1 兼容 | `hflow retry` | 原地重跑失败的 v1 Worker（保持或切换 Runner） |
| v1 兼容 | `hflow fix` | 向活跃 v1 Worker 原会话发回 Review 返修意见 |
| v1 兼容 | `hflow merge` | 合并 v1 worktree 批次 |
| v1 兼容 | `hflow close` | 通过 `--batch` 关闭 v1 批次并清理终端与 worktree（可选 `--force` 强制删除含未合并研究文档的 worktree） |
| 元信息 | `hflow version` | 打印 `hflow 3.0.0`（支持 `--json`） |

全局参数：`-C <repo>` 切换目标仓库目录。`run` 与五个队形快捷命令共享常用参数：`--spec-file`、`--target-sha`、`--from-next`、`--mainline-verdict`、`--incremental-from <sha>`、`--prior-verdict <id>`、`--subtasks-file`、`--research-dir`、`--isolation auto|shared|worktree`、`--complexity simple|medium|complex`、`--risk-tier`、`--max-fix-rounds`、`--max-pair-cycles`、`--post-mode`、`--allow-same-family`、`--skip-audit`、`--dry-run`、`--auto-closeout`、`--auto-push`、`--protected`、`--no-viz`、`--view auto|hidden|split|tabs`、`--delivery auto|manual|judge|strict`、`--delivery-target`、`--ui-verify`、`--ui-verify-mode`、`--ui-url`、`--ui-reviewer`、`--ui-criteria`（可重复）、`--ui-dual-review`、`--ui-host auto|local|<ssh>`、`--no-quota-failover`、`--max-quota-failovers N`、`--json`、`--json-events`。审计调用在 `qa_round>=2` 起使用增量重审；连续 2 轮不收敛时，内置 QA 与重复外层审计返回结构化 `needs_human_triage`。超大差异（总计超过 3,000 行或单文件超过 1,500 行）发出非阻断拆分 PR 提示。旧版 v1 批次用 `--no-auto-failover` 关闭自动故障转移。本地全速运行使用 Turbo Execution Profile 旗标 `--turbo`、`--profile auto|balanced|turbo` 与 `--max-concurrent`（见上文「Turbo Execution Profile」）。

</details>

<details>
<summary><strong>环境变量</strong></summary>

**用户可配置变量**

| 变量 | 作用 |
| :--- | :--- |
| `HFLOW_HOME` | 状态、账本、模型目录、规则与可视化缓存根目录（默认 `~/.herdr/hflow`） |
| `HFLOW_LEDGER_DB` | 覆盖 SQLite 账本路径（默认 `$HFLOW_HOME/ledger.db`） |
| `HFLOW_MAX_CONCURRENT_JOBS` | 默认单机并发上限（默认 `16`，钳制在 `1–64`） |
| `HFLOW_PROFILE` | 执行档覆盖：`balanced`（默认）或 `turbo`。设为已知档名时优先于 `HFLOW_TURBO` |
| `HFLOW_TURBO` | 设为 `1`（`true`/`yes`/`on`/`turbo`）即选择 Turbo Execution Profile；`0`（`false`/`no`/`off`/`balanced`）保持均衡档 |
| `HFLOW_VIEW` | 覆盖本机默认 Worker 视图模式（`hidden`、`split` 或 `tabs`；默认 `hidden` 不抢焦点） |
| `HFLOW_INTERNAL_MULTI_AGENT` | 设为 `0`（`false`/`off`/`no`）关闭两个档位的 Worker 简报自适应内部多 Agent 指令，覆盖 Turbo 的 `simple` 任务与全深度审计 |
| `HFLOW_STRAGGLER_MIN_SECS` | 隔离 `decompose` 触发单长尾残余分片轻量异构热备对冲的最小运行时长秒数（默认 `60`） |
| `HFLOW_DELIVERY` | 覆盖自主交付级别（`manual`、`judge` 或 `strict`；默认 `manual`） |
| `HFLOW_DELIVERY_TARGET` | 覆盖自主交付默认目标（`local_commit`、`local_merge`、`push_branch`、`open_pr`、`pr_auto_merge` 或 `custom_ship`；默认 `pr_auto_merge`） |
| `HFLOW_DELIVERY_INBOX` | 设为 `0`/`false`/`no`/`off` 或 `1`/`true`/`yes`/`on` 覆盖 `delivery.notify_inbox`（`needs_human` 时是否发 Plannotator Inbox 决策卡，默认 `true`） |
| `HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS` | 覆盖 Release Judge 无头裁判超时秒数（默认 `300`，钳制 `30–1800`） |
| `HFLOW_RULE_CHECK_TIMEOUT` | 覆盖仓库 Rules 非 `produce` 检查超时秒数（默认 `300`，正整数钳制在 `30–7200`；非法或非正值回退至 `rule.json` 的 `timeout_secs` 或 `300`） |
| `HFLOW_RULE_PRODUCE_TIMEOUT` | 覆盖仓库 Rules `--produce` 检查超时秒数（默认 `1800`，正整数钳制在 `30–7200`；非法或非正值回退至 `rule.json` 的 `produce_timeout_secs` 或 `1800`） |
| `HFLOW_DISABLE_ADAPT_HOOKS` | 设为 `1` 关闭任务后 / 运行后本地执行器适配钩子与漂移事件落盘 |
| `HFLOW_DISABLE_EVOLVE` | 设为 `1`/`true`/`yes`/`on` 关闭运行后自动演进审查，并跳过已批准经验向简报的注入 |
| `HFLOW_EVOLVE_NOTIFY` | 运行后审查通知方式：`inbox`、`terminal` 或 `off`（默认 `inbox`）。`off` 同时抑制 stderr 待审提案提示 |
| `HFLOW_SELFTEST` | 设为 `1` 时跳过运行后自动演进审查 |
| `HFLOW_DISABLE_WATCHDOG` | 设为 `1` 可禁用后台协调器看门狗；协调器被 SIGKILL 时，该看门狗会回收 run 终端并取消该 run |
| `HFLOW_VIZ` | 设为 `0`（`false`/`off`/`no`）关闭自动图谱发布与 Herdr 后台开页 |
| `HFLOW_GIT_HUB_HOST` / `HFLOW_GIT_HUB_BASE` | 多机集群可选 SSH 裸仓 Git Hub（未设时按需回退 `origin`） |
| `HFLOW_COMPUTE_POOL` | `off` / `auto` / `remote`（或 `0`/`1`/`true`/`false`/`yes`/`no`）；覆盖 `compute_pool.enabled` 与 `compute_pool.mode`（默认关闭） |
| `HFLOW_VERIFY_HOST` | `auto`、`local` 或 SSH 主机别名；覆盖 `compute_pool.verify_host`（非 `local` 值会在计算池未开启时自动以 `auto` 模式启用） |
| `HFLOW_UI_HOST` | `auto`、`local` 或 SSH 主机别名；覆盖 `compute_pool.ui_host`，指定远程 UI 录制节点 |
| `HFLOW_SRE_WEBHOOK_URL` | 可选 AegisFleet 告警端点；SRE 告警通过 `POST /webhooks/alert` 上报 |
| `HFLOW_SRE_TOKEN_ENV` | 读取 SRE Bearer 令牌的环境变量名（默认：`AEGIS_WEBHOOK_TOKEN`） |
| `HFLOW_SRE_TOKEN_FILE` | 可选令牌文件路径；令牌内容绝不写入 `config.json` |
| `HFLOW_SOUND` | 设为 `0`（`false`/`no`/`off`）关闭完成提示音；`1`（`true`/`yes`/`on`）开启。覆盖 `$HFLOW_HOME/config.json` 中的 `sound.enabled` |
| `HFLOW_SOUND_FILE` | 自定义完成提示音文件路径，或内置预设名 `cow-mooing`。覆盖 `sound.custom_file` / `sound.sound` |
| `HFLOW_SOUND_TRIGGERS` | 逗号分隔的自动提示音触发点（`deliver`、`closeout`、`run`、`audit`、`v1_batch` 或 `none`；默认：`deliver,closeout`）。覆盖 `sound.triggers` |
| `HFLOW_RESEARCH_DIR` | 覆盖相对于仓库根的项目研究文档根目录（默认 `docs/research`；优先于 `.hflow/research.json` 与更低配置层，被 `ExecutionSpec.research.root_dir` 与 `--research-dir` 覆盖） |
| `HFLOW_RESEARCH_CONTEXT` | 设为 `0`/`1`（`false`/`true`/`no`/`yes`/`off`/`on`）关闭或强制向 Worker 简报注入只读 `[项目已有研究索引摘要]`（由扫描 `<research_dir>` 下各主题 frontmatter/元数据生成，覆盖 `research.inject_context`） |
| `HFLOW_STLA_BIN` | 指定 `scripts/formal_check.py` 使用的 `stla` 可执行文件路径或命令名（优先于 `PATH` 与 `~/.local/bin/stla`，被 `--stla-bin` 覆盖） |
| `HFLOW_WORKSPACE_HYDRATION` | `auto`（默认）、`cow`、`symlink`、`copy` 或 `off`。`auto` 把被忽略的依赖和构建产物以写时复制水合进隔离 worktree 与验收克隆；非 CoW 文件系统上依赖用符号链接、产物做有界复制。`off` 关闭水合。可选 `.hflow/hydrate.json` 提供仓库默认（包含、排除与回退上限）；本变量覆盖文件中的模式 |
| `HFLOW_UI_VERIFY` | 覆盖 `ui_verify.mode`（`off`、`auto` 或 `always`） |
| `HFLOW_UI_VERIFY_REVIEWER` / `HFLOW_UI_VERIFY_MODEL` / `HFLOW_UI_VERIFY_EFFORT` | 覆盖 UI-verify 多模态审查者、模型或推理档 |
| `HFLOW_KOTO_URL` | 覆盖 `hflow ui-verify --driver koto` 的本机回环 Koto HTTP 地址（默认 `http://127.0.0.1:8790`；仅允许 `127.0.0.1`、`localhost` 或 `::1`） |
| `HFLOW_PLAYWRIGHT_NODE_MODULES` | 内置 Playwright 录屏的额外 Node 模块搜索路径 |
| `HFLOW_SOURCE_REPO` | 覆盖 `hflow retro --review/--fix` 使用的本机 `herdr-flow` 源码目录 |
| `HFLOW_AGY_MODEL` | 通过环境变量固定 `agy` 槽位模型 |
| `HFLOW_CURSOR_MODELS_JSON` / `HFLOW_CURSOR_UNIFIED_MODELS_JSON` | 旧版 Cursor 槽位模型 JSON 覆盖表 |
| `HERDR_APP_HOME` | 覆盖 Herdr Desktop 配置目录（默认 `~/.config/herdr-app`） |
| `NO_COLOR` / `TERM` | 禁用 ANSI 彩色（`NO_COLOR`）；`TERM=dumb` 切换纯 ASCII 渲染 |

**运行时自动注入变量（由 `hflow` / Herdr 注入，勿手工设置）**

| 变量 | 注入目标 |
| :--- | :--- |
| `HC_TERMINAL_ID` | 由 Herdr 注入；启用多列分屏编排与后台图谱页自动打开 |
| `HFLOW_WORKER`、`HFLOW_RUN_ID`、`HFLOW_TASK_ID`、`HFLOW_ATTEMPT_ID`、`HFLOW_ACTOR`、`HFLOW_ROLE` | 绑定 Worker CLI 气闸身份 |
| `HFLOW_REVIEW_WORKER` | 由 `hflow retro --review/--fix` 注入为 `1`；跳过运行后自动演进审查与简报经验注入 |
| `HFLOW_UI_VERIFY_DIR` | 传给 `ui-verify --command` 的暂存目录，用于产出 `.mp4`/`.webm` |
| `HFLOW_RULE_*` | 传给仓库规则钩子脚本的上下文变量（`PACK_ID`、`STAGE`、`REPO_ROOT`、`WORK_DIR`、`TARGET_SHA`、`BASE_SHA`、`APPLY`、`PRODUCE`、`ARTIFACT_DIR`、`RESULT_FILE`） |

</details>

<details>
<summary><strong>本机 <code>$HFLOW_HOME/config.json</code> 配置结构</strong></summary>

本机主机配置、执行档位、Turbo 参数、Worker 视图、自主交付默认策略、计算池配置、自定义模型、槽位固定与 UI 验证默认值均保存在 `$HFLOW_HOME/config.json`。所有字段均可选。`hflow config` 以原子方式编辑同一文件。配置中心的「执行器与可用模型」页管理执行档位、Worker 默认视图 `hidden|split|tabs`、自主交付和计算池，「视觉验证」页管理 `ui_verify`。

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
  "default_view": "hidden",
  "machine_concurrency": { "local": 12, "build-box": 8 },
  "auto_sync_nodes": false,
  "auto_sync_hosts": ["build-box"],
  "git_hub_host": "your-ssh-git-hub",
  "git_hub_base": "~/hflow-git-hub",
  "ssh_skip_patterns": ["bastion*"],
  "sync_skip_patterns": ["offline-box*"],
  "source_repo": "~/src/herdr-flow",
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

> **兼容提示**：`hflow config set-view` 与配置中心将默认视图持久化为顶层 `default_view`（同时兼容读取旧键 `worker_view`，并在 `hflow config show --json` 中通过 `worker_view` 字段展示生效状态）。顶层 `cursor_models` / `cursor_unified_models` 仍作为未设 `model_stack.pins` 时的回退兼容项；新配置建议统一使用 `model_stack.pins` 或 `hflow config`。此外，`build.py --install` 会自动写入 `source_repo`（含仅安装 CLI 模式）。

</details>

<details>
<summary><strong>Decompose DAG 任务板示例</strong></summary>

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
<summary><strong>目录结构与 Makefile 目标</strong></summary>

```text
src/hflow/                # 45 个纯标准库模块，单文件打包至 ~/.local/bin/hflow
  __init__.py             包入口与版本元信息
  contracts.py            冻结 v3 数据类、退出码、GraphSnapshot v1 与用户配置
  executor_manifest.py    6-CLI 声明式执行器清单注册表与安全本机 JSON 覆盖
  adapt_observer.py       零额外 Token 非阻塞运行期被动观测器（旗标弃用/模型/错误信号）
  adapt_hooks.py          任务后/运行后本地缓存投影与语义指纹漂移事件钩子
  workspace_hydration.py  隔离工作树与验收克隆的 CoW（clonefile/reflink）依赖与产物水合
  ledger.py               SQLite WAL 存储（20 张表）、遥测、交付记录与脱敏故障账本
  comms.py                L1 事件通信：简报、@mention、游标/法定数等待
  memory.py               L2 共享记忆：DAG 任务板、Claim、Next、Manifest 与判决
  resources.py            L3 运行资源：Runner 探针、故障域退避与验证执行
  shadow_sandbox.py       macOS sandbox-exec + 影子主目录只读探针沙箱隔离
  formations.py           race、relay、pair、decompose（流式 DAG）、audit（含 solo / auto）
  qa_closeout.py          验收优先 QA 循环与计划优先 Git 收尾
  desktop_e2e.py          共享桌面 E2E 采集底座（增量日志、回环报告服务、焦点跟屏截图、结构化报告提取）
  skydive_driver.py       本机 macOS OpenAI Skydive 桌面 E2E 与日志关联
  koto_driver.py          无额度限制本机回环 Koto 桌面 E2E 驱动与 fail-closed 确认阻断
  delivery.py             自主交付引擎、异构高档 Release Judge、Python 护栏与 Inbox 升级
  executor.py             Herdr、无头与远端 SSH + tmux Worker 执行器
  v1_driver.py            Herdr 终端启动器、内部多 Agent 指令、等待守卫与 v1 批次兼容
  fleet.py                SSH + tmux 多机集群、Windows/WSL2 自动探测与可选 Git 分支 Hub
  sre_bridge.py           可选 SRE 告警 Webhook 上报器（计算池故障事件 → AegisFleet）
  compute_pool.py         远程计算池、WSL2/SSH 卸载、测试分片与失败目标优先复测
  model_stack.py          自适应模型发现、排序、固定、漂移检测与目录缓存
  config_ui.py            本机回环可视化配置中心
  repo_rules.py           私有仓库规则引擎（5 个生命周期阶段与自主交付规则）
  research_io.py          研究路径策略、fd 锚定文件操作与同步
  research_index.py       主题元数据、frontmatter 扫描与 INDEX.md 生成
  research_ops.py         主题初始化与主控沉淀流程
  research_lifecycle.py   简报上下文、worktree 发现、审计与抢救
  research.py             项目级研究 API 兼容门面（重导出子模块）
  ui_verify.py            UI / 工作流录屏、Stage 0 预检与媒体门禁
  ui_review.py            隔离只读多模态录像审查
  prune.py                计划优先的磁盘与终端回收：UI 草稿、过期录像、孤儿活跃与已结束 Herdr 终端（hc rm）及临时目录
  worktree_gc.py          协调器活性检测、安全 Git worktree/分支回收、统一带锁 safe_remove_worktree()、死亡 run 自愈、v3 优雅停止与 SIGKILL 看门狗
  agy_discovery.py        本机 Herdr agy 终端发现、会话 UUID 识别与重载规划
  agy_switch.py           官方 agy OAuth 切号与并发优雅重载 Herdr 终端
  graph.py                只读 GraphSnapshot v1 投影与跨波 Pipe 血缘推导
  viz_auto.py             原子图谱发布与后台 Herdr 标签页打开器
  viz_tui.py              Unicode / ASCII / Mermaid 渲染器与交互式 TUI 观察器
  viz_web.py              本机回环 HTTP + SSE Web UI、录像播放与离线导出
  retro.py                一键复盘、Worker 日志归档与隔离自修复
  evolve_loop.py          确定性运行后审查与人工门禁演进提案
  notify_sound.py         跨平台牛叫完成提示音（cow-mooing）
  selftest.py             L0–L3 阶梯自检、隐私脱敏与本地自进化引擎
  cli.py                  统一 CLI 入口（44 条命令）与 HFLOW_WORKER=1 气闸
mods/hflow-graph/         Herdr Desktop GPUI 图谱 Mod（gpui-kit JS 贝塞尔 DAG）
mods/hflow-workers/       Herdr Desktop GPUI 浮层 Mod（隐藏 Worker 列表、终端聚焦与 2×2 实况墙）
skill/SKILL.md            主控操作手册（队形、多 Wave、自主交付与 UI 验证闭环）
rules/AGENTS.md           主控与 Worker 自动协同规则
formal/                   有界 sTLA+ 规格（4 份规格、27 个变异、manifest.json）与 views/*.view.mjs
.agents/skills/verify-herdr-flow-formal/SKILL.md  仓内形式化验证 Skill（不随 build.py 安装）
scripts/                  build.py（单文件打包）、check.py（阶梯测试）、formal_check.py（sTLA+ 校验器）、install.sh
tests/                    标准库 unittest 套件 + 严格脱敏故障夹具
Makefile                  test-l0 · test-l1 · test · test-l2 · test-formal · build · install · release · ci
```

| Make 目标 | 执行命令 |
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

> 仅安装单文件 CLI（跳过 Mod、Skill/规则与远端节点同步）：`python3 scripts/build.py --install --verify --no-install-mod --no-sync-rules --no-sync-nodes`（仍会在 `$HFLOW_HOME/config.json` 中记录 `source_repo`）。

</details>

## 设计原则

- **证据说话，不凭感觉。** 硬验收优先于主观意见；判决绑定冻结的 `subject_sha`；启动与就绪信号只用于追踪进度。
- **异构是特性，不是负担。** 候选与审计员默认来自不同模型族，避免单一厂商的盲区直接变成你的线上缺陷。
- **策略留在 CLI 之外。** 五种原子队形可自由拼出任意多 Wave 编排，没有终将被业务撑破的刚性流水线 DSL。
- **Worker 最小权限。** CLI 气闸是显式的 8 条数据面白名单，控制面命令与 5 个禁用数据面子操作在参数解析前即被拦截。
- **落地没有意外。** v3 按 run 收尾与自主交付均默认 `manual` 计划预览；启用 `judge` / `strict` 自动落地时仍由异构高档 Release Judge 与不可绕过的 Python 确定性安全护栏把关，撞红线立刻停在 `needs_human` 等待人工确认。
- **非侵入与隐私内建于工程。** 主机、模型固定、执行器覆盖与私有规则都留在 `$HFLOW_HOME`；只读探针在影子主目录沙箱中执行，绝不自动升级宿主 CLI 或写入 6 个宿主 CLI 主目录；L0 门禁全仓扫描防泄露。

## 许可证

[MIT](LICENSE)
