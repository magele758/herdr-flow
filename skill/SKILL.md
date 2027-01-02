---
name: herdr-flow
description: >-
  在 Herdr 中编排赛马、接力、结对、拆解和审计五种队形，统一使用事件通信、共享记忆、运行资源三层底座，并为 Worker 提供受控数据面；内置面向 UI 与自动化工作流开发的录像采集与多模态视频辅助验证（hflow ui-verify）。适用于多方案择优、跨会话续做、异构协作、独立模块并行、冻结版本核实及界面/工作流视频辅助开发与终验。
---

# Herdr Flow v3 操作手册

主控负责选模、写简报、派发、验收与收尾；Worker 只负责简报中的任务。用户指定 `/swarm` 时走原生 Swarm；跨异构 CLI 或需要 Herdr 分屏监督时用 Herdr Flow。下文 `hflow` 指主控安装的 `~/.local/bin/hflow`。

## 1. 五种队形与选模

先服从用户指定的队形及顺序。未指定或选择 `auto` 时按主要交付目标分流。只有表中五种有专用快捷命令。

| 队形 | 任务信号与触发词 | 快捷命令 | 核心机制 | 完成证据 |
| --- | --- | --- | --- | --- |
| `audit` | 已有结论或 commit；「核实」「盲审」 | `hflow audit` | 冻结 SHA，多路独立只读判决 | 同一 SHA 的硬验证和结构化判决，分歧已处理 |
| `relay` | 「接着做」「跨天续跑」 | `hflow relay` | 上游写 `Next`，下游从检查点续接 | 检查点消费记录及续作验收 |
| `race` | 「赛马」「试几种方案」 | `hflow race` | 同基线、独立 worktree、异构候选、同题评分 | 各候选验收与择优理由，保留 `Best` |
| `pair` | 「结对」「一起攻克瓶颈」 | `hflow pair` | Driver 写、Navigator 评；双会话提及与反馈 | 反馈已关闭，Driver 交付通过硬验收 |
| `decompose` | 「拆解」「多模块并行」「分头调研」 | `hflow decompose` | 契约桩先行、DAG 调度、写范围互斥 | 任务板收齐产物，集成验收通过 |
| `solo` | 「直接改」、局部小修或纯问答 | — | 主控原地直做 | 答复或局部改动及验证 |
| `auto` | 「自动选」或未指定 | — | 根据主要目标选择上表的一种执行队形 | 记录实选队形，按该队形验收 |

### 多 Wave 编排剧本（策略留给主控与 Skill，不在 CLI 造 Wave 指令）

`hflow` CLI 只提供 5 套原子队形与三层底座，**不设刚性的 `wave` / `pipeline` 命令或 DSL**。复杂工程的波次划分、动态变阵与收口由外层主控按本 Skill 灵活编排；相邻两波之间只通过底座的不可变产物衔接（**冻结 `SHA`、`Next` 检查点或 `Verdict` ID**），Worker 绝不自行启动下一波。

| 实战场景 | 推荐多 Wave 编排顺序 | 波间衔接产物 |
| --- | --- | --- |
| **大需求：从破题到落地** | `Wave 0` 主控落契约桩跑绿基线 → `Wave 1` `race` 异构多路破题选 `Best` → `Wave 2` `decompose` 按 DAG 多路并行施工 → `Wave 3` `audit` 冻结集成 SHA 盲审 → `closeout --apply` | `Best` 胜出 SHA → 集成 SHA → 审计 `Verdict` |
| **并行遇阻：局部变阵破局** | `Wave 1` `decompose` 多模块并行 → 某分片连续同错发出 `escalation.triggered` → 保留健康分片成果，仅对该分片起 `Wave 2` `pair`（或 `race`）攻坚 → `Wave 3` 回流集成全量验测 | 失败分片基线 SHA + 错误指纹 → 破局后新 SHA |
| **模糊大题：先调研再重构** | `Wave 1` `decompose`（`shared` 只读多维调研，各独占报告路径） → 主控汇总拍板并写契约桩 → `Wave 2` `decompose` 并行实施与单测 → `Wave 3` `audit` 独立核实 | 调研报告清单 → 契约桩基线 SHA → 集成 SHA |
| **跨会话 / 跨天长工程** | 任意 Wave 收口或上下文/配额接近阈值 → 冻结已验收 SHA 并落 `relay` `Next` 检查点 → 次日新会话通过 `hflow run --from-next "$N"` 无缝续跑下一 Wave | 不可变 `Next` ID + 冻结 `snapshot_sha` |
| **UI / 自动化工作流开发与终验** | 开发期由主控或 `pair` 做「改代码 → 安全试跑出 5–15s 短视频 → `hflow ui-verify`（`--url`/`--command`/`--video` + `--context`）定位 P0 卡点 → 定点修复」；收尾在单测通过后统一跑一次录像终验并用 `ui-verify show --open` 供人工拍板 | 录像/遥测 Manifest + `ui_visual` Verdict |

**主控波间衔接 4 步检查单（每波结束必做）：**
1. **读实产、不盲猜**：核对本波实际产出的冻结 `SHA`、导出符号、文件路径与硬验证日志，绝不凭印象写下一波简报。
2. **动态定下波队形**：正常推进用 `decompose` 吃满横向并发；路线分歧切 `race`；单点卡壳局部切 `pair`；高风险合入前挂 `audit`；需要暂停交接落 `relay`。
3. **一行同步用户**：波次切换时向用户输出一行「本波结论 → 下波队形 + 理由｜Runner｜隔离/只读｜验收命令」（缺验收口径、异族降级或高风险合入时先确认）。
4. **终波按交付档位收尾**：全量验测与必要盲审通过后，先 Review 差异和写边界，再跑硬验收及 `hflow rules check --repo <path> --stage closeout|release`。Release Judge 档位为 `judge` / `strict`（`hflow config set-delivery` 或 `--delivery`）时运行 `hflow deliver --run "$R"`，由异构高档 Release Judge 评估门禁并按仓库交付标准直接落地（PR + CI 自动合入 / 分支推送 / 仓库 ship 步骤），不要把成果只留在本地。仅 `manual` 或 `needs_human`（硬门禁失败需豁免、产品取舍含糊、破坏性或生产动作、耦合的脏 WIP、Judge 分歧或低置信）才暂停：输出终端升级报告并发送 Plannotator Inbox escalation 决策卡，然后 `hflow deliver --run "$R" --approve` 或 `--resume`；只看计划用 `hflow deliver --run "$R" --plan`。没有专属 `delivery` 规则包时按默认上限（例如 `pr_auto_merge`）执行，并请用户确认后用 `hflow rules init-delivery` 保存落地标准。用户可见功能、CLI 命令或 flag、队形或配置项一旦新增或变更，须在 closeout/交付前同步更新仓库 README（双语并存时同时更新 `README.md` 与 `README.zh-CN.md`），确保其中的 CLI、功能与数量描述与已交付代码一致。变更 SQLite 表（`src/hflow/ledger.py`）、打包模块清单（`scripts/build.py` 的 `MODULES`）或 `mods/` 下的 Herdr Mod 时，同样须在 closeout/交付前同步 `README.md` 与 `README.zh-CN.md` 中的表名、模块数与 Mod 路径及数量。任务完成提示音（牛叫）默认仅在 `hflow deliver`（`delivered`）与 `hflow closeout --apply`（`completed`）自动播放，中间波次默认静音；若因跨多仓、手工修审或后续部署验收等原因最终未走这两条命令，整票全部验收通过、向用户汇报前必须补跑一次 `hflow sound play`（自动遵守本机 `sound.enabled` / `HFLOW_SOUND=0` / `CI` 静音策略）。

写范围不重叠才用 `shared`，重叠写入或同题赛马用 `worktree`；审计用冻结快照只读。隔离 worktree 与分片验收克隆会自动水合被 git 忽略的依赖和编译产物（见第 7 节）；`HFLOW_WORKSPACE_HYDRATION=off` 可关闭。简报必须给出输入、允许路径、验收命令和完成证据。

## 2. 统一三层底座与 Worker 权限

| 层 | 五种队形共用的机制 |
| --- | --- |
| L1 事件通信 | `Briefing` 给出任务与边界；事件先持久化，再按条件唤醒。用游标等待 `mention` 等事件，支持按条件聚合；终端屏幕不是事件账本。 |
| L2 共享记忆 | DAG 任务板管理依赖，写范围 Claim 防冲突；`Next` 保存接力状态；带 SHA-256 的 Manifest 描述产物；Verdict 绑定冻结的 `subject_sha`，用于可追溯验收。 |
| L3 运行资源 | Runner/主机探针、配额与故障域退避；本机 Herdr 与远端 SSH/tmux 共用调度约束。验收以测试和评审证据为准，启动或就绪信号只用来追踪进度。 |

`HFLOW_WORKER=1` 时，仅在简报要求时使用下列数据面。自动绑定自身 `HFLOW_RUN_ID` / `HFLOW_TASK_ID` / `HFLOW_ATTEMPT_ID`，严禁伪造身份或跨 run 操作；缺绑定就停下报告。对非 `simple` 复杂度的任务，`hflow` 会按目标 CLI（`codex` / `claude` / `agy` / `cursor-agent` / `grok` / `omp`）自动注入 `[内部多 Agent 并行协作指令]`，引导 Worker 在跨文件调研、多模块实现或只读深审时主动开启宿主原生多 Agent / subagent 并行提效（可用 `HFLOW_INTERNAL_MULTI_AGENT=0` 关闭），但严禁递归派发 Herdr Flow；简报另有禁令时从严。全速 Turbo 档（见第 4 节）会按复杂度与角色自适应调控（`simple` 0–2、`medium` 2–4、`complex` 3–4 / 最高 4–8，只读审计员限制 0–2 避免 900s 超时）。

- **受控数据面**：`hflow mention`、`hflow note add`、`hflow note next`、`hflow wait --for ...`、`hflow artifact add`、`hflow artifact list`、`hflow verdict submit`、`hflow verdict show`、`hflow board show`、`hflow status`、`hflow research list`、`hflow research show`。
- **禁用控制面**：`spawn`、`run`、`race`、`relay`、`pair`、`decompose`、`audit`、`retry`、`fix`、`merge`、`close`、`closeout`、`deliver`、`sync-nodes`、`nodes`、`doctor`、`cursor-models`、`tail`、`verify`、`switch`、`resume`、`graph`、`watch`、`ui`、`models`、`rules`、`config`、`selftest`、`evolve`、`retro`、`ui-verify`、`prune`、`agy-switch`、`executors`、`compute`、`stop`、`sound`。
- **禁用数据面子操作**：`board apply`、`verdict compare`、`research init`、`research index`、`research promote`；不得用 v1 的批次 `wait` / `status` 访问其它任务。上列数据面是完整许可名单，未列的命令或变体不得调用。v3 的权限拒绝退出码为 `3`。

用 `mention` 向同 run 的任务发定向消息，用 `wait --for mention` 等待事件。用 `note add` 记录普通进展，用 `note next` 交接已完成项、未完成项及下一条验证命令。用 `artifact add/list` 登记及查看交付证据，用 `verdict submit/show` 提交及查看判决。用 `board show` 读依赖和所有权，用 `status` 查当前运行；用 `research list/show` 只读查阅项目内研究主题与文档。任务板写入、判决比对及研究文档 `init` / `index` / `promote` 由主控完成。

**禁止直发 Plannotator Inbox**：`hflow` 会自动向所有非 mock 子 Worker（v1 / v3 / `audit`，含 `simple` 任务与远端 Worker）注入 `[禁止直发 Plannotator Inbox]` 禁令。`HFLOW_WORKER=1` 的子 Worker（及其内部原生 subagent）属临时会话，收件箱回复无法恢复或续跑，严禁直接调用 `plannotator-inbox` MCP（如 `send_message`、`card`、`resolve_message`）或 `plannotator inbox` / `plannotator card` CLI 向用户发消息、卡片或 `:::question`（优先于全局 Plannotator Inbox 主动汇报/提问规则）；所有进展、阻塞、取舍、风险与待人工决策项统一回传外层主控（`hflow note add` / `hflow mention`、`verdict` 或 v1 最终回复）。

## 3. 五种队形端到端剧本

以下为 `hflow v3` 已落地的标准命令（如远端旧节点仍停留在 v1，主控应先用 `hflow --help` 核对版本并按第 5 节执行，不得用 v1 同名命令替代 v3 数据面）。`*.json` 为主控编制的 `ExecutionSpec`；至少写明 `repoPath`、`title`、`description` 和适合该任务的 `verifyCommand`。`$N`、`$R` 是实际检查点 ID 和 run ID。

### Race：赛马择优

```bash
hflow race --spec-file race.json
```

在 spec 写 `hypotheses`、`criteria` 和候选 `runners`。从同一基线启动异构候选，各写各自的 worktree。未指定时默认 3 路异构候选；显式给出 `hypotheses` 或 `runners` 时按其数量扩展到 **2–16** 路候选。全部候选跑同一硬验收，先剔除失败项，再按共同标准核对差异、风险和代价；留下 `Best` 和淘汰理由，按需冻结获胜 SHA 再审计。

### Relay：跨会话接力

```bash
hflow relay --spec-file relay.json
hflow run --from-next "$N"
```

上一棒按简报用 `hflow note next` 发布检查点及验收证据；主控记录 `N`、核对基线与允许路径，再从新会话续跑。下一棒先验证检查点能重现，再执行未完成项。检查点冲突或已被消费时先查账本，避免重复派发。

### Pair：两会话互评

```bash
hflow pair --spec-file pair.json
```

主控指定两个健康的异构 Runner；Driver 独占写范围，Navigator 只读。Driver 用 `hflow mention` 提醒 Navigator 检查具体变更和验收点；Navigator 在自己的会话用 `hflow wait --for mention` 接收并用 `hflow mention` 回传问题，Driver 用同一等待原语接收反馈。用 spec 的 `maxPairCycles` 和 `pairTimeoutSecs` 限制循环，超限或持续同错交主控决定。最后保留反馈及验证结果。

### Decompose：契约桩与 DAG 分片

```bash
hflow decompose --spec-file decompose.json
```

主控先落盘可编译契约桩，跑通基线检查，再把独立任务、依赖和允许写路径落实到 `subtasks` 和 DAG 任务板。**反保守拆片与事件驱动流水线**：中大型任务严禁惯性压成 2–3 片；只要能按模块、文件目录、实现/单测/文档或调研维度切出独立边界，优先拆满 **6–16** 路（总体 **4–16** 路，最多 **16 路** 并发），不要因为某档位只列了 3 个槽位名就人为停在 3 片；高吞吐槽位（`cursor-mid`、`grok`、`cursor-sonnet`、`codex`、`agy`、`omp`）由调度器按在飞负载与配额桶均衡跨多路并发复用，并优先分配健康 Runner（经验降级者自动排后）、在负载相同时保留 `model_stack.tiers` 配置的槽位优先级。调度器还会通过 `Ledger.list_running_attempts` / `count_running_attempts_by_host`（过滤超过 `7200s` 陈旧记录，零表变更）与探测到的 `FleetNode.active_sessions` / `active_jobs` 对账去重（避免双计远端活跃 `hf-*` tmux Worker）后把跨 run 活跃并发计入 `_compute_wave_budget()`（保底 `>= 1`）与 `planned_jobs`；`--host auto` 未配置 `preferred_nodes` 时优先尝试 `local` 放置，满载后再溢出远端。尽量拍平 `depends_on`，有前置依赖的下游直接放进同一张 DAG 任务板：`worktree` 隔离模式已支持**事件驱动流水线放行**（上游单片一过 `required_checks` 即合入并秒解锁下游，失败重试同样并发跑，不等整波最慢任务），且自动把上游已合入 SHA、变更文件清单、登记产物及 `hflow note add` 交接笔记注入下游简报，同时向各分片注入兄弟分片写边界防踩踏。**分片作用域 `repo_rules`**：非只读 Worker 分片（不含 `integrator`、`auditor`、`judge`）启用 `shard_scoped=True`，保留编码/安全约束并注入 `SHARD_SCOPE_TEST_CONSTRAINT`，剥离仓库级验收标准/额外验收命令/简报块，将全仓测试、构建与评估收敛到集成/QA/`closeout`/`deliver`。**`shared` 验收镜像与连续检查**：`shared` 模式 `check_shard` 克隆按任务板组件级 `allowed_paths` 规则（`_ScopePattern.matches_path`，含整仓范围 `["."]`、`["./"]` 与归一化 `[]`，原始 NUL 分隔文件名不裁空白，默认跳过 `.hflow`/`.agent-state`/`__pycache__`/`.pytest_cache`/`node_modules`/`.venv`/`venv`/`.tox`/`.mypy_cache`/`.ruff_cache`/`.nox`，带路径越界与 `.git` 符号链接逃逸防护）镜像 `.gitignore` 产物，存在镜像或源符号链接产物时强制本地无缓存验收（`force_local=True`、`use_cache=False`）；同一提交的连续 `required_checks`（多于 1 条）关闭单步 `verify_cache` 并在单个持有的计算槽位内顺序执行（`run_command_sequence` / `run_verification_sequence`），步骤间不做 `git clean`，遇首个非通过步骤（含远端日志写入错误或 SHA 不匹配）立即中止且不掩盖错误，远端故障转移或回退本机时从首条重跑（失败目标优先复测命中 `index > 1` 时亦先执行前置构建命令）。每个分片必须给出精准允许路径、接口契约与最小独立 `required_checks`；Worker 查看 `hflow board show`，完工前用 `hflow note add` 留一句关键接口/路径摘要并登记产物，大幅降低下游摸索与集成返工。主控核验路径和接口、整合产物并跑全量验收。

### Audit：冻结 SHA 独立盲审

```bash
hflow audit --spec-file audit.json
```

在 spec 的 `targetSha` 写完整提交 SHA。每路异构审计员读同一冻结快照，提交之前不看其它审计员结论，不修改被审工作树。用 `hflow verdict submit` 交判决、定位证据与验证结果；主控用 `hflow verdict compare` 比对同一 SHA 的判决。增量复审可传 `--incremental-from <sha> --prior-verdict <id>`：审计器自动加载 prior verdict 的 `prior_defects`，并只复核新 Diff 与相关旧缺陷；QA 第 2 轮及以后必须按此增量方式重审。评审维度为 correctness、architecture、edge_cases、tests 四项子分；保留既有 legacy JSON 字段，缺失的新子分时兼容读取旧格式。P0 判定按明确红线校准：仅真实严重安全/数据丢失/核心功能不可用等阻断级缺陷为 P0，不能把一般质量担忧升级为阻断；极端对抗环境下的 P1/P2 只作建议并适度扣分，不得否决 PASS。差异过大（总计 >3,000 行或单文件 >1,500 行）只提示拆分 PR，不作为阻断门禁。存在阻断项或分歧就保留证据并返查；修复后按新 SHA 重验。

### QA 与收尾

主控先看 diff、允许路径和失败日志，再跑硬验收及匹配的仓库规则（`hflow rules check --repo <path> --stage closeout|release`）。同时汇总各子 Worker 通过 `note` / `mention` / `verdict` 回传的待人工决策项，去重后如需提问，由主控在自身可续跑会话线程合并发送一条 Plannotator Inbox `:::question` 决策卡，避免子 Worker 产生无法恢复的死线程。按风险使用独立审计和带硬上限的有界返修（`max_fix_rounds` 默认 2 轮、QA 内钳制 1–10 绝不无上限；审计仅经 P0 红线校准的真实阻断缺陷可拦截，极端对抗环境案例作为 P1/P2 建议并 modest 扣分，不否决 PASS；四维子分为 correctness、architecture、edge_cases、tests，且必须向后兼容 legacy JSON；连续 2 轮分数/缺陷不收敛以 `qa_non_convergence` 早停并结构化输出 `needs_human_triage`；第 2 轮起必须传 `--incremental-from <sha> --prior-verdict <id>` 做增量 Diff + 上轮 `prior_defects` 定点复核。重复外层 audit 调用若连续 2 轮仍不收敛，也必须结构化标记 `needs_human_triage` 并交人工，而非无限重审）；QA 同时支持分数平台期检测（`plateau_delta=0.05`、`plateau_switch_rounds=2`、`plateau_abort_rounds=3`）：停滞达 `plateau_switch_rounds` 触发 `switch_runner`，达 `plateau_abort_rounds` 以 `abort_plateau`（`qa_score_plateau`）提前熔断；第 `4`/`7` 轮及连续 4 轮同错的队形升级也携带 `next_runner`，编排器经 `_pick_failover_runner` 在建议 Runner 缺失/耗尽/无效/同主或 `escalate_formation` 时切换至健康备选。持续同错则重新评估 Runner 或队形，仍有阻断项就保留现场。QA 修复器（`role="qa_fix"`）会自动跳过内部多 Agent 扇出与全仓 `verify_command` / 收尾 `repo_rules` 重复注入，直接原地修复缺陷并仅运行最小定向单测，随后由外层 QA 统一执行全量验收与独立审计。

用户可见功能、CLI 命令或 flag、队形或配置项一旦新增或变更，须在 closeout/交付前同步更新仓库 README（双语并存时同时更新 `README.md` 与 `README.zh-CN.md`），确保其中的 CLI、功能与数量描述与已交付代码一致。变更 SQLite 表（`src/hflow/ledger.py`）、打包模块清单（`scripts/build.py` 的 `MODULES`）或 `mods/` 下的 Herdr Mod 时，同样须在 closeout/交付前同步 `README.md` 与 `README.zh-CN.md` 中的表名、模块数与 Mod 路径及数量。

v3 `closeout` 始终要求非空 `--run` 并先出计划，只有显式 `--apply` 才执行 Git/PR 修改；旧版 `close` 仅接受 v1 `--batch`，v3 用 `hflow stop --run <id> [--apply]` 按 run 预览或执行停止。自主交付由 Release Judge 档位控制：`manual`（停在人工确认）、`judge`（异构高档 Judge 评估门禁后按仓库标准落地）、`strict`（更严：分歧或低置信即升级）。本机默认用 `hflow config set-delivery` 配置，单次可用 `--delivery` 覆盖。`judge` / `strict` 开启时，验收通过后运行 `hflow deliver --run "$R"`，由异构高档 Release Judge 评估门禁并直接落到仓库交付标准（PR + CI 自动合入 / 分支推送 / 仓库 ship 步骤），不要把成果只留在本地。只预览计划用 `hflow deliver --run "$R" --plan`。

仅 `manual` 模式，或撞上无法自动化解的红线（`needs_human`：硬门禁失败需豁免、产品取舍含糊、破坏性或生产动作、耦合的脏 WIP、Judge 分歧或低置信）时暂停：输出终端升级报告，并发送 Plannotator Inbox escalation 决策卡。人工确认后用 `hflow deliver --run "$R" --approve` 或 `hflow deliver --run "$R" --resume` 继续。

交付记录管理与裁判韧性：用 `hflow deliver --list` 查看交付记录，用 `hflow deliver --dismiss <DELIVERY_ID>` 将单条未交付记录标记为 `cancelled`，用 `hflow deliver --dismiss-stale [--plan]` 批量预览或清理过期的未交付记录。在 `judge` 档位（永不跳过 `strict`）且布尔 `reuse_qa_verdict` 为 `true`（默认 `true`，由 `DeliveryPolicy` 解析并按 `spec` > 规则包 > `config.json` `delivery` 生效）时，`DeliveryEngine` 若同时满足单裁判非高风险、Git 强制报告未跟踪文件与子模块（`--untracked-files=all --ignore-submodules=none`）严格证实干净树且 `HEAD == subject_sha`、目标分支实时 ref 尖端与 run 记录 `base_sha` 未漂移（diff 采集前后双校验）、完整提交差异 `run_base_sha...subject_sha` 采集成功、账本验测按 `(task_id, check_id, command)` 汇总且不让分片或 `ui_verify`/`*-fail-first` 掩盖失败或顶替 `spec.verify_command`、所有已存在与必需门禁（`closeout`、`verify`/账本验测、`qa`、`ui_verify` 及必需 `release`）均呈一致终态正向通过（拒绝非终态或矛盾字段如 `status="pass"` 且 `state="not_run"`）、可确立明确的作者已知模型族且账本存在同 `run_id` + `subject_sha` 的异构通过且 `verify_passed=True` 的 `qa`/`audit`/`independent_audit` 判决（无阻断缺陷/发现、有分时满足有限 `score >= min_confidence`、非 `skipped_audit`、遇更新非通过/未验测/低分判决 fail-closed），可复用该判决跳过冗余 Release Judge LLM 调用；复用后仍须通过 `enforce_delivery_guardrails()`，并在 `delivery.judged` 事件与步骤日志写入 `reused_qa_verdict=True` 与 `reused_verdict_id`。Release Judge 超时默认 `300s`，单次可用 `--judge-timeout <secs>` 覆盖，本机默认通过 `hflow config set-delivery --judge-timeout <secs>` 配置；裁判调用遇到无效 `--model` 会自动自愈，遇超时、配额耗尽或模型不可用时会自动故障转移至健康的异构高档 Judge，且 `deliver` 与 `prune` 均会自动收割过期滞留的 `judging` 记录。

目标仓还没有专属 `delivery` 规则包时，按已配置的默认上限（例如 `pr_auto_merge`）执行，并请用户确认后用 `hflow rules init-delivery` 保存其落地标准。`manual` 或未启用自主交付时，仍可先出 closeout 计划，核对目标分支、写范围、冲突、审批和待清理资源，再显式 `--apply`。

**任务完成提示音（牛叫）收口**：提示音默认仅在 `hflow deliver`（`delivered`）或 `hflow closeout --apply`（`completed`）退出时自动播放，中间波次（`decompose` / `race` / `audit` 等）默认静音，且普通对话结束不会自动响起。因此收尾优先走 `hflow deliver --run "$R"` 或 `hflow closeout --run "$R" --apply`；若因跨多仓交付、手工返修或后续部署验收等原因最终未走这两条命令，整票全部验收通过、向用户汇报前必须补跑一次 `hflow sound play`（自动遵守本机 `sound.enabled` / `HFLOW_SOUND=0` / `CI` 静音策略；调整触发点或音效用 `hflow config set-sound`）。

```bash
hflow rules check --repo <path> --stage closeout
hflow deliver --run "$R" --plan
hflow deliver --run "$R"
hflow deliver --run "$R" --judge-timeout <secs>
# needs_human 或 manual 确认后
hflow deliver --run "$R" --approve
hflow deliver --run "$R" --resume
# 查询与清理未交付/滞留记录
hflow deliver --list
hflow deliver --dismiss <DELIVERY_ID>
hflow deliver --dismiss-stale --plan
hflow config set-delivery
hflow config set-delivery --judge-timeout <secs>
hflow rules init-delivery
# manual / 传统收尾：核对计划并获得执行授权后
hflow closeout --run "$R"
hflow closeout --run "$R" --apply
# 多 Wave / 跨仓 / 手工收尾未走 deliver 或 closeout --apply 时，最终验收后补触发完成提示音
hflow sound play
```

### UI 与自动化工作流：视频辅助开发与终验

面向**界面/前端改动**与**自动化工作流开发**（Playwright / 浏览器扩展 / RPA / 多步交互脚本），coding-agent 可自行编排 `hflow ui-verify` 做「开发期边录边调」和「单测后录像终验」（非 UI、纯逻辑任务保持 `not_run` 零开销跳过）。

三条直通入口（优先直接复用 `hflow ui-verify`，不要重复手拼 Playwright / `ffmpeg` / 无头 `agy` 命令行）：

除 Web / Playwright 路径外，`--driver skydive` 与 `--driver koto` 可在本机 macOS 桌面运行实机 E2E。其中 `--driver koto` 对接本机 Koto 回环 HTTP 服务（默认 `http://127.0.0.1:8790`，可用 `--koto-url` / `HFLOW_KOTO_URL` 覆盖，严格校验仅允许 `127.0.0.1` / `localhost` / `::1` 回环并绕过代理），**无 4000 字符输入框上限且无调用额度限制**；支持 `--koto-prompt` / `--koto-prompt-file`（文件优先且隐含 `--driver koto`）、`--koto-target-app`、`--koto-max-turns`（1–200）、`--koto-timeout`（30–1800 秒）与 `--koto-confirm-policy fail_closed`（默认，轮询到 `pendingConfirm` 非空时立即拒绝并触发 `emergency-stop` 标为 `BLOCKED`），并复用焦点窗口跟屏 `screencapture -x -D <display>`（`koto_keyframe_displays`）、Koto 日志/遥测/快照与增量服务端日志送入 Stage 0 与 VLM 交叉核验。**UI + 交互逻辑改动规则**：凡改动涉及 UI 界面与交互逻辑（桌面端应用、按钮/表单/开关/卡片联动或端到端工作流交互），在本机 macOS 且 Skydive 可用（`Skydive.app` 已安装并授予辅助功能权限）时，单测通过后应主动配合 `hflow ui-verify --driver skydive`（附具体 `--skydive-prompt` / `--skydive-prompt-file`、`--ui-criteria` 与 `--server-log` / `--server-log-command`）做实机交互检测（本机 Koto 就绪时亦可选 `--driver koto` 无额度实机检测），不要只跑无 URL 的 `auto` 占位放行；纯静态/纯样式页面、远程/CI 或并行无人值守场景仍优先走 Playwright（`--url` / `--command` / `--ui-host`）。驱动检查 macOS 辅助功能授权与 Skydive bundle 是否存在；不支持远程捕获。窗口探测优先走 CoreGraphics `CGWindowListCopyWindowInfo`（`osascript` 回退），冷启动唤起后会等待稳定并校验是否进入运行态（若窗口仍停留在空闲占位态则重试提交一次），每帧读取前台应用焦点窗口（支持 `lsappinfo` + `CGWindowListCopyWindowInfo` 回退）并按最大可见交叠面积选屏，窗口不可用时按最新显示布局映射最后一次 Launcher 定位点，仍无法选屏时调用默认截图；成功选屏时传 `screencapture -x -D <display>`。UI Verify 遥测 `skydive_keyframe_displays` 与采样后的 `keyframe_paths` 同序，1 起编号表示成功应用 `-D`，`null` 表示默认或未知。用 `--skydive-prompt` 或 `--skydive-prompt-file` 给出桌面任务，文件优先；默认等待 360 秒，可用 `--skydive-timeout` 设为 30–1800 秒。多次传入 `--server-log <path>` 在捕获前记录文件偏移、捕获后只收集新增日志字节；`--server-log-command <cmd>` 在捕获后以 shell 执行并合并输出（仅使用可信命令）。文件日志默认每来源最多读取 16 KiB，命令默认超时 15 秒；日志会针对常见凭据格式脱敏，但不是完整秘密检测。日志错误作为 P1 提示，不会单独触发 Stage 0 短路；Skydive 的 FAIL/BLOCKED 可升级为 P0，审查模型会把日志错误与结构化报告、截图交叉核对。


```bash
# 1) 内置回环 Playwright 录屏 + 遥测（适合 Web 页面 / 声明式交互流）
hflow ui-verify --repo . --url http://127.0.0.1:3000 --scenario-file flow.json --context "提交后应出现确认弹窗" --json
# 2) 接管既有 E2E 或工作流试跑命令（命令把 .mp4/.webm 写入 $HFLOW_UI_VERIFY_DIR）
hflow ui-verify --repo . --command "npx playwright test flow.spec.ts" --context "检查第 3 步表单回读" --json
# 3) 直审已有录像（适合扩展/RPA/测试已产出的 .mp4/.webm，跳过重复录制）
hflow ui-verify --repo . --video ./artifacts/trial.webm --telemetry ./artifacts/telemetry.json --context "排查按钮是否被弹窗遮挡" --json

# 4) OpenAI Skydive 桌面 E2E + 服务端日志关联（仅本机 macOS）
hflow ui-verify --repo . --driver skydive --skydive-prompt-file ./verify-prompt.txt --ui-criteria "保存后显示成功确认" --server-log ./logs/app.log --server-log-command "tail -n 80 ./logs/app.log" --context "定位保存失败" --json

# 5) 本机 Koto 无额度限制桌面 E2E（回环 HTTP + fail_closed 确认阻断）
hflow ui-verify --repo . --driver koto --koto-target-app "DemoApp" --koto-prompt-file ./verify-prompt.txt --koto-confirm-policy fail_closed --ui-criteria "保存后显示成功确认" --server-log ./logs/app.log --context "验证保存流程" --json
```

**自编排与协同规则**：
- **开发期快速闭环（单 Agent / `pair` 均适用）**：改代码 → 安全试跑录 5–15s 短视频 → 调 `hflow ui-verify ... --json` → Stage 0 零 Token 预检（白屏、`pageerror`/`console.error`、HTTP `5xx`）先短路，干净后再由隔离态 `agy` Gemini 看视频输出结构化结果 → **只把 `blocking_p0`（含秒数、证据、修法建议）喂给下一轮修改**，`advisory_p1` 仅作提示，严禁带进自动修复死循环。多 Agent 卡壳时切 `pair`：Driver 写并试跑产录像，Navigator 按 `ui-verify` 结果精准 `@mention` 指路。
- **单测后终验与收尾门禁**：`hflow ui-verify --run "$R"` 在单测通过后运行；P0 阻断时退出码为 1，`not_run` 与环境不可用默认不阻断（`--required` 除外）。`hflow ui-verify show --run "$R" --open` 在面板回看录像，`hflow ui-verify waive --run "$R" --reason "..."` 记录人工放行。`run` 与五个快捷命令可用 `--ui-verify`、`--ui-verify-mode`、`--ui-url`、`--ui-reviewer`、`--ui-criteria`、`--ui-dual-review`、`--ui-host` 覆盖 spec（`--ui-host auto|local|<ssh>` 可把 UI 录屏采集卸载到远端计算节点，同时保持 VLM 视频评审在本机执行）；未传这些参数时保留 spec 里的 `uiVerify`。本机默认用 `hflow config set-ui-verify` 设置 mode、reviewer、review-mode、max-duration、block-on、dual-review 与 cleanup-raw-capture。UI 门禁未关闭时，`closeout --apply` 会拦住。过期 run 媒体、临时目录（macOS 还将 `getconf DARWIN_USER_TEMP_DIR` 作为候选，调用须 timeout/error tolerant；与 `tempfile.gettempdir()`、`/tmp` 经 realpath 去重，避免覆盖 `TMPDIR` 后漏掉系统临时目录）、UI scratch、孤儿活跃 `hf-*` worker 终端、已结束的 `hf-*` Herdr 终端（通过 `hc rm` 移除，绝不强杀活跃 pane）及超时卡在 `judging` 的交付记录，用 `hflow prune [--apply]` 清理：默认 dry-run 只出计划，显式 `--apply` 才执行删除并回收超时 `judging` 交付；Git worktree/分支 GC 仅针对 `hf-` worktree 与 `opc/`、`hf-` 分支，计划阶段先判定协调器是否存活并对死亡协调器做 run reconciliation；回收会保留指向唯一提交的分支/提交，只有 `hflow stop --apply --discard-unmerged` 才显式允许丢弃。 始终保护 verdict、交付表记录、活跃 run（孤儿活跃终端保护 `running`/`paused`，其余类别含已结束终端另保护 `awaiting_closeout` 与活跃 `ui-verify/.active.pid` 锁）与调用方自身终端（`HC_TERMINAL_ID`）；`--no-terminals` 仅跳过孤儿活跃终端，`--no-finished-terminals` 跳过已结束终端清理，与其互斥的 `--all-finished-terminals` 可额外纳入非 `hf-*` 的已结束 Herdr 终端。已结束终端清单跟随 `HC_SOCKET`（否则 `HC_SESSION`）只读 `terminals.json`（不启动 core）；默认家目录里未关闭的 legacy 批次在 `HFLOW_HOME` 下仍保留，任一别名属于活跃 run 则不删除，并且 `hc rm` 前会重读 SQLite。本机切换 AGY 账号并原地重载符合条件的本地 Herdr `agy` 终端用 `hflow agy-switch`（官方 OAuth 切号后按 `agy -r <uuid>` / 回退 `agy -c` 优雅重载，默认跳过 `working`/`blocked`/`hf-*`/自身/远端，支持 `--dry-run` / `--reload-only` / `--include-working`）。
- **自动化工作流安全护栏**：试跑默认停在不可逆提交、扣费或真实发布之前；遇到登录墙、验证码或反爬校验立即暂停交人工，严禁绕过；采集默认仅回环并自动脱敏。

`manual` 模式和资源删除仍要显式授权后才落地。`judge` / `strict` 由 `hflow deliver` 在 Release Judge 通过后落到仓库交付标准；`needs_human` 红线（含破坏性或生产动作）未经确认不得提交、强推、合入或删除资源。基线变动、越界、冲突或验收失效时重新计划。保留 run 证据，只清理本次 run 拥有的资源，最终核对状态及验收结果。

## 4. 三组 Runner、自适应模型栈与健康准入

| 档位 | Runner | 适用 |
| --- | --- | --- |
| 高难攻坚 | `codex`、`claude`、`agy`、`cursor-high` | 核心状态机、架构设计、疑难故障及高风险审计 |
| 中坚主力 | `mid`（`cursor-mid` / `grok`）、`agy`、`cursor-sonnet` | 独立 Feature、集成接线、一般 Review |
| 轻量快跑 | `omp`、`omp-glm`、`cursor-low`、`cursor-glm` | 单测、文档、样板与胶水层 |

档位列出的槽位名只是候选池，不是并发上限：中大型任务优先拆满 **6–16** 路（总体 `decompose` 单 Wave 可拆 **4–16** 个并行分片），同一高吞吐槽位（`cursor-mid`、`grok`、`cursor-sonnet`、`codex`、`agy`、`omp`）可被多个分片跨配额桶负载均衡并发复用，不要惯性压缩成 2–3 片或人为封顶 3 片。

逻辑槽位到具体模型 ID 的实时映射以本机自适应模型栈为准，不在文档中硬编码模型版本号：

- **模型栈查询、可视化配置与维护**：用 `hflow models show` 查看全部槽位实时解析与可靠度，用 `hflow models refresh` 并行刷新各 CLI 发现目录，用 `hflow models pin <slot> <model_id>` / `unpin <slot>` 固定或释放槽位，用 `hflow models stats` 查看滚动成功/验收统计，用 `hflow models doctor` 检查异构覆盖与降级状态。用 `hflow config`（或 `hflow ui` 顶栏配置入口）打开本机图形化配置中心，可视化管理执行器（coding-agent 开关、命令与参数、自定义模型列表）、逻辑槽位/档位绑定及远程计算池 `compute_pool`（CLI 亦可用 `hflow config set-compute` 配置），落盘 `~/.herdr/hflow/config.json`，无需修改源码；显式 `model_stack.tiers`（按 `high` > `mid` > `low` 取最高档，忽略 `audit`）决定各槽位生效档位并覆盖 `model_stack.slots.<slot>.tier`，在 `hflow config` 保存档位池时会同步既有 `slots` 条目的 `tier` 并展示生效档位。执行器巡检用 `hflow executors list|show|probe|events`：非侵入式声明式执行器清单，并以影子沙箱探测，不改写宿主 CLI home，也不自动升级 CLI。槽位漂移对照用 `hflow models diff`。`hflow models show` 与 `hflow models diff` 在目录 TTL（`model_stack.catalog_ttl_secs`，默认 6 小时）过期或已记录源文件 mtime 变化时只自动刷新过期 CLI。失败则保留该 CLI 已缓存的模型，并让条目在本次 TTL 下继续过期（旧时间缺失、无效或 TTL 被调长时也不标成新鲜），并写入带逐 CLI 失败状态的合并快照，同一次命令不重复探测，下一次 show 或 diff 会重试。目录探测保留宿主 CLI 认证与配置环境并抑制自动更新，不改写宿主 CLI 主目录。`ResourceManager` 在普通调度和执行路径上也会自动探测过期目录，除非 `HFLOW_WORKER=1`。`hflow models diff` 可能写入模型目录和 Cursor 能力缓存，但不改 pin；目录文件不存在时不探测，`HFLOW_WORKER=1` 也不探测。Cursor 方言只有在 `--help` 以 0 退出且输出包含清单要求的 legacy 旗标（或 unified 的两个旗标）时才写入已验证缓存；超时、空输出、仅含 `--login` 的认证提示，或只含 `--model` / `--permission-mode` 的输出不会覆盖已有记录。已加载目录会去掉匹配 `model_stack.global_exclude_patterns` 的模型，并只读叠加 OMP `modelRoles.default`（不写 `~/.omp`）。`hflow executors events` 与配置中心适配事件横幅展示 `created_at`、`cli`、`slot`、`kind`/`signal_kind`、`model_id`、`status` 以及 `detail`/`reason`/`message`。新模型可用 `hflow models register --discover`（省略参数也进入发现模式）查看未注册目录项，也可用 `--cli` 过滤；发现列表支持 `--include-fast`、`--include-disabled`，并可用 `--refresh` 刷新目录、`--json` 输出结构化结果。注册单项可写 `hflow models register <cli> <model_id>` 或 `hflow models register <cli>:<model_id>`；用 `--slot`、`--tier high|mid|low|audit`、重复 `--extra-tier`、`--policy pin|track_family`（默认 `pin`）、`--prepend`、`--no-tier` 和重复 `--include-pattern` 控制槽位与档位，可用 `--dry-run` 预览，需覆盖既有项时显式 `--overwrite`（必要时 `--force`）；`--overwrite` 会写入规范槽位键并去掉 `Lab`、`cursor` 等大小写或别名残留键。非只读模型未加 `--force` 时不能直接注册到 `audit`。配置中心在「执行器与可用模型」与「逻辑槽位与档位池」提供「发现的新模型（一键注册 Slot）」卡片，可调整建议槽位、档位与策略后点「一键注册 Slot」；档位选项在执行器不支持只读时不提供 `audit`。仅对无需 `--force` 即可注册的已启用、未绑定模型显示「+ 注册 Slot」（排除禁用模型、Cursor `auto`/`composer` 与不允许的 Grok 等策略禁用、`global_exclude_patterns` 与 Claude 别名绑定排除）；「+ 注册 Slot」与「一键注册 Slot」均可注册未出现在缓存 CLI 目录中的已配置 `custom_models`。`new_flagship` 漂移仅在目标模型出现在执行器状态且可注册时提供「注册为新 Slot」。这些入口均通过 `register_model_slot` 注册到模型栈。`--discover` 不能与位置参数并用，直接注册会拒绝 `--cli` / `--include-fast` / `--include-disabled`；发现模式会拒绝 `--policy`、`--slot`、`--tier`、`--extra-tier`、`--prepend`、`--no-tier`、`--include-pattern`、`--overwrite`、`--force`、`--dry-run` 等注册专用旗标。
- **仓库专属插件式 Rules（不入库扩展）**：对有额外门禁（如能力评估不降级才允许收尾/发布）的特殊仓库，在本机 `~/.herdr/hflow/rules/<pack>/` 定义 `rule.json`、`RULES.md` 与可选钩子脚本 `check.py`，无需向目标仓或本仓提交私有规则。主控用 `hflow rules list`、`hflow rules match --repo <path>`、`hflow rules check --repo <path> --stage verify|qa|closeout|release` 查看与核验；编排器在简报注入、QA 验测、`hflow deliver` 及 `closeout --apply` 收尾时自动加载匹配的仓库规则并拦截违例。能力门禁无匹配时零开销跳过；交付标准另计：没有专属 `delivery` 规则包时按已配置默认上限（例如 `pr_auto_merge`）执行，并请用户确认后用 `hflow rules init-delivery` 保存。
- **健康准入与异构**：派发前用 `hflow doctor`（或 `hflow doctor --json`）检查 CLI、参数兼容性、登录和模型可用性。`hflow doctor` 同时执行只读 `l2.core.shell_hygiene` 检查（仅 `WARN` 不 `FAIL`，`WARN` 时退出码仍为 `0`；进程表与 Herdr 终端列表均不可用时记为 `SKIP`）：当孤儿 `zsh`（`ppid=1`）`>= 15`、总 `zsh >= 60`、`gitstatusd >= 12` 或已结束 Herdr 终端 `>= 25` 时告警并给出修复建议（在 `~/.zshrc` 检测到 `$HC_TERMINAL_ID` 时跳过 Powerlevel10k（`gitstatusd`）等重型提示符并懒加载 shell 管理器；先用 `hflow prune` 预览、再用 `hflow prune [--all-finished-terminals] --apply` 清理已结束终端），`hflow doctor --json` 在 `hc` 计数可用时额外输出 `finished_hc_terminals`。按主机过滤探针失败或退避中的 Runner，再按配额和负载选池。缺 Key、限流或持续网络错误要避开同一故障域；赛马及盲审应保留异构性，不能用别名冒充不同族。两个中坚池都健康时，`mid` 尽量 1:1；单侧经验降级或不可用时自动偏向健康侧，恢复后再均衡。运行期额度/Credit 耗尽（`QUOTA_EXHAUSTED` / `quota_exhausted`）会在启动期与运行中被快速识别，并自动故障转移到健康 Runner（跨配额桶候选优先于同桶，桶外先同档位再相邻档位，无跨桶候选时才回退同桶；可用 `--no-quota-failover` / `--no-auto-failover` 关闭），同时保留工作区进度与严格跨族异构。
- **阶梯自检与自进化（L0–L3）**：用 `hflow selftest --tier l0|l1|l2|l3|all-offline|all` 运行契约单测、离线沙箱闭环、实时 CLI 探针与故障审计（其中 `--tier l2` 包含只读的 `l2.core.shell_hygiene` 仅 `WARN` 检查，用于发现 shell（`zsh`）/`gitstatusd` 进程风暴与堆积的已结束 Herdr 终端）；遇参数漂移、模型退役或卡死事件时，用 `hflow evolve status` / `recommend` 审查脱敏事件，用 `hflow evolve apply` 做本机安全自愈（刷新目录、复测 L2、清理恢复的健康状态），或用 `hflow evolve export-fixture --id <id>` 导出通过严格隐私门禁的 L0 回归 fixture。人工门禁另用 `hflow evolve status [--all]`、`recommend [--id]`、`apply --id [--plan]`、`snooze`、`dismiss`（`prp-*` 提案或 `inc-*` 事件）、`undo` 与 `review --run --llm --plan` 处理待审提案；不带 `--id` 的 `hflow evolve apply` 仍只做上述本机自愈。
- **一键复盘与自动修复**：用 `hflow retro`（一键复盘执行模式与失败聚类）、`hflow retro --review`（自动调 `agy` 只读审查根因）与 `hflow retro --fix [--apply]`（隔离 worktree 内自动用 `agy` 修复并过 L0+打包硬验收，显式 `--apply` 才合入并安装）。
- **跑后自动审查与人工门禁演进**：终端 run、`closeout --apply`、非 `--plan` 的 `deliver` 或已完成的 v1 wait 结束后，hflow 跑确定性 post-run review，只生成待审 `prp-*` 提案，从不自动落地；审查失败不导致父命令失败。已批准的 lesson 最多向后续非只读 Worker 简报注入 3 条作用域约束。用 `HFLOW_DISABLE_EVOLVE` 关闭；通知模式 `HFLOW_EVOLVE_NOTIFY=inbox|terminal|off`。`hflow prune --retro-days`（默认 30）与 `--no-evolve` 控制 retro/evolve 产物清理，默认仍是 dry-run，需 `--apply` 才删除。

使用显式 Cursor 模型档位，避免 `auto`、`default` 与 `composer*`，并优先使用非加速基础额度槽位（`cursor-mid` 排在首位以优先消耗 Cursor 基础用量）；`grok` CLI 固定锁死其默认长上下文主力模型与 `xhigh` 推理档，严禁让 `grok` 跨模调用其它模型。统一版 Grok Build 的 `cursor-agent` 由兼容探针自动识别，匹配其启动参数；不要手工照搬旧 Cursor 参数（如 `--add-dir`）。

### 本地全速 Turbo 模式

默认执行档是 `balanced`。需要本机去串行、把内外两层并行拉满时，切到全速 Turbo。下列触发方式任一即可：

- 单次旗标：`--turbo`，或 `--profile turbo`。`--profile` 取值 `auto`、`balanced`、`turbo`；`auto` 跟随本机默认档。`ExecutionSpec` 也可写 `"profile": "turbo"`，或在 `profile` 为 `auto` 时写 `"turbo": true`。
- 环境变量：`HFLOW_PROFILE=turbo`，或 `HFLOW_TURBO=1`（`true` / `yes` / `on` / `turbo` 同样打开；`0` / `false` / `no` / `off` / `balanced` 关回均衡档）。两者同时设置时，合法的 `HFLOW_PROFILE` 优先。
- 本机默认：`hflow config set-profile turbo`（把 `execution_profile` 写入 `$HFLOW_HOME/config.json`；同一命令可切回 `balanced`）。
- `decompose` 可用 `--max-concurrent` 覆盖当次本机分片并发上限，取值钳制在 1–64，允许低于 Turbo 默认值。

Turbo 相对均衡档只做增量，不改既有拆片口径（`decompose` 仍优先 **6–16** 路、总体 **4–16** 路、最多 16 路分片；`race` 仍是 **2–16** 路）：

- 本机并发上限放开到 **64**（`1–64`），Turbo 默认本机并发 **32**（`turbo.local_max_concurrent`，可在 1–64 内配置）。均衡档默认 **16** 的口径保持不变。
- 并行健康探针、并行 worktree 建树水合（`parallel_worktree_prep`，默认开）、并行赛马的验证与审计，以及并行 QA（`parallel_qa`，默认开：verify 与 audit 一起跑）。
- worktree 模式下，符合条件的失败分片默认 **2** 路异构竞速修补（`speculative_repair` 默认开，`speculative_repair_runners` 默认 2，可配 2–4）。实际路数受并发槽位和符合条件的模型族数量限制。赛马默认候选数为 **5**（可配 `2–64`）。
- **Quality-First Gates**：配额桶铺开按槽位生效档位（`model_stack.tiers` 优先级 `high` > `mid` > `low` 高于 `slots.<slot>.tier`）保持档位顺序（`high → mid → low → other`），低档不会插到高/中档前面；非显式指定的降级 Runner 会排在健康 Runner 之后（Turbo 下与健康池分别交错铺桶，质量准入中同档位也排在健康 Runner 之后），避免降级槽位插队抢占健康候选。赛马与投机修补默认排除 `low` 档，以及可靠度 `< 0.65`（`n >= 3`）的 Runner；显式 runners 可覆盖，候选不足时优雅回退。默认修补模式 `quality_gated`：异构**分片隔离**严格审计（仅对照当前分片 `shard_base..HEAD` 差异与分片契约审查，不因未合入的兄弟分片误驳），仅当通过、0 缺陷且分数 `>= 0.85` 时提前胜出并取消兄弟，否则留到全部结束后选最高分；同时发出 `speculative.audited` 与 `speculative.rejected`。`best_of_all` 等全部修补候选结束再合入最高分。赛马与修补最低质量分为 `0.70`（`min_race_quality_score`）。分片 `required_checks` 为空时回退到 `verify_command`。失败 Runner 属于低档或不可靠时换成更强模型。`hflow config set-profile` 另接受 `--speculative-repair-mode`、`--speculative-repair-min-score`、`--min-race-quality-score`、`--min-quality-reliability`。
- Worker 内部原生多 Agent 按复杂度与角色自适应调控（`simple` 0–2、`medium` 2–4、`complex` 3–4 / 最高 4–8，只读审计员限制 0–2 避免 900s 超时）。`HFLOW_INTERNAL_MULTI_AGENT=0` 仍可关闭注入。严禁递归派发 Herdr Flow。

硬边界（配置无法关掉）：

- `local_only` 恒为真（且 `balanced` 默认同样留在本机，除非显式传非本机 `--host` 或启用 `fleet.allow_remote_spillover=true`）。Turbo 严格本地执行，不会自动把任务溢出到远端 SSH 主机；只有该次调用显式传入 `--host` 时才跨机。该护栏仅约束 coding-agent 派发；显式启用 `compute_pool`（或通过 `HFLOW_VERIFY_HOST` / `hflow verify --host` / `--ui-host`）仍可将重型验证、分片测试与 UI 录屏采集卸载到远端计算节点，同时保持 AI CLI 与凭据留在本地。
- `allow_fast_models` 恒为假。Turbo 绝不启用 `*-fast` / `build-fast` 模型（non-fast 硬护栏）。

## 5. 手工 `spawn`：v1 兼容闭环

以下是主控的 legacy 批次操作。先写好 `api.md`（目标、契约、允许路径与验收），以实际测试命令替换示例。工作树改动重叠时用 `--isolation worktree`；只有经核对后需带入未提交基线时才加 `--copy-dirty`。批次上限 16 路，用重复的 `-j` 和 `-p` 分配任务与路径。

```bash
hflow doctor
hflow spawn --isolation shared --view auto --wait --verify 'python3 -m unittest discover -s tests' \
  -j api mid ./api.md -p api src/api
hflow status
hflow tail --batch "$B" -j api -n 40
hflow wait --batch "$B" -j api
```

`$B` 为派发得到的批次 ID。后台等待的首轮 `NotificationTimeoutSeconds` 设为 **45–60 秒**，不要盲等 600 秒。启动 Fail-Fast 早返即处理；登录阻塞时提醒用户恢复登录后单路 `retry ... same`，缺 Key、持续连接失败或限流时换健康 Runner（中坚池健康对端可用 `alt`）。保留健康及已完成任务，仅重跑受影响任务。

```bash
hflow retry --batch "$B" --wait -j api alt
hflow fix --batch "$B" --wait -j api ./fix-api.md
```

先核对 `OUT-OF-SCOPE`、实际 diff 和验收结果，失败才返修。v1 没有 v3 的收尾计划保护；先人工列出合入与清理范围，经确认后 `worktree` 批次用 `hflow merge --batch "$B" --cleanup`；`shared` 批次用 `hflow close --batch "$B"`。最后用 `hflow status` 核对是否还有本批次残留的终端、Tab 或工作树，并在目标工作区重跑验收。

## 6. 只读进度图

`hflow` 启动 run 或 v1 批次时自动发布只读快照。在 Herdr 内运行会在后台准备原生 `Herdr Flow` Mod Tab，保留当前焦点。启动时加 `--no-viz` 或设置 `HFLOW_VIZ=0` 可关闭自动发布和开窗。

**Worker 视图**：默认 `hidden`，子 Worker 在后台终端运行、不抢用户焦点（Herdr 原生可折叠 `Helpers` 中可见）；`--view hidden|split|tabs`（或 `HFLOW_VIEW`、`hflow config set-view`）显式选 split/tabs 时才开窗，并在前后恢复用户原焦点。浮层面板 `HFlow Workers`（`Cmd+Shift+P` → `HFlow Workers`，或 `herdr-app do mod.open --name hflow-workers`）可查看实时 Worker 列表、切换终端或 2x2 网格，不改变当前焦点；`hflow-graph` 面板内亦有入口按钮。

主控可用 `hflow graph` 导出快照、`hflow watch` 在终端观察，或用 `hflow ui` 打开本机网页。用 `--run`、`--batch` 或 `--repo` 选择范围。多 Wave 由主控按 Skill 编排，传递冻结的 `--target-sha`、`--from-next`、`--mainline-verdict`，图谱会按 SHA、Next、Verdict 自动串起 Pipe，无需 `--pipe` 参数。

## 7. Fleet、独立仓发布与 OPC OS

- **探测与放置**：主控用 `hflow nodes` 查看本机及纳管 SSH 节点的在线状态、负载和 Runner，用 `hflow run --spec-file job.json --host auto` 选健康节点；也可显式传 `--host local` 或已纳管的 SSH 别名。本机用 Herdr，远端用 SSH + tmux；自动探测 Windows/WSL2 节点（`wsl -l -q` 与 `host_wsl_distros` 覆盖、经 base64 进程替换保留 SSH `stdin` 通道），并通过 SSH `ControlMaster` 复用连接与 OS/架构/工具链能力探测。只向用户授权的主机派发。
- **远程计算池与多机验证**：默认关闭（显式按需启用），通过 `hflow compute list|doctor|run|enable|disable|clear-cache`、`hflow config set-compute`、`hflow config` 或环境变量 `HFLOW_COMPUTE_POOL` / `HFLOW_VERIFY_HOST` / `HFLOW_UI_HOST` 管理。coding-agent CLI 与凭据始终留在本地，仅将重型验证、构建、分片测试与 UI 录屏采集卸载到健康 SSH/WSL2 节点，借助温槽位（warm slots）、经 SSH `stdin` 传输的增量 `git bundle`、`clean_untracked` / `preserve_build_outputs`（同提交温槽位跳过 `git clean`，切换提交始终清理；多步检查经 `run_command_sequence` / `run_verification_sequence` 在同一持有槽位内顺序执行并关闭单步缓存，单步经 `ResourceManager.run_verification` 透传 `prefer_host`/`force_local`）、能力路由、熔断器及 `fallback_local`（并将 `remote_env_error` 与代码失败隔离）保障稳定性。`hflow verify [--repo .] [--host auto|local|<ssh>] [--shards [auto|N|1]] [--no-cache] -- <cmd>` 支持干净树 SHA 级 `verify_cache` 与自动分片（空闲远端槽位 `>= 2` 时启用）；各队形共用同一 `ComputePool`，返修时优先重跑失败目标（`[Fail-First Targets]`）再跑全量套件；`ui-verify` 与 `run` 支持 `--ui-host auto|local|<ssh>` 实现远端录屏采集、本机 VLM 评审。
- **分支交换**：可通过 `HFLOW_GIT_HUB_HOST` / `HFLOW_GIT_HUB_BASE`（或 `~/.herdr/hflow/config.json`）配置集中式裸仓 Git Hub。Worker 无法直连 Hub（连接错误且退出码 `!= 255`）时，自动经 SSH `stdin` 流式导入 `git bundle`（`transport="bundle"`）、跳过 hub 推送、抢救仅本地提交，并以 base64 bundle 经 SSH `stdout` 拉回提交（`pull_remote_branch_bundle`）；`RemoteTmuxExecutor.poll` 失败时回传去 ANSI 的 `log_tail` 与单行错误摘要（最多 240 字符），并在相关远端调用统一透传 `wsl_distro`。未配置或 Hub 不可达时，仅在该操作支持且用户允许的情况下回退 `origin`，核对要同步的分支与 SHA。任何向远端推送都使用已获授权的目标。
- **工作区 CoW 水合**：隔离 worktree 与分片验收克隆会自动水合 git 忽略的依赖（含 monorepo `node_modules`）和编译产物（`dist/`、`build/`、`out/`、`.next/`、`*.tsbuildinfo`）。macOS 用 APFS clonefile，Linux 用 reflink；没有写时复制的文件系统上，依赖回退为符号链接，产物回退为有界复制。水合结果保持被忽略，因此 `git status` 干净，后续写入留在隔离工作区。`HFLOW_WORKSPACE_HYDRATION=auto|cow|symlink|copy|off`（默认 `auto`）选择策略；仓库可选 `.hflow/hydrate.json` 调整包含范围与回退上限，环境变量覆盖文件中的模式。远端 Linux 节点若存在 `~/.hflow-worktrees/<slug>/.warm-cache`，会在检出成功后尽力 reflink 顶层及下一层的 `node_modules`、`dist`、`build`、`out`（失败则按同样规则回退），且不得影响 worktree 创建。
- **独立发布**：本仓库是代码与文档的发布源。用仓库当前的构建入口运行测试、打包并原子安装单文件 `~/.local/bin/hflow`，同步 Skill（含 `~/.agents/skills/herdr-flow/SKILL.md` 及已存在的 `~/.gemini/skills/herdr-flow/SKILL.md`）、规则与 Herdr Mod；当 `~/.herdr/hflow/config.json` 配置 `"auto_sync_nodes": true`（或显式传 `--sync-nodes` / 跑 `make release`）时，`scripts/build.py --install --verify` 在本地校验通过后自动执行 `hflow sync-nodes` 同步所有在线纳管节点（对无 `scp` 的 Windows/WSL2 节点自动经 SSH `stdin` 流式写入 `~/.local/bin/hflow`；离线节点仅记录清单、不阻断本机安装，可用 `--no-sync-nodes` 跳过）。
- **项目级研究文档沉淀与 sTLA+ 形式化验证**：
  - **研究沉淀（`hflow research`）**：按 7 级优先级解析根目录（`--research-dir` > `ExecutionSpec.research.root_dir` > `HFLOW_RESEARCH_DIR` > `.hflow/research.json` > 命中的规则包 > `$HFLOW_HOME/config.json` `research` > `docs/research`），主题目录为 `<research_dir>/<YYYY-MM-DD>-<slug>/`（受限 YAML 1.2 frontmatter、`SUMMARY.md` 与哨兵围栏幂等 `INDEX.md`）。非 mock Worker 简报自动注入 `[项目内研究文档沉淀规范]`（严禁将报告写入 `.claude/`、`~/.claude/plans/`、`brain/scratch`、`/tmp`）及受 `HFLOW_RESEARCH_CONTEXT` 控制的有界只读 `[项目已有研究索引摘要]`（由扫描 `<research_dir>` 下各主题 frontmatter/元数据生成）。主控用 `hflow research init|index|promote` 沉淀与刷新索引（`hflow config set-research` 配置本机默认值）；`worktree_gc.py` 在未传 `--discard-unmerged` 时保护未沉淀研究 worktree，`salvage_worktree_research()` 在 closeout 清理主/辅助 worktree 与赛马落败分支保留（默认 `preserve_race_losers=true`）时归档 `research_salvage` 产物，`hflow prune` 默认保护未沉淀研究产物并给出 `promote` 提示；v1 `hflow close --batch <id>` 遇含未合并研究文档的 worktree 默认保留并做部分关闭（显式 `hflow stop --apply --discard-unmerged` 与 v1 `hflow close --force` 可绕过保护直接删除且不做抢救）；`closeout`/`deliver` 在 `auto_index_on_closeout` 开启且有研究改动时自动更新 `INDEX.md`。
  - **sTLA+ 形式化验证（`formal/`）**：覆盖 4 份核心并发规格（`DeliveryGuardrails`、`DagSpeculativePipeline` 3 模式、`WorktreeGcSafety`、`ComputePoolLease`，共 6 组基线配置与 27 个定向负向变异对照）。修改相关并发模块或 `formal/` 时，执行 `make test-formal`（`python3 scripts/formal_check.py --require-stla`，支持 `HFLOW_STLA_BIN` 定位 `stla`，缺失且未传 `--require-stla` 时返回 `skipped_no_stla` 退出 `0`）并查阅仓内本地 Skill `.agents/skills/verify-herdr-flow-formal/SKILL.md`（不随 `scripts/build.py --install` 自动同步）。
- **OPC OS**：与终端共享 `ExecutionSpec` 及事件协议。支持该接口的构建用 `hflow run --spec-file job.json --json-events`，消费者按 NDJSON 逐行解析并记录终态及退出码。v3 扩展可选，保留 v2 字段读取兼容（如 `repoPath`、`verifyCommand`、`qaPolicy`、`closeoutPolicy`）。迁移旧 spec 前审查其自动合并策略；落地遵循 Release Judge 档位（`manual` 停在确认，`judge` / `strict` 由 `hflow deliver` 落到仓库标准）。
