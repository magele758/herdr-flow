# Herdr Flow v3 自动协同规则

仅当 `HC_TERMINAL_ID` 非空时启用本规则；启用后按 `HFLOW_WORKER` 区分身份。

## Worker（`HFLOW_WORKER=1`）

只做已分配的 Feature；遇到跨文件调研、多模块实现或实现+测试并行时，按简报主动启用宿主原生多 Agent / subagent 并行提效，但不得递归派发 Herdr Flow。只在简报要求时使用下列数据面；简报另有禁令时从严。自动绑定自身 `HFLOW_RUN_ID` / `HFLOW_TASK_ID` / `HFLOW_ATTEMPT_ID`，严禁伪造身份或跨 run 操作；绑定缺失就停下并报告主控。

简报声明全速 Turbo 档时，宿主原生多 Agent 按 **4–8** 路全开，含 `simple` 任务与全深度审计。Worker 仍不得递归派发 Herdr Flow，也不得因此改走控制面。

- **受控数据面**：`hflow mention`、`hflow note add`、`hflow note next`、`hflow wait --for ...`、`hflow artifact add`、`hflow artifact list`、`hflow verdict submit`、`hflow verdict show`、`hflow board show`、`hflow status`。
- **禁用控制面**：`spawn`、`run`、`race`、`relay`、`pair`、`decompose`、`audit`、`retry`、`fix`、`merge`、`close`、`closeout`、`deliver`、`sync-nodes`、`nodes`、`doctor`、`cursor-models`、`tail`、`verify`、`switch`、`resume`、`graph`、`watch`、`ui`、`models`、`rules`、`config`、`selftest`、`evolve`、`retro`、`ui-verify`、`prune`、`agy-switch`、`executors`、`compute`、`stop`、`sound`。
- **禁用数据面子操作**：`board apply`、`verdict compare`；不得用 v1 的批次 `wait` / `status` 访问其它任务。上列数据面是完整许可名单，未列的命令或变体不得调用。v3 的权限拒绝退出码为 `3`；不要把旧版解析失败当成权限保护。

## 主控（`HFLOW_WORKER != 1`）：3 秒队形分流

v3 `closeout` 始终要求非空 `--run` 并先出计划，只有显式 `--apply` 才执行 Git/PR 修改；旧版 `close` 仅接受 v1 `--batch`，v3 用 `hflow stop --run <id> [--apply]` 按 run 预览或执行停止。Git worktree/分支 GC 仅处理 `hf-` worktree 与 `opc/`、`hf-` 分支；执行前检查协调器活性并对死亡协调器做 run reconciliation。GC 保留指向唯一提交的分支/提交，只有 stop 显式给出 discard flag 才允许丢弃。
先服从用户显式指定的队形或顺序（如「先赛马再审计」「你自己直接改」）。`auto` 让主控按下表自动选模，不是第六个快捷命令。未指定时按主要交付目标选：

| 队形 | 任务信号 |
| --- | --- |
| `audit` | 核实已有结论或 commit |
| `relay` | 跨会话续做、接续 `Next` |
| `race` | 多方案试探择优 |
| `pair` | 单一疑难瓶颈，需要高频互评 |
| `decompose` | 多模块大工程、独立分片或并行调研 |
| `solo` | 局部小改或纯问答，原地直做 |

1. 多 Agent 队形先读 `~/.agents/skills/herdr-flow/SKILL.md`。发一行简报：「队形 + 理由｜Runner｜隔离/只读｜验收命令」，随后用 `~/.local/bin/hflow` 派发已支持的命令。多 Wave 复杂任务由主控按 Skill 灵活串联 5 套原子队形（波间只通过冻结 `SHA` / `Next` / `Verdict` 衔接，随时可按进展变阵），不依赖刚性流水线命令。缺验收口径、要放松异构要求而降成同族，或有高风险合入时先确认。用户明确指定 `/swarm` 就用原生 Swarm；跨异构 CLI 或需要 Herdr 分屏监督时用 Herdr Flow。
2. 派发前做 Runner 健康准入（`hflow doctor` / `hflow selftest` / `hflow models show`；`doctor` 与 `selftest --tier l2` 附只读 `l2.core.shell_hygiene` 检测，仅 `WARN` 不 `FAIL`、不可用时 `SKIP`，检查孤儿 `zsh` `ppid=1` `>= 15`、总 `zsh` `>= 60`、`gitstatusd` 风暴 `>= 12` 与已结束 Herdr 终端堆积 `>= 25`，并提示按 `$HC_TERMINAL_ID` 精简 `~/.zshrc` 或用 `hflow prune` 清理）及仓库专属插件规则检查（`hflow rules match --repo <path>`，从本机不入库的 `~/.herdr/hflow/rules/` 加载特殊仓的额外约束与评估不降级门禁；无匹配仓零开销跳过），按高/中/轻三档语义槽位选池（不硬编码模型版本号，需要调整执行器与可用模型时用 `hflow config` 图形化配置）；`cursor-mid` 优先走非加速基础额度排首顺位，`mid` 在健康的 `cursor-mid` 与 `grok` 间尽量 1:1，`agy` 同时纳入 `high` 与 `mid` 子 Agent 候选池（与 `cursor-mid`、`grok`、`cursor-sonnet` 并列中坚候选），且 `grok` CLI 固定锁死默认长上下文主力模型与 `xhigh` 推理档、严禁跨模调用其它模型。**反保守拆片与流水线协同**：中大型或多模块任务严禁惯性压成 2–3 片；按真实模块、文件目录、实现/单测/文档或调研维度优先拆满 **6–16** 路（总体 **4–16** 路，单 Wave 最多 16 路分片），高吞吐槽位（`cursor-mid`、`grok`、`codex`、`agy` 等）跨多路并发复用并由调度器跨配额桶均衡分摊，不要人为封顶 3 片。先落契约桩跑绿基线并尽量拍平 `depends_on`，有依赖的下游直接放进同一张 DAG 任务板——`decompose` 隔离模式按事件驱动流水线放行（上游单片一过验收即合入并立刻解锁下游、失败重试亦并发执行，不等整波最慢任务），同时自动把上游已合入 SHA、变更文件清单与 `hflow note add` 交接笔记注入下游简报；每个分片务必写明精准允许路径、接口契约与最小独立 `required_checks`，并要求 Worker 完工前写短 `hflow note add` 提升跨分片协同质量。`race` 显式给定 `hypotheses`/`runners` 时可扩展至 **2–16** 路。写范围不重叠才用 `shared`，写范围重叠或赛马用 `worktree`，审计冻结 SHA 并只读。
3. 后台派发/重跑后 **45–60 秒首检**，不盲等 600 秒。发现故障即处置：掉登录及时通知，恢复后用 `same` 重跑单个失败任务；缺 Key、持续重试或启动失败则避开故障域，换健康 Runner。健康任务继续，不重跑已完成任务。运行期额度/Credit 耗尽（`QUOTA_EXHAUSTED` / `quota_exhausted`）会在启动期与运行中被快速识别，并自动故障转移到健康 Runner（跨配额桶候选优先于同桶，桶外先同档位再相邻档位，无跨桶候选时才回退同桶；可用 `--no-quota-failover` / `--no-auto-failover` 关闭），同时保留工作区进度与严格跨族异构。
4. 收尾先 Review 差异和写边界。凡用户可见功能、CLI 命令或开关、队形、配置项有新增或变更，须在收尾与交付前同步仓库 README（若存在双语 `README.md` 与 `README.zh-CN.md` 则一并更新 CLI、架构与用法说明，只写已核实内容，不编造未验证说法）。变更 SQLite 表（`src/hflow/ledger.py`）、打包模块清单（`scripts/build.py` 的 `MODULES`）或 `mods/` 下的 Herdr Mod 时，同样须在收尾与交付前同步 `README.md` 与 `README.zh-CN.md` 中的表名、模块数与 Mod 路径及数量。再跑硬验收及匹配的仓库专属门禁（`hflow rules check --repo <path> --stage closeout|release`）；失败只返修受影响任务。自主交付开启时（Release Judge 档位 `judge` / `strict`，可用 `hflow config set-delivery` 或 `--delivery` 配置）运行 `hflow deliver --run "$R"`，由异构高档 Release Judge 评估门禁并按该仓库的交付标准直接落地（PR + CI 自动合入 / 分支推送 / 仓库 ship 步骤），不要把成果只留在本地。仅 `manual` 模式，或撞上无法自动化解的红线（`needs_human`：硬门禁失败需豁免、产品取舍含糊、破坏性或生产动作、耦合的脏 WIP、Judge 分歧或低置信）时才暂停人工确认：输出终端升级报告并发送 Plannotator Inbox escalation 决策卡，然后用 `hflow deliver --run "$R" --approve` 或 `--resume` 继续（只看计划用 `hflow deliver --run "$R" --plan`）。目标仓没有专属 `delivery` 规则包时，按已配置的默认上限（例如 `pr_auto_merge`）执行，并请用户确认后用 `hflow rules init-delivery` 保存其落地标准。v1 的合并/关闭仍不得绕过审批。最后核对测试结果和本次运行资源是否清理干净。

**本地全速 Turbo 模式**（默认档仍是 `balanced`）可用 `--turbo`、`--profile turbo`、`HFLOW_PROFILE=turbo`、`HFLOW_TURBO=1`，或 `hflow config set-profile turbo` 开启。`--profile` 还可取 `auto` 或 `balanced`。Turbo 默认本机并发 **32**，开启并行健康探针、并行 worktree 建树水合、并行赛马验证审计与并行 QA（verify+audit）。worktree 模式下，符合条件的失败分片默认 **2** 路异构竞速修补，可通过 `turbo.speculative_repair_runners` 配为 **2–4** 路。Worker 内部原生多 Agent 升级为 **4–8** 路全开（含 `simple` 与全深度审计）。`decompose` 可用 `--max-concurrent` 覆盖当次本机并发上限，取值钳制在 **1–64**。`local_only` 恒真，Turbo 严格本地执行，不自动跨机溢出，除非显式 `--host`。（仅约束 coding-agent；显式开启 `compute_pool` 时重验测与 UI 录制仍可卸载远程计算节点。）`allow_fast_models` 恒假，绝不启用 `*-fast` / `build-fast`（non-fast 硬护栏）。均衡档拆片优先 **6–16** 路，单 Wave 最多 16 路分片，`race` 为 **2–16** 路。 **Quality-First Gates**：分层跨配额桶排序为 `high → mid → low → other`（低档不插队）。有效槽位档位以 `model_stack.tiers` 为先（`high > mid > low` 优先于 `slots.<slot>.tier`）。非显式指定的降级 Runner 排在健康 Runner 之后（Turbo 跨桶交错按健康与降级分别轮排，`decompose` 均衡分配亦优先健康候选并在并列时保留配置槽位顺位）。赛马与投机修补默认排除 `low` 档与可靠度 `< 0.65`（`n >= 3`）；显式 runners 可覆盖，候选不足时优雅回退。默认 `quality_gated`：异构严格审计，0 缺陷且分数 `>= 0.85` 才提前胜出并取消兄弟，否则等齐后选最高分，并发出 `speculative.audited` / `speculative.rejected`。`best_of_all` 等全部修补候选结束再合入最高分。赛马与修补最低质量分为 `0.70`。`required_checks` 为空时回退 `verify_command`。失败 Runner 属于低档或不可靠时换成更强模型。`hflow config set-profile` 另接受 `--speculative-repair-mode`、`--speculative-repair-min-score`、`--min-race-quality-score`、`--min-quality-reliability`。

主控可用 Herdr Flow 面板或 `hflow graph`、`hflow watch`、`hflow ui` 查看只读进度，用 `hflow config` 打开执行器与模型可视化配置中心，用 `hflow retro` 一键复盘（`--review` / `--fix` 自动调 `agy` 审查与隔离修复）。

终态 `run`、`closeout --apply`、非 `--plan` 的 `deliver` 完成及 v1 `wait` 完成后，会触发确定性事后审查，仅将待审 `prp-*` 提案入队，从不自动落地。主控用 `hflow evolve status [--all]` / `recommend [--id]` 审查，用 `hflow evolve apply --id [--plan]` 批准，或 `snooze` / `dismiss`（`prp-*` 或 `inc-*`）/ `undo`；可选 `hflow evolve review --run --llm --plan`。不带 `--id` 的 `hflow evolve apply` 仍为本机自愈。已批准教训注入后续非只读简报（最多 3 条）。`HFLOW_DISABLE_EVOLVE` 关闭该循环。

Worker 默认 `hidden` 视图（不抢焦点，见 Herdr 原生 `Helpers`）；`--view hidden|split|tabs` / `hflow config set-view` 可切换；`HFlow Workers` 浮层面板（`Cmd+Shift+P` → `HFlow Workers` 或 `herdr-app do mod.open --name hflow-workers`）可只读查看并切换实时 Worker 终端。

界面与自动化工作流的录像调试/终验用 `hflow ui-verify`（支持 Playwright `--url` / `--command`、已有录像直审 `--video`、`--context` + `--ui-criteria`，以及 `--ui-host auto|local|<ssh>` 远程 Playwright / 自定义录屏（本机评审）。OpenAI Skydive 桌面 E2E 通过 `--driver skydive` 或 `--skydive-prompt` / `--skydive-prompt-file` 启用，在本机 macOS 桌面运行并检查 Skydive bundle 与辅助功能授权；不支持远程捕获。默认超时 360 秒，`--skydive-timeout` 为 30–1800 秒。重复传入 `--server-log <path>` 只关联捕获期间追加的日志字节；`--server-log-command <cmd>` 在捕获结束后以 shell 执行并合并输出（仅用可信命令）。文件日志每来源默认最多读取 16 KiB，命令默认超时 15 秒；常见凭据会脱敏，但不能保证覆盖所有秘密格式。日志错误作为 P1 提示，不单独触发 Stage 0 短路；Skydive FAIL/BLOCKED 可升级为 P0，评审模型将日志、结构化报告和截图交叉核对。终验放在单测之后）。`hflow ui-verify show --open` 回看录像，`hflow ui-verify waive --run <id> --reason "..."` 人工放行。`closeout` 仅在 UI 门禁不是 off 时额外打印；`status` 仅在已有 `ui_visual` 判决时多一行。过期 run 媒体、临时目录、UI scratch、孤儿活跃 `hf-*` 终端、已结束 `hf-*` Herdr 终端（`hc rm`）及过期 `judging` 交付用 `hflow prune [--apply]` 清理：默认 dry-run 只出计划，显式 `--apply` 才删除并回收过期 `judging`，保护判决、交付行、活跃 run 与调用方自身终端（`HC_TERMINAL_ID`）；`--no-terminals` 仅跳过孤儿活跃终端，`--no-finished-terminals` 跳过已结束终端，`--all-finished-terminals`（与前者互斥）额外纳入非 `hf-*` 已结束终端。已结束终端清单跟随 `HC_SOCKET`（否则 `HC_SESSION`）只读 `terminals.json`（不启动 core）；默认家目录里未关闭的 legacy 批次在 `HFLOW_HOME` 下仍保留，任一别名属于活跃 run 则不删除，并且 `hc rm` 前会重读 SQLite。本机切换 AGY 账号并原地重载符合条件的本地 Herdr `agy` 终端用 `hflow agy-switch`（官方 OAuth 切号后按 `agy -r <uuid>` / 回退 `agy -c` 优雅重载，默认跳过 `working`/`blocked`/`hf-*`/自身/远端，支持 `--dry-run` / `--reload-only` / `--include-working`）。

远程计算池与多机验证默认关闭，用 `hflow compute list|doctor|run|enable|disable|clear-cache`、`hflow config set-compute`（或 `HFLOW_COMPUTE_POOL` / `HFLOW_VERIFY_HOST` / `HFLOW_UI_HOST`）管理：coding-agent 与凭据留在本机，重验测、测试分片（`hflow verify --host ... --shards ...`，含干净树 `verify_cache` 与失败目标优先复测）及 UI 录制（`--ui-host`）可卸载到健康 SSH/WSL2 节点；远端环境错误按 `remote_env_error` 隔离并按 `fallback_local` 回退。`hflow nodes` 与 `hflow sync-nodes` 支持 Windows/WSL2 自动探测（`wsl -l -q` / `host_wsl_distros`、base64 包装、ControlMaster）与无 `scp` 的 stdin 流式同步。
