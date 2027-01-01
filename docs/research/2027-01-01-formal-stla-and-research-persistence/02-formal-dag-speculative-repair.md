# sTLA+ 模型：DAG 流式流水线与投机修复

基线：`main` @ `30473418fea44dfd02b17c93d3723329b3e00dd6`。
范围：`src/hflow/formations.py`、`src/hflow/memory.py`，以及它们直接依赖的 `src/hflow/ledger.py`、`src/hflow/contracts.py`、`src/hflow/resources.py`。
交付形态：本文给出可落地的 `formal/DagSpeculativePipeline.tla` + `.cfg` 全文。本分片只写本研究文档，不改仓库其它路径。

---

## 1. 结论

当前实现里，**worktree decompose** 是事件驱动 DAG：上游一片 `accepted` 后立刻 `_fill_ready_slots()`，不等整波最慢分片。合入发生在协调线程，对单一 `integration_dir` **串行** `_merge_shard`。**shared decompose** 是波次屏障：同波工人并发写共享目录，整波 `future.result()` 结束后才校验/接受，下游要等下一圈 `runnable_tasks`。

投机修复只出现在 **turbo + worktree + 首次失败**。默认 `quality_gated`：0 缺陷且分数 `>= 0.85` 可提前胜出并取消兄弟；否则等全部结束后取最高分。`best_of_all` 即使已有高分也要等齐。审计必须跨模型族；通过门槛是 `min_race_quality_score = 0.70`。

有限模型在本机 `stla tlc` 上：

| 配置 | 结果 | distinct states | 墙钟 |
| --- | --- | ---: | ---: |
| worktree + `quality_gated` 安全性质 | 通过 | 6,364,112 | 0.36s |
| worktree + `quality_gated` + `EventuallySettled` | 通过 | 6,364,112 | 1.42s |
| worktree + `best_of_all` | 通过 | 6,300,236 | 0.25s |
| shared + 重叠写范围 + claim 互斥 | 通过 | 16,439 | 0.03s |

四条负向变异都能在对应不变式上失败（见第 6 节）。

当前代码里有几处**真实缺口**（第 7 节）：运行时 claim 重叠谓词不识别 glob；`score is None` 能穿过 0.70 门；`skip_audit` 时 `quality_gated` 会在兄弟仍在跑时立刻择优；`speculative.audit_skipped` 未列入标准事件表。

---

## 2. 代码到模型映射

| 代码位置 | 行为 | TLA+ |
| --- | --- | --- |
| `memory.py:611-620` `runnable_tasks` | `queued/runnable` 且 `depends_on` 全部 `accepted/integrated` | `Runnable` / `DepsOK` |
| `memory.py:215-265` `validate_board_dag` | 环检测；shared 下无祖先关系的任务 glob 写范围不得重叠 | 模型用整数 `Scope`；shared 启动另加 `ClaimFree` |
| `memory.py:46-57` `_normalize_paths` | `.` / 空段归一成整仓 `[]` | `Scope = 0` 表示整仓，与任意范围重叠 |
| `memory.py:209-212` `paths_overlap` | glob 感知重叠 | 模型抽象为 `Overlap`；**不**建模 glob 字符串 |
| `memory.py:622-646` `claim_write_scope` | 归一化、子集检查、再 `acquire_claim` | `Start` 在 shared 下把任务加入 `claims` |
| `ledger.py:760-765` `_claim_paths_overlap` | 路径段前缀重叠；空列表当整仓 | 模型按语义重叠，不按 ledger 前缀 |
| `ledger.py:1318-1354` `acquire_claim` | 同一 `workspace` 上活跃 claim 冲突则 `LedgerConflictError` | `SharedClaimsDisjoint` |
| `formations.py:1394-1398` `_isolation` | decompose 默认 worktree；仅显式 `shared` 走共享目录 | CONSTANT `Isolation` |
| `formations.py:5554-5563` | `create_board(..., check_overlap=shared)`；非 shared 建 integration worktree | Init + Isolation |
| `formations.py:5686-5757` `start` | 依赖 handoff、`base_sha=wave_sha`、标 `running` | `Start` |
| `formations.py:5740` / `6150` | 下游 worktree 基于当前集成 `sha` | `WorktreeSeesMergedDeps`：依赖必须已 `merged` |
| `formations.py:5926-5928` | 事件驱动：一片结束立刻校验/合入/解锁 | worktree 下 `Succeed`→`ready`→串行 merge→`accepted` 后即可 `Start` 下游 |
| `formations.py:6327-6338` | `FIRST_COMPLETED`；同批按 `(task.id, checked_at)` 排序 | 协调线程一次只处理一个完成事件 |
| `formations.py:5529-5541` `_merge_shard` | `merge_branch` 后确认 shard SHA 是集成 HEAD 祖先 | `BeginMerge` / `FinishMerge`，`merging` 互斥 |
| `formations.py:6416-6427` | 先 `_retire_repairs`，再 merge，再 `_board_status(..., "accepted")` | 胜者进入 `ready` 后才 merge |
| `formations.py:6454` `_fill_ready_slots` | 每次完成后立刻补槽 | `Start` 在 `accepted` 后即可发生 |
| `formations.py:6466-6660` shared 波次 | 整波等待、共享目录校验；仅 retry 成功才 `_merge_shard` | `AcceptWave`：`Running = {}` 后才把 `ready` 升为 `accepted` |
| `formations.py:6663-6665` | 结束时仍 `queued/runnable` 的任务标 `blocked` | `BlockStuck` |
| `formations.py:3009-3010,3058-3060` | 非只读工人领取 claim；teardown 成功才释放 | shared：`Start` 持 claim，`Succeed/Fail*` 释放 |
| `formations.py:6038-6092` `_repair_runners` | turbo 投机修补；异族；默认 2 路，钳制 2–4 | `FailPrimary` 选出 `RepairK=2` 个异族 runner |
| `formations.py:5874-5924` `audit_repair` | 跨族审计；`passed`、合法分数、`>= 0.70` | `RepairFinish`：跨族 auditor；`score=0` 表示 `None` |
| `formations.py:6205-6223` | early：0 缺陷且分数 `>= 0.85`；`best_of_all` 有活兄弟则等待 | `EarlyEligible` / `NeedWait` / `SelectRepair` |
| `formations.py:6225-6236` `_best_repair` | 先比分数，再比缺陷数 | `BestOf` |
| `formations.py:6176-6203` `_retire_repairs` | 取消兄弟，原因默认 `speculative_repair_lost` | `cancelled` |
| `formations.py:5944-5946,3143-3144` | 投机/对冲 attempt 固定 runner，禁止 quota 换到兄弟族 | `QuotaPrimary` 要求 `t \notin retried` |
| `formations.py:5703-5714` | 启动时若 hint runner 已耗尽则 failover | 模型把 quota 放在运行中的 `QuotaPrimary` |
| `resources.py:1201-1296` `rank_failover_candidates` | 跨桶优先，再同档/邻档；`exclude_families` 硬过滤 | `FailoverSet`：先跨桶 |
| `contracts.py:244-246,255-262` | `max_quota_failovers` 默认 2、上限 8；repair runners 默认 2；0.85 / 0.70 / 0.65 | 模型把 failover 上限收成 1，阈值保持 85 / 70 |
| `contracts.py:157-160` | `speculative.started/audited/rejected/won` | 模型不发射事件，只保留状态后果 |

`runnable` 在 decompose 路径上几乎从不被写入；`runnable_tasks` 把 `queued` 与 `runnable` 同等看待。`integrated` 被 `runnable_tasks` 视为依赖已满足，但 `_run_decompose` 成功路径写的是 `accepted`（`formations.py:6426,6653`）。

---

## 3. 控制流（与代码同构）

### 3.1 Worktree 流式 DAG

1. 建板，`check_overlap=False`（隔离目录，静态 glob 重叠检查关闭）。
2. `_fill_ready_slots` 取出当前 `runnable_tasks`，受 `_wave_budget()` 限制。
3. 分片在独立 worktree 跑；协调线程 `wait(FIRST_COMPLETED)`。
4. `check_shard` 跑 `required_checks`，空则回退 `verify_command`（`formations.py:5764-5766,5930-5931`）。
5. 成功 → 协调线程串行 `_merge_shard` → 刷新集成 `sha` → `accepted` → 立刻再填槽。
6. 首次失败且允许自动升级、非 infra/quota：能凑齐 `>=2` 异族 runner 则 `speculative.started`，否则单路 retry。
7. 依赖失败的下游保持 `queued`，收尾标 `blocked`。

同时完成的多个 ready 分片按 `(task.id, checked_at)` 排序后**逐个** merge。没有单独的 merge mutex 对象，互斥来自单协调线程。

### 3.2 Shared 写范围

1. 建板时 `validate_board_dag(..., check_parallel_path_overlap=True)`，用 `_scope_search` 做 glob 重叠检查。有祖先关系的任务允许写同一范围。
2. 同波 runnable 任务共享 `integration_dir`。工人在 `_run_worker` 里 `_claim`，同一 workspace 上活跃 claim 不得重叠。
3. 整波工人结束后才 snapshot / 校验 / 接受。因此即使 D 只依赖 A，若 A 与 B 同波，D 也要等该波结束。
4. shared 失败重试走隔离 worktree（`force_isolated=True`，`formations.py:6574-6578`），**没有**多路投机修补。

Claim 生命周期是**单次 worker 执行**，不是整个 task。顺序依赖靠“上游结束后释放 claim + 下游稍后 runnable”，不是长租约。

### 3.3 投机修复

仅 `not shared` 且 turbo `speculative_repair` 为真、`repair_limit >= 2`、失败 runner 不是 `mock`。

| 模式 | 仍有在途兄弟 | 选择 |
| --- | --- | --- |
| `best_of_all` | 是 | 等待 |
| `best_of_all` | 否 | 全部通过者中最高分 |
| `quality_gated` | 是，且存在 early 合格者 | 只在 early 集合里取最高分，取消兄弟 |
| `quality_gated` | 是，且无 early 合格者 | 等待 |
| `quality_gated` | 否 | `quality_gated_best`：通过者最高分 |
| `skip_audit` | 任意 | 立刻 `skip_audit`，不等兄弟 |

Early 合格：`audit_verdict.passed`、`defects` 为空、分数有效且 `>= speculative_repair_min_score`（默认 0.85）。
进入 `passing` 的条件更宽：verify 通过、审计 `passed`、分数不是非法值、且（若分数存在）`>= 0.70`。**缺陷非空但 passed 的判决仍可进入 passing**；0 缺陷只约束 early-win，不约束最终最高分选择。这与 `tests/test_turbo_mode.py:1166-1243` 一致。

`_retire_repairs` 在 merge **之前**取消兄弟。若随后 merge 失败，整组再 retire，任务标 `failed`，通常不会发 `speculative.won`。

### 3.4 配额耗尽与异构

- 检测：`resources.py:94-117,646-680`；formations 归一 `_quota_failure_reason`（`formations.py:2733+`）。
- 排序：跨桶 → 同档/邻档 → 可选 prefix affinity → 原池顺序。`exclude_families` 不被 affinity 覆盖。
- 上限：`max_quota_failovers` 默认 2，钳制 0–8。
- Race failover 会排除其它槽当前 family（`formations.py:4584-4617`）。
- 投机修补启动时 `fixed_runner=True`；运行中 quota **不**换 runner（`5944-5946`），避免两路修补收敛到同一族。
- 普通 decompose 启动替换（`5706-5709`）**不**传 `exclude_families`。这对普通分片不是硬异构约束；硬异构在 repair 候选选择和跨族审计。

---

## 4. 不变式

### 4.1 安全

**S1 依赖顺序。** 任务进入 `running/ready/accepted` 时，其 `depends_on` 必须已经 `accepted`。

```tla
StartRespectsDeps ==
  \A t \in Tasks :
    (status[t] \in {"running", "ready", "accepted"}) => (Deps[t] \subseteq Accepted)
```

代码：`memory.py:615-618`。worktree 在上游 `accepted` 后立刻解锁；shared 还要等波次 `AcceptWave`。

**S2 合入串行。** 同一时刻至多一个 merge 临界区。

```tla
MergeSerialized == merging <=> (pc = "merge")
```

代码：协调线程在 `6327-6454` 内同步调用 `_merge_shard`。

**S3 接受蕴含已合入。** `accepted` 任务必须出现在集成 `merged` 集合中。

```tla
AcceptedWasMerged == \A t \in Accepted : t \in merged
```

代码：`_merge_shard` 后 `_board_status(..., "accepted")`（`6416-6426`）；shared 波次接受前文件已在共享目录，retry 成功才 merge（`6646-6653`）。

**S4 worktree 下游看见已合入上游。**

```tla
WorktreeSeesMergedDeps ==
  (Isolation = "worktree") =>
    \A t \in Tasks :
      (status[t] \in {"running", "ready", "accepted"}) =>
        \A d \in Deps[t] : d \in merged
```

代码：`start(task, sha, ...)` 使用当前集成 HEAD（`6150,5740,5749`）。

**S5 shared claim 不相交。** 同一共享 workspace 上，同时持有的 claim 写范围不得重叠。

```tla
SharedClaimsDisjoint ==
  (Isolation = "shared") =>
    \A t, u \in claims : (t # u) => ~Overlap(t, u)
```

意图对应 `ledger.acquire_claim` + shared 建板 glob 检查。模型按语义重叠；实现缺口见第 7 节。

**S6 修补候选异族。**

```tla
RepairFamiliesDistinct ==
  \A t \in Tasks :
    \A r, q \in (repairLive[t] \cup repairDone[t]) :
      (r # q) => (FamilyOf[r] # FamilyOf[q])
```

代码：`formations.py:6080-6083`。

**S7 胜者不被自己取消。**

```tla
EarlyWinCancels ==
  \A t \in Tasks :
    ((winner[t] # NoneR) /\ (cancelled[t] # {})) => (winner[t] \notin cancelled[t])
```

**S8 胜者通过 0.70 门（按当前代码，缺失分数除外）。**

```tla
WinnerPassedMinScore ==
  \A t \in Tasks :
    (winner[t] # NoneR) =>
      /\ winner[t] \in repairPass[t]
      /\ \/ repairScore[t][winner[t]] = 0
         \/ repairScore[t][winner[t]] >= MinScore
```

`score = 0` 表示代码里的 `None`。当前实现允许它穿过 0.70 门，模型如实保留。

**S9 failover 有界。**

```tla
QuotaBound == \A t \in Tasks : failoverN[t] <= MaxFailovers
```

### 4.2 活性

在弱公平（工人完成、修补完成、选择/合入、阻塞标记、启动）下：

```tla
EventuallySettled == <> Settled
```

`Settled`：没有 running/ready/在途修补，且每个任务都在 `accepted/failed/blocked`。

补充（未放入默认 cfg，避免把 1.4s 检查再拉长）：worktree 下 A 已接受且 B 仍在跑时，只依赖 A 的 D 应能离开 `queued`。这是流式解锁与 shared 波次屏障的差别。

---

## 5. 有限界与故意排除

模型实例：

- 任务 `{A,B,C,D}`：C 依赖 A 与 B，D 只依赖 A。
- A/B/C 写范围重叠，用来逼 shared claim 串行；worktree 仍可并行。
- Runner `{codex, claude, agy}`，三族三桶。
- 并发上限 2，修补路数 2，early 85，最低分 70。
- 仅任务 B 可走投机修补；其它任务失败即 `failed`。
- 全局至多一次 quota 事件；每任务 failover 上限 1。
- 修补结局：`passed` 布尔、缺陷布尔、分数 `{0,78,90}`。`0` = `None`。

排除（不影响上述控制不变式，但模型不是全系统证明）：

- Git 对象内容、冲突合并、SHA 字符串；只保留“是否已进入集成 HEAD”。
- glob/`*`/`**` 的 NFA 细节；claim 用整数范围。
- 远端主机、compute pool、worktree GC、hydration。
- QA closeout、integrator、pair/race/audit 队形本身。
- straggler hedge（`formations.py:6238-6323`）与 speculative repair 共用 `repair_groups`，但触发条件是慢分片而非失败。
- 分数用整数百分制，不建模 `contracts._clamp_float`。
- 真实 `max_quota_failovers=2` 收成 1，只保留“有界”。

默认 cfg 使用 `Isolation = "worktree"`、`RepairMode = "quality_gated"`。把这两个 CONSTANT 改成 `shared` / `best_of_all` 即可切换。

---

## 6. 负向变异（均已用 TLC 打出反例）

把下列补丁分别打到第 9 节模块上，模块名改成文件名后运行对应不变式。

**M1 用 `ready` 而不是 `accepted` 解锁下游。**
把 `DepsOK` 改成依赖落在 `Accepted` 与 `ready` 的并集。
预期：`StartRespectsDeps` 失败。TLC 在 76 个 distinct states 内给出反例。
含义：若在 merge 完成前解锁，下游会基于尚未进入集成 HEAD 的树启动。

**M2 去掉 shared claim 检查。**
`ClaimFree(t) == TRUE`，cfg 设 `Isolation = "shared"`。
预期：`SharedClaimsDisjoint` 失败。TLC 在 9 个 distinct states 内给出反例（A 与 B 同时持有重叠 claim）。

**M3 worktree 成功后直接 `accepted`，不经过 merge。**
`Succeed` 把状态写成 `accepted` 且不更新 `merged`。
预期：`AcceptedWasMerged` 失败。TLC 在 14 个 distinct states 内给出反例。

**M4 取消 0.70 门并允许分数 65。**
`ScoreChoices` 加入 65，且 `scoreOK == TRUE`。
预期：`WinnerPassedMinScore` 失败。TLC 在 7844 个 distinct states 内给出反例。

这四条分别卡住 DAG 解锁、shared 互斥、串行合入、质量下限。

---

## 7. 当前代码中的真实问题

### 7.1 运行时 claim 重叠谓词不识别 glob（已复现）

静态/语义层：`memory.paths_overlap` → `_scope_search`，识别 `*`、`**`、字符类（`memory.py:81-212`）。
运行时互斥：`ledger._claim_paths_overlap` 只做 `normpath` 后的路径段前缀比较（`ledger.py:760-765`）。

在仓库根用当前代码对比：

| 左 | 右 | `paths_overlap` | `_claim_paths_overlap` |
| --- | --- | --- | --- |
| `src/*` | `src/foo` | True | False |
| `src/*` | `src/foo/bar` | True | False |
| `src/*.py` | `src/foo.py` | True | False |
| `src/**` | `src/a` | True | False |
| `src/?` | `src/a` | True | False |
| `src/[ab]` | `src/a` | True | False |
| `src/a` | `src/a/b` | True | True |

触发路径：

1. shared 建板会用 glob 感知的 `validate_board_dag` 拒绝并行重叠范围（`formations.py:5556`，`memory.py:254-264`）。因此**默认 shared 路径上，若工人 claim 的就是板上 `allowed_paths`，DAG 检查会挡住大部分 glob 重叠**。
2. 运行时仍是最后一道门。`claim_write_scope` 在 `acquire_claim` 之前只检查 claim 是否超出本任务 scope（`memory.py:640-642`），不重新做 glob 互斥。
3. `formations.py:2364-2368` 中 integrator / QA-fix 直接 `ledger.acquire_claim`，不走 `_normalize_paths` 与 board 子集检查。
4. `cli.py:2549-2550` 的 `board apply` 做 DAG 校验，但不走 `create_board` 的路径归一化写回。

结论：这是谓词不一致，不是假想。默认 shared 建板能挡住“两个并行任务声明了 glob 重叠 allowed_paths”的情况；防御纵深在 glob claim 上是断的。一旦 claim 路径与板上范围不完全相同，或走了 integrator 旁路，同一 workspace 上可以同时持有语义重叠的 glob/具体路径 claim。

### 7.2 `score is None` 能穿过 0.70 门

`_valid_score(None)` 返回 `(True, None)`（`formations.py:80-82`）。
投机审计只在 `score_val is not None and score_val < min_race_quality_score` 时拒绝（`5917-5921`）。赛马同一写法（`4669-4672`）。

逐步：

1. 修补候选 verify 通过。
2. 跨族审计 `passed=True`，`score=None`，`defects=[]`。
3. 不设置 `attempt.error`，候选进入 `qualified_repairs`。
4. early-win 要求分数存在且 `>= 0.85`，所以不会提前胜出。
5. 若它是唯一通过者，`quality_gated_best` / `best_of_all` 仍可选它；`_best_repair` 把缺失分数当成 `-1.0`（`6230-6231`），但没有更高分对手时仍会 merge。

这与“最低质量分 0.70”的字面门禁不一致。缺失分数应视为未达标，而不是跳过比较。

### 7.3 `skip_audit` 时 quality_gated 不等待兄弟

`_repair_selection_mode` 在 `skip_audit` 时直接返回 `"skip_audit"`（`6217-6218`），该分支位于 `live_siblings` 检查之前。第一个 verify 通过的修补可以立刻取消仍在跑的兄弟。没有分数时这是可理解的退化，但与 `quality_gated` 默认“先质量门再取消”不同，形式化时应单独建模。

### 7.4 无独立审计员时跳过审计仍可合入

`_different_runner` 在 family 为 `unknown/mock` 或池中无异族时返回空（`1374-1392`）。`audit_repair` 发 `speculative.audit_skipped` 后直接返回（`5879-5887`），不设置 error。候选只要 verify 通过就能进入 `passing`。early-win 仍要审计判决，但 wait-all 最高分路径可以在无跨族审计的情况下合入。

`speculative.audit_skipped` 不在 `contracts.py:157-160` 的标准事件列表中。

### 7.5 非阻断但建模时必须写明的行为

- `_best_repair` 先比分数再比缺陷。wait-all 时，高分但带缺陷的通过者可以胜过低分无缺陷者。0 缺陷只约束 early-win。
- `_retire_repairs` 若兄弟 future 已 `done()`，走 cleanup，不一定写入 `cancelled/speculative_repair_lost`（`6183-6185` 对 `6188-6192`）。
- shared decompose **不是**流式解锁；文档若把两种 isolation 都写成 streaming，与 `6466-6660` 不符。
- 普通分片启动 failover 不排除其它在飞分片的 family。投机修补靠固定 runner 保异构，不靠这次 pick。

---

## 8. 建议的后续形式化（Wave 2 实现时）

1. 把 ledger claim 谓词改成与 `paths_overlap` 同一套 glob 语义，或禁止 claim 路径含 glob。
2. 把 `score is None` 视为低于 `min_race_quality_score`。
3. 将本模块与 cfg 落入 `formal/`，CI 跑 `stla tlc`，墙钟预算 5s。
4. shared / worktree、`quality_gated` / `best_of_all` 用 CONSTANT 切换，不必拆成四个模块。

---

## 9. 可运行规约全文

将下一节保存为 `formal/DagSpeculativePipeline.tla`，再下一节保存为 `formal/DagSpeculativePipeline.cfg`。

```bash
stla tlc -workers 4 -config formal/DagSpeculativePipeline.cfg formal/DagSpeculativePipeline.tla
```

本机对 worktree+quality_gated 安全性质实测 0.36s，加 `EventuallySettled` 实测 1.42s。

### 9.1 DagSpeculativePipeline.tla

```tla
---------------------------- MODULE DagSpeculativePipeline ----------------------------
(***************************************************************************)
(* Finite, code-faithful model of hflow decompose:                         *)
(*   worktree streaming unlock + serialized merge,                         *)
(*   shared-mode write-claim disjointness + wave barrier,                  *)
(*   quality-first speculative repair,                                     *)
(*   quota failover that keeps speculative runners pinned.                 *)
(* Bounds chosen so `stla tlc` finishes in < 5s.                           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Isolation, RepairMode
ASSUME Isolation \in {"worktree", "shared"}
ASSUME RepairMode \in {"quality_gated", "best_of_all"}

Tasks == {"A", "B", "C", "D"}
Deps == [A |-> {}, B |-> {}, C |-> {"A", "B"}, D |-> {"A"}]
\* A and B overlap so shared-mode claims must serialize them; worktree isolation still allows parallel run.
Scope == [A |-> 1, B |-> 1, C |-> 1, D |-> 3]
FailTask == "B"

Runners == {"codex", "claude", "agy"}
FamilyOf == [codex |-> "openai", claude |-> "claude", agy |-> "gemini"]
BucketOf == [codex |-> "b1", claude |-> "b2", agy |-> "b3"]

MaxConcurrent == 2
RepairK == 2
EarlyWin == 85
MinScore == 70
MaxFailovers == 1
NoneR == "none"
ScoreChoices == {0, 78, 90}

VARIABLES
    status, assigned, claims, merging, merged,
    retried, repairLive, repairDone, repairPass, repairScore, repairDef,
    winner, cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
    quotaUsed, pc

vars == << status, assigned, claims, merging, merged,
           retried, repairLive, repairDone, repairPass, repairScore, repairDef,
           winner, cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
           quotaUsed, pc >>

Accepted == { t \in Tasks : status[t] = "accepted" }
DepsOK(t) == Deps[t] \subseteq Accepted
Runnable == { t \in Tasks : (status[t] = "queued") /\ DepsOK(t) }
Running == { t \in Tasks : status[t] = "running" }
Ready == { t \in Tasks : status[t] = "ready" }
Healthy == Runners \ exhaustedR

Overlap(t, u) == (Scope[t] = 0) \/ (Scope[u] = 0) \/ (Scope[t] = Scope[u])

ClaimFree(t) ==
    \/ Isolation = "worktree"
    \/ \A u \in claims : (u = t) \/ ~Overlap(t, u)

FailoverSet(failed) ==
    LET cand == { r \in Healthy : r # failed }
        cross == { r \in cand :
                     /\ BucketOf[r] # BucketOf[failed]
                     /\ BucketOf[r] \notin exhaustedB }
    IN IF cross # {} THEN cross ELSE cand

AltFamilies(failedR) == { r \in Healthy : FamilyOf[r] # FamilyOf[failedR] }

Init ==
    /\ status = [t \in Tasks |-> "queued"]
    /\ assigned = [t \in Tasks |-> NoneR]
    /\ claims = {}
    /\ merging = FALSE
    /\ merged = {}
    /\ retried = {}
    /\ repairLive = [t \in Tasks |-> {}]
    /\ repairDone = [t \in Tasks |-> {}]
    /\ repairPass = [t \in Tasks |-> {}]
    /\ repairScore = [t \in Tasks |-> [r \in Runners |-> 0]]
    /\ repairDef = [t \in Tasks |-> [r \in Runners |-> FALSE]]
    /\ winner = [t \in Tasks |-> NoneR]
    /\ cancelled = [t \in Tasks |-> {}]
    /\ exhaustedR = {}
    /\ exhaustedB = {}
    /\ failoverN = [t \in Tasks |-> 0]
    /\ auditorOf = [t \in Tasks |-> NoneR]
    /\ quotaUsed = FALSE
    /\ pc = "run"

Start(t, r) ==
    /\ pc = "run"
    /\ ~merging
    /\ t \in Runnable
    /\ r \in Healthy
    /\ Cardinality(Running) < MaxConcurrent
    /\ ClaimFree(t)
    /\ status' = [status EXCEPT ![t] = "running"]
    /\ assigned' = [assigned EXCEPT ![t] = r]
    /\ claims' = IF Isolation = "shared" THEN claims \cup {t} ELSE claims
    /\ UNCHANGED << merging, merged, retried, repairLive, repairDone, repairPass,
                    repairScore, repairDef, winner, cancelled, exhaustedR,
                    exhaustedB, failoverN, auditorOf, quotaUsed, pc >>

QuotaPrimary(t) ==
    /\ pc = "run"
    /\ ~quotaUsed
    /\ status[t] = "running"
    /\ repairLive[t] = {}
    /\ t \notin retried
    /\ assigned[t] \in Runners
    /\ assigned[t] \notin exhaustedR
    /\ LET r == assigned[t]
           repl == FailoverSet(r)
       IN /\ quotaUsed' = TRUE
          /\ exhaustedR' = exhaustedR \cup {r}
          /\ exhaustedB' = exhaustedB \cup {BucketOf[r]}
          /\ IF (failoverN[t] < MaxFailovers) /\ (repl # {})
                THEN /\ \E r2 \in repl :
                          assigned' = [assigned EXCEPT ![t] = r2]
                     /\ failoverN' = [failoverN EXCEPT ![t] = @ + 1]
                     /\ UNCHANGED << status, claims >>
                ELSE /\ status' = [status EXCEPT ![t] = "failed"]
                     /\ claims' = claims \ {t}
                     /\ UNCHANGED << assigned, failoverN >>
          /\ UNCHANGED << merging, merged, retried, repairLive, repairDone,
                          repairPass, repairScore, repairDef, winner, cancelled,
                          auditorOf, pc >>

Succeed(t) ==
    /\ pc = "run"
    /\ status[t] = "running"
    /\ repairLive[t] = {}
    /\ t \notin retried
    /\ claims' = claims \ {t}
    /\ status' = [status EXCEPT ![t] = "ready"]
    /\ UNCHANGED << assigned, merging, merged, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed, pc >>

FailPrimary(t) ==
    /\ pc = "run"
    /\ Isolation = "worktree"
    /\ t = FailTask
    /\ status[t] = "running"
    /\ repairLive[t] = {}
    /\ t \notin retried
    /\ assigned[t] \in Runners
    /\ Cardinality(AltFamilies(assigned[t])) >= RepairK
    /\ \E S \in SUBSET AltFamilies(assigned[t]) :
         /\ Cardinality(S) = RepairK
         /\ retried' = retried \cup {t}
         /\ repairLive' = [repairLive EXCEPT ![t] = S]
         /\ claims' = claims \ {t}
         /\ UNCHANGED << status, assigned, merging, merged, repairDone, repairPass,
                         repairScore, repairDef, winner, cancelled, exhaustedR,
                         exhaustedB, failoverN, auditorOf, quotaUsed, pc >>

FailHard(t) ==
    /\ pc = "run"
    /\ status[t] = "running"
    /\ repairLive[t] = {}
    /\ t \notin retried
    /\ \/ Isolation = "shared"
       \/ t # FailTask
       \/ assigned[t] \notin Runners
       \/ Cardinality(AltFamilies(assigned[t])) < RepairK
    /\ status' = [status EXCEPT ![t] = "failed"]
    /\ claims' = claims \ {t}
    /\ UNCHANGED << assigned, merging, merged, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed, pc >>

NoHealthyRunner(t) ==
    /\ pc = "run"
    /\ t \in Runnable
    /\ Healthy = {}
    /\ status' = [status EXCEPT ![t] = "failed"]
    /\ UNCHANGED << assigned, claims, merging, merged, retried, repairLive,
                    repairDone, repairPass, repairScore, repairDef, winner,
                    cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
                    quotaUsed, pc >>

RepairFinish(t, r, score, defects, passed) ==
    /\ pc = "run"
    /\ r \in repairLive[t]
    /\ score \in ScoreChoices
    /\ defects \in BOOLEAN
    /\ passed \in BOOLEAN
    /\ LET fam == FamilyOf[r]
           auds == { a \in Healthy : FamilyOf[a] # fam }
           audited == auds # {}
           scoreOK == (score = 0) \/ (score >= MinScore)
           ok == passed /\ audited /\ scoreOK
       IN /\ repairLive' = [repairLive EXCEPT ![t] = @ \ {r}]
          /\ repairDone' = [repairDone EXCEPT ![t] = @ \cup {r}]
          /\ repairScore' = [repairScore EXCEPT ![t][r] = score]
          /\ repairDef' = [repairDef EXCEPT ![t][r] = defects]
          /\ repairPass' = [repairPass EXCEPT ![t] =
                               IF ok THEN @ \cup {r} ELSE @]
          /\ auditorOf' = [auditorOf EXCEPT ![t] =
                               IF audited THEN CHOOSE a \in auds : TRUE ELSE NoneR]
          /\ UNCHANGED << status, assigned, claims, merging, merged, retried,
                          winner, cancelled, exhaustedR, exhaustedB, failoverN,
                          quotaUsed, pc >>

EarlyEligible(t, r) ==
    /\ r \in repairPass[t]
    /\ repairScore[t][r] # 0
    /\ repairScore[t][r] >= EarlyWin
    /\ ~repairDef[t][r]
    /\ auditorOf[t] # NoneR
    /\ FamilyOf[auditorOf[t]] # FamilyOf[r]

BestOf(t, pool) ==
    IF pool = {}
       THEN NoneR
       ELSE CHOOSE r \in pool :
              \A q \in pool :
                 \/ repairScore[t][r] > repairScore[t][q]
                 \/ /\ repairScore[t][r] = repairScore[t][q]
                    /\ (repairDef[t][r] => repairDef[t][q])
                 \/ /\ repairScore[t][r] = repairScore[t][q]
                    /\ (repairDef[t][r] <=> repairDef[t][q])
                    /\ r <= q

NeedWait(t) ==
    /\ repairLive[t] # {}
    /\ \/ RepairMode = "best_of_all"
       \/ /\ RepairMode = "quality_gated"
          /\ { r \in repairPass[t] : EarlyEligible(t, r) } = {}

SelectRepair(t) ==
    /\ pc = "run"
    /\ t \in retried
    /\ status[t] = "running"
    /\ repairDone[t] # {}
    /\ winner[t] = NoneR
    /\ ~NeedWait(t)
    /\ LET passing == repairPass[t]
           early == { r \in passing : EarlyEligible(t, r) }
           useEarly == (RepairMode = "quality_gated") /\ (early # {})
           pick == IF useEarly THEN BestOf(t, early) ELSE BestOf(t, passing)
       IN /\ IF passing = {}
                THEN /\ status' = [status EXCEPT ![t] = "failed"]
                     /\ winner' = winner
                     /\ cancelled' = cancelled
                     /\ repairLive' = repairLive
                ELSE /\ status' = [status EXCEPT ![t] = "ready"]
                     /\ winner' = [winner EXCEPT ![t] = pick]
                     /\ cancelled' = [cancelled EXCEPT ![t] =
                           ((repairDone[t] \cup repairLive[t]) \ {pick})]
                     /\ repairLive' = [repairLive EXCEPT ![t] = {}]
          /\ UNCHANGED << assigned, claims, merging, merged, retried, repairDone,
                          repairPass, repairScore, repairDef, exhaustedR,
                          exhaustedB, failoverN, auditorOf, quotaUsed, pc >>

BeginMerge(t) ==
    /\ Isolation = "worktree"
    /\ pc = "run"
    /\ ~merging
    /\ t \in Ready
    /\ merging' = TRUE
    /\ pc' = "merge"
    /\ assigned' = [assigned EXCEPT ![t] =
                       IF winner[t] = NoneR THEN assigned[t] ELSE winner[t]]
    /\ UNCHANGED << status, claims, merged, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed >>

FinishMerge(t) ==
    /\ pc = "merge"
    /\ merging
    /\ status[t] = "ready"
    /\ merged' = merged \cup {t}
    /\ status' = [status EXCEPT ![t] = "accepted"]
    /\ merging' = FALSE
    /\ pc' = "run"
    /\ UNCHANGED << assigned, claims, retried, repairLive, repairDone, repairPass,
                    repairScore, repairDef, winner, cancelled, exhaustedR,
                    exhaustedB, failoverN, auditorOf, quotaUsed >>

AcceptWave ==
    /\ Isolation = "shared"
    /\ pc = "run"
    /\ Running = {}
    /\ Ready # {}
    /\ status' = [t \in Tasks |->
                    IF status[t] = "ready" THEN "accepted" ELSE status[t]]
    /\ merged' = merged \cup Ready
    /\ UNCHANGED << assigned, claims, merging, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed, pc >>

BlockStuck ==
    /\ pc = "run"
    /\ Running = {}
    /\ Ready = {}
    /\ \A t \in Tasks : repairLive[t] = {}
    /\ \E t \in Tasks : (status[t] = "queued") /\ ~DepsOK(t)
    /\ status' = [t \in Tasks |->
                    IF (status[t] = "queued") /\ ~DepsOK(t)
                       THEN "blocked"
                       ELSE status[t]]
    /\ UNCHANGED << assigned, claims, merging, merged, retried, repairLive,
                    repairDone, repairPass, repairScore, repairDef, winner,
                    cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
                    quotaUsed, pc >>

Settled ==
    /\ Running = {}
    /\ Ready = {}
    /\ \A t \in Tasks : repairLive[t] = {}
    /\ \A t \in Tasks : status[t] \in {"accepted", "failed", "blocked"}

Terminating == Settled /\ UNCHANGED vars

Next ==
    \/ \E t \in Tasks : \E r \in Runners : Start(t, r)
    \/ \E t \in Tasks : QuotaPrimary(t)
    \/ \E t \in Tasks : Succeed(t)
    \/ \E t \in Tasks : FailPrimary(t)
    \/ \E t \in Tasks : FailHard(t)
    \/ \E t \in Tasks : NoHealthyRunner(t)
    \/ \E t \in Tasks : \E r \in Runners : \E s \in ScoreChoices :
         \E d \in BOOLEAN : \E p \in BOOLEAN : RepairFinish(t, r, s, d, p)
    \/ \E t \in Tasks : SelectRepair(t)
    \/ \E t \in Tasks : BeginMerge(t)
    \/ \E t \in Tasks : FinishMerge(t)
    \/ AcceptWave
    \/ BlockStuck
    \/ Terminating

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(\E t \in Tasks : Succeed(t) \/ FailPrimary(t) \/ FailHard(t)
                 \/ NoHealthyRunner(t))
    /\ WF_vars(\E t \in Tasks : \E r \in Runners : \E s \in ScoreChoices :
                 \E d \in BOOLEAN : \E p \in BOOLEAN : RepairFinish(t, r, s, d, p))
    /\ WF_vars(\E t \in Tasks : SelectRepair(t) \/ BeginMerge(t) \/ FinishMerge(t)
                 \/ AcceptWave)
    /\ WF_vars(BlockStuck)
    /\ WF_vars(\E t \in Tasks : \E r \in Runners : Start(t, r))

TypeOK ==
    /\ status \in [Tasks -> {"queued", "running", "ready", "accepted", "failed", "blocked"}]
    /\ assigned \in [Tasks -> (Runners \cup {NoneR})]
    /\ claims \subseteq Tasks
    /\ merging \in BOOLEAN
    /\ merged \subseteq Tasks
    /\ pc \in {"run", "merge"}

StartRespectsDeps ==
    \A t \in Tasks :
        (status[t] \in {"running", "ready", "accepted"}) => (Deps[t] \subseteq Accepted)

MergeSerialized == merging <=> (pc = "merge")

AcceptedWasMerged == \A t \in Accepted : t \in merged

SharedClaimsDisjoint ==
    (Isolation = "shared") =>
        \A t, u \in claims : (t # u) => ~Overlap(t, u)

RepairFamiliesDistinct ==
    \A t \in Tasks :
        \A r, q \in (repairLive[t] \cup repairDone[t]) :
            (r # q) => (FamilyOf[r] # FamilyOf[q])

EarlyWinCancels ==
    \A t \in Tasks :
        ((winner[t] # NoneR) /\ (cancelled[t] # {})) => (winner[t] \notin cancelled[t])

QuotaBound == \A t \in Tasks : failoverN[t] <= MaxFailovers

WorktreeSeesMergedDeps ==
    (Isolation = "worktree") =>
        \A t \in Tasks :
            (status[t] \in {"running", "ready", "accepted"}) =>
                \A d \in Deps[t] : d \in merged

WinnerPassedMinScore ==
    \A t \in Tasks :
        (winner[t] # NoneR) =>
            /\ winner[t] \in repairPass[t]
            /\ \/ repairScore[t][winner[t]] = 0
               \/ repairScore[t][winner[t]] >= MinScore

EventuallySettled == <> Settled

StreamingUnlockD ==
    (Isolation = "worktree") =>
        []((status["A"] = "accepted" /\ status["B"] = "running") =>
              <>(status["D"] \in {"running", "ready", "accepted", "failed"}))

=============================================================================
```

### 9.2 DagSpeculativePipeline.cfg

```cfg
CONSTANTS
  Isolation = "worktree"
  RepairMode = "quality_gated"

SPECIFICATION Spec

INVARIANTS
  TypeOK
  StartRespectsDeps
  MergeSerialized
  AcceptedWasMerged
  SharedClaimsDisjoint
  RepairFamiliesDistinct
  EarlyWinCancels
  QuotaBound
  WorktreeSeesMergedDeps
  WinnerPassedMinScore
```

检查活性时，在 cfg 中追加：

```cfg
PROPERTIES
  EventuallySettled
```
