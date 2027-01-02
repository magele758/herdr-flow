# Worktree GC、Watchdog 与 Compute Pool 的有界验证

基线 `25b2ab277e572a03c92bcabd5514c5e63e768efd`；与调研时 `30473418fea44dfd02b17c93d3723329b3e00dd6` 对比，下列六个源码文件无差异。表中源码路径相对 `src/hflow/`。本页是两组可独立提取的模型与 TLC 配置，不是 Python 实现已被证明的声明。

**优先修复的边界**：普通对账跳过 `awaiting_closeout`，但异常 EOF 路径可以取消它；远端命令的真实代码失败可能被启发式规则判为环境错误，或被稍晚到达的取消信号覆盖。下文把可成立的契约和这些能打破更强要求的输入分开，避免把实现没有的保护写入模型。

## 1. WorktreeGcSafety：先区分清理入口

| 代码 | 模型中的判断与副作用 |
| --- | --- |
| `worktree_gc.py:130-172,181-254` | 非阻塞独占锁，取锁后比对 inode；锁忙为 live，能试取为 dead，其它错误可为 unknown。无可用锁结论才看 PID。`Life` 输入是每目录归约后的证据；跨目录 live > unknown > dead > 无记录。仅全无记录才按时间，严格超过 900 秒才 dead，时间无效按 unknown。 |
| `worktree_gc.py:647-666,747-786`；`ledger.py:922-964` | `scan → take → locked → release`。只处理 running/paused；预览不写。对已有安全目录排序取锁，旧版 live PID 可否决；锁内重读状态。成功取消同时释放账本 claim/配额等，清 PID；关闭终端失败仍可取消，不蕴含已无存活进程。 |
| `formations.py:1585-1612,1629-1642,4464-4470`；`worktree_gc.py:1077-1123` | `pipe` 的 OK 直接退出；EOF 可能先于内核释放锁，最多等 0.5 秒，每 0.02 秒重试。超时不强抢。拿锁后只豁免 completed，读取全部终端，取消原因 `coordinator_sigkill`；不做 Git GC。 |
| `worktree_gc.py:559-594,610-634`；`prune.py:892-938,999-1005,1037-1052,1560-1561,1637-1640` | `Victims` 只保留已证实归属的本机 worker；显式 caller 和环境 caller 及其裸 ID 均排除，远程、冲突归属均不选。此处模拟 `_terminal_ids`，不是把它的别名保护假设套在 prune 的 live orphan 扫描上。 |
| `prune.py:98-123,2201-2282,3694-3749,3766-3811,3813-3834` | `Shield` 保护 live/unknown 的 running、paused，及未过期的 awaiting_closeout（默认 14 天，严格大于才过期，坏时间不失效）。保护 summary 与 attempt 路径；live UI PID 另保本 run 的媒体与 scratch。待收尾不保护已遗留的 live worker。 |
| `worktree_gc.py:323-334,346-404,416-438`；`prune.py:3438-3453,3534-3553` | `plan` 先挡主树、路径重叠、非托管、分支不符、锁定、无效登记等，再判断 dirty 和相对 target/base 的 `rev-list --not`。仅明确 `[]` 才安全；`None` 虽在报告中也显示空数组，却不是可删证明。普通 prune 永远不传 discard。 |
| `worktree_gc.py:441-505,927-950,990-1034`；`prune.py:3561-3598,3897-3929` | `remove` 重算 Git 计划；`ref` 删分支前再读 OID、再验历史。普通 `-d`，必要时校验无 checkout 后按 OID `update-ref -d`；只有显式 discard 才 `--force` / `-D`。stop 已取消自己的 run 仍须尊重别人的活动路径。关闭失败的 run 本轮延后 Git 清理。 |
| `prune.py:89-95,599-607,2327-2383,2987-2996,3024-3051,3112-3117,3150-3194,3988-3993`；`ledger.py:2122-2163` | `evidence` 模拟媒体白名单和受保护 JSON；`keep_verdicts=False` 仍不删 verdict JSON。stale 阈值 `max(默认下限, 3 × judge_timeout)`，达到即过期，坏时间按过期；仅 apply 可将 judging 置 failed，不删行，SQL/JSON 任一 delivered 优先。 |

### `formal/WorktreeGcSafety.tla`

```tla
---- MODULE WorktreeGcSafety ----
EXTENDS Naturals
CONSTANT Mutation
VARIABLE s

Busy == {"running", "paused"}
Await == "awaiting_closeout"
Base == [pc |-> "scan", via |-> "reconcile", status |-> "running",
         roots |-> {"dead"}, age |-> 900, apply |-> TRUE,
         owner |-> "free", pipe |-> "none", cancelled |-> FALSE,
         closed |-> {}, gone |-> {}, discard |-> FALSE, path |-> "safe",
         hist |-> "merged", atRemove |-> "none", delivery |-> "judging",
         old |-> FALSE, outcome |-> "judging"]
Evidence == {{}, {"dead"}, {"unknown"}, {"dead", "unknown"},
             {"dead", "live"}, {"unknown", "live"}, {"live"}}
Runs == Busy \cup {Await, "completed"}
History == {"merged", "unique", "unknown", "dirty"}
ScanCases == {[Base EXCEPT !.roots = r, !.status = t, !.age = a, !.apply = b]
              : r \in Evidence, t \in Runs, a \in {900,901}, b \in BOOLEAN}
PipeCases == {[Base EXCEPT !.pc = "pipe", !.via = "watch", !.pipe = p,
                          !.owner = "coord", !.status = t]
              : p \in {"OK", "EOF"}, t \in Runs}
GitBase == [Base EXCEPT !.pc = "plan", !.via = "prune", !.status = "completed"]
GitCases == {[GitBase EXCEPT !.hist = h, !.path = p, !.apply = b,
                             !.via = IF d THEN "stop" ELSE "prune", !.discard = d,
                             !.status = IF d THEN "cancelled" ELSE "completed"]
              : h \in History, p \in {"safe", "overlap", "invalid", "closeFailed"},
                b \in BOOLEAN, d \in BOOLEAN}
            \cup {[GitBase EXCEPT !.status = t, !.roots = r, !.old = o]
                   : t \in Runs, r \in Evidence, o \in BOOLEAN}
PayloadCases == {[GitBase EXCEPT !.pc = "evidence", !.delivery = d, !.outcome = d,
                                 !.old = o, !.apply = b, !.status = t, !.roots = {"live"}]
                 : d \in {"judging", "delivered", "pending"}, o \in BOOLEAN,
                   b \in BOOLEAN, t \in Runs}
Init == s \in ScanCases \cup PipeCases \cup GitCases \cup PayloadCases
Life(q) == CASE "live" \in q.roots -> "live"
             [] "unknown" \in q.roots -> "unknown"
             [] "dead" \in q.roots \/ q.age > 900 -> "dead"
             [] OTHER -> "unknown"
Shield(q) == (q.status \in Busy /\ Life(q) # "dead") \/ (q.status = Await /\ ~q.old)
Done(q) == [q EXCEPT !.pc = "done"]
Victims == {"worker", "caller", "remote", "foreign"} \
           (IF Mutation = "caller" THEN {"remote", "foreign"}
            ELSE {"caller", "remote", "foreign"})

Scan(q) == IF q.apply /\ q.status \in Busy /\
              (Life(q) = "dead" \/ (Mutation = "guess" /\ Life(q) = "unknown"))
           THEN {[q EXCEPT !.pc = "take"]} ELSE {Done(q)}
Take(q) == {[q EXCEPT !.pc = "locked", !.owner = "gc"],
            [q EXCEPT !.pc = "locked", !.owner = "gc", !.status = Await],
            [q EXCEPT !.pc = "done", !.owner = "coord"]}
Pipe(q) == IF q.pipe = "OK" THEN {Done(q)}
           ELSE {[q EXCEPT !.pc = "wait"], [q EXCEPT !.pc = "done"]}
WaitLock(q) == {[q EXCEPT !.owner = "free", !.pc = "tryWatch"]}
               \cup (IF Mutation = "steal" THEN {[q EXCEPT !.pc = "locked"]} ELSE {})
Cancel(q) == LET eligible == IF q.via = "watch" THEN q.status # "completed"
                             ELSE q.status \in Busy \/ Mutation = "staleStatus"
             IN IF eligible THEN
                  {[q EXCEPT !.pc = "release", !.cancelled = TRUE, !.closed = v]
                    : v \in {Victims, {}}}
                ELSE {[q EXCEPT !.pc = "release"]}

Plan(q) == IF q.apply /\ q.path = "safe" /\ (~Shield(q) \/ Mutation = "active")
              /\ (q.discard \/ q.hist = "merged")
           THEN {[q EXCEPT !.pc = "remove", !.hist = h] : h \in History}
           ELSE {Done(q)}
Remove(q) == IF q.discard \/ q.hist = "merged" \/ Mutation = "noReplan"
             THEN {[q EXCEPT !.pc = "ref", !.gone = {"tree"}, !.atRemove = q.hist,
                             !.hist = h] : h \in {q.hist, "unique", "unknown"}}
             ELSE {Done(q)}
DropRef(q) == IF q.discard \/ q.hist = "merged" \/ Mutation = "noRefCheck"
              THEN [q EXCEPT !.pc = "done", !.gone = @ \cup {"branch"}]
              ELSE Done(q)
Prune(q) == LET media == IF Shield(q) THEN {} ELSE {"video"}
                extra == IF Mutation = "purge" THEN {"verdict", "delivery"} ELSE {}
            IN IF ~q.apply THEN Done(q) ELSE
               [q EXCEPT !.pc = "done", !.gone = media \cup extra,
                         !.outcome = IF q.old /\ q.delivery = "judging"
                                     THEN "failed" ELSE q.delivery]
Step(q) == CASE q.pc = "scan" -> Scan(q)
             [] q.pc = "take" -> Take(q)
             [] q.pc = "pipe" -> Pipe(q)
             [] q.pc = "wait" -> WaitLock(q)
             [] q.pc = "tryWatch" -> {[q EXCEPT !.pc = "locked", !.owner = "watch"]}
             [] q.pc = "locked" -> Cancel(q)
             [] q.pc = "release" -> IF Mutation = "leak" THEN {q}
                                    ELSE {[q EXCEPT !.pc = "done", !.owner = "free"]}
             [] q.pc = "plan" -> Plan(q)
             [] q.pc = "remove" -> Remove(q)
             [] q.pc = "ref" -> {DropRef(q)}
             [] q.pc = "evidence" -> {Prune(q)}
             [] OTHER -> {q}
Next == s' \in Step(s)
Spec == Init /\ [][Next]_s /\ WF_s(Next)
LockSafe == (s.pc \in {"locked", "release"}) =>
            s.owner = (IF s.via = "watch" THEN "watch" ELSE "gc")
CancelSafe == s.cancelled =>
    IF s.via = "watch" THEN s.pipe = "EOF" /\ s.status # "completed"
    ELSE s.status \in Busy /\ Life(s) = "dead" /\ s.apply
CallerSafe == s.closed \subseteq {"worker"}
Protected == (Shield(s) \/ s.path # "safe") => s.gone = {}
Preserve == /\ ("tree" \in s.gone => (s.discard \/ s.atRemove = "merged"))
            /\ ("branch" \in s.gone => (s.discard \/ s.hist = "merged"))
            /\ (s.discard => s.via = "stop")
KeepEvidence == /\ s.gone \cap {"verdict", "delivery"} = {}
                /\ (s.outcome # s.delivery =>
                    s.apply /\ s.old /\ s.delivery = "judging" /\ s.outcome = "failed")
Preview == ~s.apply => (~s.cancelled /\ s.closed = {} /\ s.gone = {} /\ s.delivery = s.outcome)
Released == <>(s.pc = "done" /\ s.owner \notin {"gc", "watch"})
Reconciled == (s.pc = "locked" /\ s.status \in Busy) ~> s.cancelled
AwaitSurvivesEOF == s.status = Await => ~s.cancelled
====
```

### `formal/WorktreeGcSafety.cfg`

```cfg
CONSTANT Mutation = "none"
SPECIFICATION Spec
INVARIANTS LockSafe CancelSafe CallerSafe Protected Preserve KeepEvidence Preview
PROPERTIES Released Reconciled
```

**界与活性**：一次调用、一个 run、至多两份目录证据、一个可复活的协调者、一个受托管 checkout 和一条同源 SQL/JSON delivery。`status` 保留锁内看到的值，`cancelled` 记录写入而非覆盖前态。`take` 分支分别表示取锁、状态已变、他人抢先；`pipe` 的 EOF 可直接超时退出，也可等到锁释放。`WF_s(Next)` 只要求持续可执行的阶段推进；假设已获锁后账本可写、关闭调用会返回。`Released` 不要求别人的协调锁也释放，`Reconciled` 不保证没有后续扫描时所有死 run 都会被发现。

四组初态分别检查对账、watchdog、Git、证据，不取无关笛卡尔积。历史可在计划后、移除后独立变化；`atRemove` 防止拿后来变化的历史反推先前删除是否安全。保护范围是规划快照，不模拟实际 Git 对象、目录替换、无锁平台、UI 锁遍历或并发 SQLite 事务。`old` 在 Git 组指待收尾超龄，在证据组为归约后的过期标记；媒体和 delivery 是两条独立权限路径，活动 run 也不能阻止 stale judging 改状态。

## 2. ComputePoolLease：租约、故障域和序列返回

| 代码 | 模型中的判断与副作用 |
| --- | --- |
| `compute_pool.py:1116-1126,1206-1218,1260-1281,1314-1353,1397-1445` | `Reserve` 按空闲槽优先 warm，再按索引；`_active` 与 `(host,slot)` 文件锁决定所有权，`_warm` 的 slug 不是锁名。`busy` 等待或换槽，普通锁错误跳过。跨进程互斥要求同一锁目录、同一规范化 alias 且文件系统支持 flock；无 fcntl 或 ENOSYS/EOPNOTSUPP 时退化为实例内保护。 |
| `compute_pool.py:1447-1486,1613-1672,1825-1839,1963-1981` | `Finish` 在同实例 RLock 内释放并更新熔断状态。CLOSED = 未 tripped；OPEN = 截止时间在未来；HALF_OPEN = 已 tripped 但冷却已到。后者为派生状态，不是独占探针。环境错重置冷却，过期后整次成功才恢复，旧租约成功不能提前关掉 OPEN。同步成功才增加 warm。 |
| `compute_pool.py:89-118,799-804,851-871,1686-1708,1748-1762` | `Classify` 从完成标记、退出码、失败目标与环境文本归约。supervisor 超时优先；远程缺完成标记、SSH/同步错误、126/127、无目标且匹配环境特征的非零码归 infra。普通非零（包括有 target 且含环境字样的退出 1）是 `verify_fail`。 |
| `compute_pool.py:1849-1903,1917-1992` | `Run` 在同一 lease 同一 cwd 内依次执行，首次非 ok 就 break；仅 `remote_env_error` 换机并清空 attempt 前缀，下一台从头同步/执行，不接上一步。既有 lease 允许在别的任务开路后完成。 |
| `resources.py:1746-1827,3205-3230,3486-3548,3574-3609` | 单条可命中通过的同 scope 缓存，key 包含 clean tree、命令、环境、仓库子路径；混合本地远端不写，回退本地重新检查树。模型单条固定满足可缓存前提，作为读写的正对照。 |
| `resources.py:3612-3680,3711-3754,3764-3793,3805-3849,3851-3885` | 原始列表长度决定单条委派，之后才过滤空白。多条不读写单步缓存；`save_verify_result` 是结果留痕。原生 pool 禁止自行回退，外层在非历史提交且允许时整组本地重跑。远端结果先处理取消和环境错误，再 zip 转换、写日志，首个非 passed 即截断。无 sequence API 的自定义 pool 显式 `use_cache=False`，仅偏好首台，不能证明同槽。 |

### `formal/ComputePoolLease.tla`

```tla
---- MODULE ComputePoolLease ----
EXTENDS Naturals, Sequences
CONSTANT Mutation
VARIABLE s

Jobs == {1,2}
Slots == {1,2}
Code == "verify_fail"
Infra == "remote_env_error"
Hard == {Code, "timeout", "aborted"}
Raw == {"pass", "exit1", "targetEnv", "timeout", "aborted", "ssh", "disk"}
Classify(x) == CASE x = "timeout" -> "timeout"
                 [] x \in {"ssh", "disk", "target127", "quotedDisk"} -> Infra
                 [] x = "exit1" /\ Mutation = "mislabel" -> Infra
                 [] x \in {"exit1", "targetEnv"} -> Code
                 [] OTHER -> x
After(b,d) == IF d = Infra THEN "OPEN"
              ELSE IF b = "HALF_OPEN" /\ d = "pass" THEN "CLOSED" ELSE b
Base == [pc |-> "pool", lease |-> [j \in Jobs |-> 0], warm |-> {2},
         breaker |-> "CLOSED", before |-> "CLOSED", event |-> "init",
         n |-> 2, host |-> 1, built |-> 0, trace |-> <<>>, first |-> "",
         answer |-> "", cache |-> "untouched", fallback |-> TRUE]
Init == s \in {Base} \cup
    {[Base EXCEPT !.pc = "dispatch", !.n = k, !.fallback = f]
      : k \in {1,2,3}, f \in BOOLEAN}
Free(q) == Slots \ {q.lease[j] : j \in Jobs}
Choices(q) == LET free == IF Mutation = "double" THEN Slots ELSE Free(q)
                  warm == q.warm \cap free
              IN IF warm # {} THEN warm ELSE free
Reserve(q) == IF q.breaker = "OPEN" /\ Mutation # "ignoreOpen" THEN {}
              ELSE {[q EXCEPT !.lease[j] = k, !.event = "grant", !.before = q.breaker]
                    : j \in {i \in Jobs : q.lease[i] = 0}, k \in Choices(q)}
Finish(q) == {[q EXCEPT !.lease[j] = 0, !.before = q.breaker, !.event = d,
                       !.warm = IF d = Infra THEN q.warm ELSE q.warm \cup {q.lease[j]},
                       !.breaker = IF d = Code /\ Mutation = "tripCode" THEN "OPEN"
                                   ELSE After(q.breaker,d)]
              : j \in {i \in Jobs : q.lease[i] # 0}, d \in Hard \cup {Infra,"pass"}}
Pool(q) == Reserve(q) \cup Finish(q) \cup
           (IF q.breaker = "OPEN" THEN
             {[q EXCEPT !.before = "OPEN", !.breaker = "HALF_OPEN", !.event = "tick"]}
            ELSE {})
Dispatch(q) == {[q EXCEPT !.pc = "run", !.cache = IF q.n = 1 THEN "miss" ELSE "untouched"]}
               \cup (IF q.n = 1 \/ Mutation = "cacheRead" THEN
                       {[q EXCEPT !.pc = "done", !.cache = "hit", !.answer = "pass"]}
                    ELSE {})
Inputs(q) == IF q.host = 3 THEN {"pass", "exit1", "timeout", "aborted"}
             ELSE Raw \cup (IF Mutation = "ambiguous" THEN {"target127", "quotedDisk"} ELSE {})
RunOne(q,x) ==
    LET d == Classify(x)
        t == Append(q.trace,d)
        stop == d # "pass" /\ ~(Mutation = "continue" /\ d = Code)
        more == ~stop /\ Len(t) < q.n
    IN [q EXCEPT !.pc = IF more THEN "run" ELSE "finish", !.event = x,
                 !.trace = t, !.built = IF d = "pass" THEN q.host ELSE q.built,
                 !.first = IF q.first = "" /\ d \in Hard THEN d ELSE q.first,
                 !.cache = IF d = "pass" /\ Mutation = "cacheWrite" THEN "stored" ELSE q.cache]
Retry(q) == [q EXCEPT !.pc = "run", !.host = @ + 1, !.built = 0,
                      !.trace = IF Mutation = "resume" /\ Len(q.trace) > 1
                                THEN <<"pass">> ELSE <<>>]
Report(q,d) == [q EXCEPT !.pc = "done", !.answer = d,
                         !.cache = IF q.n = 1 /\ d = "pass" THEN "stored" ELSE q.cache]
Complete(q) ==
    LET d == q.trace[Len(q.trace)]
        normal == IF d = Infra /\ (q.host = 1 \/ (q.host = 2 /\ q.fallback))
                  THEN {Retry(q)} ELSE {Report(q,d)}
    IN normal \cup (IF Mutation = "lateAbort" /\ q.host # 3 /\ d = Code /\ q.n > 1
                    THEN {Report(q,"aborted")} ELSE {})
Step(q) == CASE q.pc = "pool" -> Pool(q)
             [] q.pc = "dispatch" -> Dispatch(q)
             [] q.pc = "run" -> {RunOne(q,x) : x \in Inputs(q)}
             [] q.pc = "finish" -> Complete(q)
             [] OTHER -> {q}
Next == s' \in Step(s)
Spec == Init /\ [][Next]_s /\ WF_s(Next)
Mutex == s.lease[1] = 0 \/ s.lease[1] # s.lease[2]
Breaker == (s.pc = "pool") =>
    CASE s.event = "grant" -> s.before # "OPEN" /\ s.breaker = s.before
      [] s.event = "tick" -> s.before = "OPEN" /\ s.breaker = "HALF_OPEN"
      [] s.event = Infra -> s.breaker = "OPEN"
      [] s.event = "pass" /\ s.before = "HALF_OPEN" -> s.breaker = "CLOSED"
      [] OTHER -> s.breaker = s.before
NoMislabel == (s.pc \in {"finish", "run"} /\ Len(s.trace) > 0 /\
               s.event \in {"exit1", "targetEnv", "target127", "quotedDisk"}) =>
               s.trace[Len(s.trace)] = Code
Prefix == /\ Len(s.trace) <= s.n
          /\ \A i \in 1..Len(s.trace) : i < Len(s.trace) => s.trace[i] = "pass"
          /\ ((s.pc = "run" /\ Len(s.trace) > 0) => s.built = s.host)
FailStop == s.first # "" =>
            (s.pc = "finish" \/ (s.pc = "done" /\ s.answer = s.first))
FullPass == (s.answer = "pass" /\ s.cache # "hit") =>
            (Len(s.trace) = s.n /\ \A i \in 1..s.n : s.trace[i] = "pass")
CacheIsolation == /\ (s.n > 1 => s.cache = "untouched")
                  /\ (s.cache = "stored" => s.answer = "pass")
Settled == (s.pc # "pool") ~> (s.pc = "done")
====
```

### `formal/ComputePoolLease.cfg`

```cfg
CONSTANT Mutation = "none"
SPECIFICATION Spec
INVARIANTS Mutex Breaker NoMislabel Prefix FailStop FullPass CacheIsolation
PROPERTY Settled
```

**验证界**：`pool` 投影为同主机同仓库、两个竞争者、两个槽（0 表示未持有，1/2 对应真实索引 0/1），允许重复占用释放、开路时旧任务完成、冷却到期后多槽试探。`before` 保存事件前断路器，检查的是“不在 OPEN **新发**租约”，不是“OPEN 必须没有运行者”。同温度的候选允许任意顺序；`Infra` 在这个投影代表同步失败，执行期基础设施失败后的 warm 留存不用于授权。冷却只分未到/已到，不承诺最终恢复或排队无饥饿。

`dispatch` 投影为一次请求，1 条作缓存对照，2/3 条检查首步和中步失败。`host` 为两个依次可选的远端与可选本地（3）；`fallback=FALSE` 代表禁回退或历史提交。`trace` 只含当前 attempt，`first` 跨重试记住不可重试的第一项失败。`built` 是前序产物所在执行环境；同一次 attempt 内 slot 固定，换机重置，不能跳过前置步骤。`WF_s(Next)` 加上有限尝试、每步能返回才有 `Settled`。两个投影不证明跨主机调度公平、远端残留进程、日志 I/O 和实际缓存键碰撞；模型的 `pass` 指成功完成命令，非日志持久化成功。`NoMislabel` 在默认域检查有完成标记的确定代码错误；不能把正则判别当成知道失败根因的预言机。

## 3. 负向对照与实现缺口

每次仅替换一个 cfg 的 `Mutation = "none"` 字符串。以下是模型变异，不需改 Python。应观察到指定性质失败，而非解析错误、死锁或超时。

| 模块 | Mutation → 应失败的性质 | 最小判别条件 |
| --- | --- | --- |
| GC | `guess` → `CancelSafe`；`staleStatus` → `CancelSafe` | 没有记录且等于宽限期；或取锁前变为 awaiting_closeout。 |
| GC | `steal` → `LockSafe`；`leak` → `Released` | EOF 时协调者仍持锁；或释放阶段永久停顿。 |
| GC | `active` → `Protected`；`noReplan` → `Preserve`；`noRefCheck` → `Preserve` | 新鲜待收尾或活跃路径；计划后出现脏改动；移除 checkout 后分支新增独有提交。 |
| GC | `caller` → `CallerSafe`；`purge` → `KeepEvidence` | 将调用终端列入关闭集合；把 verdict 与 delivery 当成普通媒体。 |
| Compute | `double` → `Mutex`；`ignoreOpen` / `tripCode` → `Breaker` | 重发同一 warm slot；冷却中放行；普通代码失败开路。 |
| Compute | `mislabel` → `NoMislabel`；`continue` → `FailStop` | 退出 1 被当成环境故障；首步失败后仍执行第二步。 |
| Compute | `resume` → `Prefix`；`cacheRead` / `cacheWrite` → `CacheIsolation` | 第二步环境故障后在空工作区接着跑；用单步通过跳过构建或缓存局部通过。 |

### 不改实现就存在的反例

以下是源码分支可推出的输入和时序，不是现场事故统计。与人为删 guard 的变异分开运行。

1. **手动收尾结果可能被 watchdog 覆盖。** `formations.py:4464-4470,1629-1632,1585-1599`：成功写入 awaiting_closeout 后、写 OK 前退出 → EOF → `worktree_gc.py:1112-1119` 只跳过 completed → `ledger.py:926-939` 接受取消。用原始 GC cfg 加 `INVARIANT AwaitSurvivesEOF` 可得反例。建议异常 EOF 只接管尚未落终态的 run，并保留显式 stop 的权限。
2. **prune 的活动快照可能失效。** `prune.py:3802-3811,3897-3929` 先计划，后关闭 orphan、对账，再仅以 `failed_terminal_runs` 过滤 Git 计划。若新协调者在此间取得锁，`worktree_gc.py:761-767` 跳过取消，却没有把该 run 加入失败集。`prune.py:3561-3578` 只传可删计划，`worktree_gc.py:465-470` 只能从这些计划恢复 `active_path`，没有重读账本。于是仍干净、已合并的重新活跃 checkout 可能被移除。不是独有提交丢失的证明。建议像 `prune.py:3933-3976` 的 finished terminal 一样重查所有权，并让锁覆盖最终决定。另一个可直接构造的差异是 `HC_TERMINAL_ID=local/t7` 与本地 `id=t7`：`prune.py:892-911` 仅比较原串，满足 hf- 和非活跃归属时仍可选中；`worktree_gc.py:569-594` 会排除裸 ID。
3. **真实代码错误会触发重试。** `Mutation = "ambiguous"` 只扩展输入，不改变分类：远端有完成标记、能提取失败目标但退出 127（`target127`），或断言输出引用 `no space left on device`、退出 1 且无可识别目标（`quotedDisk`）。`compute_pool.py:1690-1704` 均可归为环境错，`1969-1985` 可开路并由另一台的成功掩盖；`NoMislabel` 报错。建议区分 supervisor 启动/传输故障与正常完成的测试结果，强测试证据优先于文本猜测。
4. **晚到取消覆盖已观察失败。** `Mutation = "lateAbort"` 允许原生时序：第一步已返回 verify_fail → `compute_pool.py:1960-1969` 在 finally 看到 stop 并追加 aborted → `resources.py:3805-3818` 仅返回 aborted，甚至可能标为第二步。`FailStop` 报错。建议保留最早非通过项，取消作为附加状态。另须区分“停止返回”与“停止执行”：远程结果先整组返回（`resources.py:3778-3779`），之后才写逐项日志（`3834-3849`）；首项日志失败能阻止发布后项，不能撤销已执行的后项。

**不是缺陷的例外**：过期 awaiting_closeout 失去普通 prune 豁免是显式策略，未合并保护仍有效。HALF_OPEN 多探针是当前行为，不应虚构“全主机只能有一个试探请求”的不变式。`failed_terminal_runs` 是本轮延后 Git 清理的集合，不是原子回滚账本取消的协议。

## 4. 复核方式

按上方四个文件名分别保存对应围栏正文，在存放模块和同名配置的目录执行。每次一个 worker，使用 TLC 穷举，不用模拟或关闭死锁检查；终态显式自环，负例不生成反例模块。

```sh
stla tlc -workers 1 -noGenerateSpecTE WorktreeGcSafety.tla
stla tlc -workers 1 -noGenerateSpecTE ComputePoolLease.tla
```

目标为每个默认配置墙钟小于 5 秒；分别检查退出码、完成消息、distinct states 与耗时。现有 Python 对照入口（不是本次执行清单）：`tests/test_worktree_gc.py:562,579`、`tests/test_prune.py:2460,2810`、`tests/test_compute_pool.py:280,378,831,1057`、`tests/test_resources.py:2658,2765`。这些用例可在后续落地时检查模型与实现是否漂移。
