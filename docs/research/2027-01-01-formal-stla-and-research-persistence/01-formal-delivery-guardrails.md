# Delivery Engine 与 Release Judge 的 TLA+ 设计

源码锚点为 `30473418fea44dfd02b17c93d3723329b3e00dd6`。两个完整代码块分别对应 `formal/DeliveryGuardrails.tla` 与 `formal/DeliveryGuardrails.cfg`，按本分片的写入范围内嵌在此文档中。

## `formal/DeliveryGuardrails.tla`

~~~tla
---- MODULE DeliveryGuardrails ----
EXTENDS Naturals, Sequences
CONSTANT Mutation

Grace == 2
Deadline == 3
GoodQA == {"pass", "skip_newer"}
QaCases == GoodQA \cup
    {"disabled", "missing_identity", "dirty", "wrong_base", "failed_read",
     "missing_gate", "failed_verify", "wrong_verdict_key", "newer_negative",
     "same_author", "failed_diff", "drift"}

Blank ==
    [phase |-> "pending", status |-> "pending", route |-> "none",
     qa |-> "none", guard |-> "clear", votes |-> <<>>, backup |-> <<>>,
     decision |-> "none", target |-> "none", outcome |-> "none", age |-> 0,
     expect |-> 0, needMerge |-> FALSE, tried |-> FALSE, auto |-> FALSE,
     obs |-> <<"open", "clean", "exact", 0, "pass">>,
     sql |-> "pending", json |-> "pending", live |-> FALSE]

Return(status, outcome) ==
    [Blank EXCEPT !.phase = "returned", !.status = status, !.outcome = outcome]

JudgeProfiles ==
    {<<<<>>, <<>>>>,
     <<<<"highA">>, <<>>>>,
     <<<<"lowA">>, <<>>>>,
     <<<<"abortA">>, <<>>>>,
     <<<<"fixA">>, <<>>>>,
     <<<<"repairA">>, <<>>>>,
     <<<<"askA">>, <<>>>>,
     <<<<"error">>, <<"error", "highB">>>>,
     <<<<"error">>, <<"error", "error">>>>,
     <<<<"highA", "highB">>, <<>>>>,
     <<<<"highA", "alsoA">>, <<>>>>,
     <<<<"highA", "lowB">>, <<>>>>,
     <<<<"highA", "fixA">>, <<>>>>,
     <<<<"highA", "mixedB">>, <<>>>>,
     <<<<"highA", "abortA">>, <<>>>>,
     <<<<"highA", "error">>, <<"error", "highB">>>>,
     <<<<"error", "highB">>, <<"highA">>>>,
     <<<<"highA", "error">>, <<"alsoA">>>>,
     <<<<"abortA", "error">>, <<"error", "error">>>>}

Guards ==
    {"clear", "required_missing", "required_failed", "safety_failed",
     "dirty_unrelated", "safe_selective", "forbidden_diff",
     "forbidden_command", "destructive"}

JudgeStarts ==
    {[Blank EXCEPT !.phase = "judging", !.status = "judging",
                   !.votes = p[1], !.backup = p[2], !.guard = g]
       : p \in JudgeProfiles, g \in Guards}
    \cup {[Blank EXCEPT !.phase = "judging", !.status = "judging",
                        !.guard = "preflight_failed"]}

OrphanRows ==
    {<<"judging", "judging", FALSE, 0>>,
     <<"judging", "pending", FALSE, 0>>,
     <<"pending", "judging", FALSE, 0>>,
     <<"judging", "delivered", FALSE, 2>>,
     <<"delivered", "judging", FALSE, 2>>,
     <<"judging", "judging", FALSE, 2>>,
     <<"judging", "judging", TRUE, 2>>}

Entry ==
    {Return("pending", "plan"), Return("delivered", "resume_shortcut"),
     [Blank EXCEPT !.phase = "preview_delivered", !.status = "delivered"]}
    \cup {[Blank EXCEPT !.phase = "judged", !.route = r, !.decision = "ship"]
              : r \in {"approved", "resume"}}
    \cup {[Blank EXCEPT !.phase = "qa_probe", !.qa = p] : p \in QaCases}
    \cup {[Blank EXCEPT !.phase = "orphan_judge", !.status = "judging",
                        !.sql = r[1], !.json = r[2], !.live = r[3], !.age = r[4]]
              : r \in OrphanRows}

Vote(v) ==
    CASE v \in {"highA", "highB", "alsoA", "lowA", "lowB", "mixedB"} -> "ship"
      [] v = "abortA" -> "abort"
      [] v \in {"fixA", "repairA"} -> "fix"
      [] OTHER -> "ask_human"

Complete(q) ==
    /\ Len(q.votes) > 0
    /\ \A i \in 1..Len(q.votes) : q.votes[i] # "error"

BaseDecision(q) ==
    IF ~Complete(q) THEN "ask_human"
    ELSE IF Len(q.votes) = 1 THEN Vote(q.votes[1])
    ELSE IF \E i \in 1..Len(q.votes) : Vote(q.votes[i]) = "abort" THEN "abort"
    ELSE IF \A i \in 1..Len(q.votes) : Vote(q.votes[i]) = "ship" THEN "ship"
    ELSE "ask_human"

WithinFloor(q) ==
    \A i \in 1..Len(q.votes) : q.votes[i] \notin {"lowA", "lowB"}

MayShip(q) ==
    /\ BaseDecision(q) = "ship"
    /\ WithinFloor(q)
    /\ q.guard \notin {"required_failed", "safety_failed", "dirty_unrelated",
                       "forbidden_diff", "forbidden_command", "destructive"}
    /\ "mixedB" \notin {q.votes[i] : i \in 1..Len(q.votes)}

MustAbort(q) == BaseDecision(q) = "abort" \/ q.guard = "destructive"

Guarded(q) ==
    IF MustAbort(q) THEN "abort"
    ELSE IF q.guard = "forbidden_command" THEN "ask_human"
    ELSE IF BaseDecision(q) = "ship"
         THEN IF MayShip(q) THEN "ship" ELSE "ask_human"
    ELSE IF BaseDecision(q) = "fix" /\ q.guard = "required_failed"
                /\ q.votes[1] # "repairA" THEN "ask_human"
    ELSE BaseDecision(q)


MissingSlot(q) == {i \in 1..Len(q.votes) : q.votes[i] = "error"}

JudgeStep(q) ==
    IF q.guard = "preflight_failed"
    THEN {[q EXCEPT !.phase = "judged", !.route = "fresh", !.decision = "ask_human"]}
    ELSE IF MissingSlot(q) # {} /\ Len(q.backup) > 0
    THEN LET i == IF 1 \in MissingSlot(q) THEN 1 ELSE 2
         IN {[q EXCEPT !.votes[i] = q.backup[1], !.backup = Tail(q.backup)]}
    ELSE {[q EXCEPT !.phase = "judged", !.route = "fresh",
                    !.decision =
                        IF Mutation = "primary_only" /\ Len(q.votes) > 0
                        THEN Vote(q.votes[1]) ELSE Guarded(q)]}

ReuseOK(q) ==
    q.qa \in GoodQA \/ (Mutation = "no_recheck" /\ q.qa = "drift")

QaStep(q) ==
    IF ReuseOK(q)
    THEN {[q EXCEPT !.phase = "judged", !.route = "qa",
                    !.guard = g,
                    !.decision = IF g = "clear" THEN "ship"
                                 ELSE IF g = "destructive" THEN "abort"
                                 ELSE "ask_human"]
             : g \in {"clear", "forbidden_diff", "forbidden_command", "destructive"}}
    ELSE JudgeStarts

ReapStep(q) ==
    IF "delivered" \in {q.sql, q.json} THEN {Return("delivered", "reap_skip")}
    ELSE IF "judging" \notin {q.sql, q.json} THEN {Return(q.status, "reap_skip")}
    ELSE IF q.age < Grace THEN {[q EXCEPT !.age = @ + 1]}
    ELSE IF Mutation = "disable_reap" THEN {}
    ELSE {Return("failed", "reaped")}
         \cup (IF q.live THEN
                   {[Blank EXCEPT !.phase = "late_judge", !.status = "failed",
                                  !.sql = "failed", !.json = "failed"]}
               ELSE {})


TargetStarts ==
    {[Blank EXCEPT !.phase = "closing_out", !.status = "closing_out", !.target = t]
       : t \in {"local_commit", "local_merge", "push_branch", "open_pr", "pr_auto_merge"}}
    \cup {[Blank EXCEPT !.phase = "shipping", !.status = "shipping",
                        !.target = "custom_ship"],
          Return("needs_human", "missing_custom_ship_config")}

EnterTarget(q) ==
    CASE q.decision = "ship" -> TargetStarts
      [] q.decision = "abort" -> {Return("aborted", "judge")}
      [] q.decision = "fix" -> {Return("needs_fix", "judge")}
      [] OTHER -> {Return("needs_human", "judge")}

AfterTarget(q) ==
    IF q.target = "pr_auto_merge"
    THEN {[q EXCEPT !.phase = "ci", !.status = "pr_waiting",
                    !.expect = c, !.needMerge = n] : c \in {0, 2}, n \in BOOLEAN}
    ELSE {Return("delivered", "target_only"),
          [q EXCEPT !.phase = "shipping", !.status = "shipping"]}

Observations ==
    {<<"merged", "clean", "exact", 2, "pass">>,
     <<"merged", "clean", "other", 2, "pass">>,
     <<"merged", "clean", "missing", 0, "pass">>,
     <<"closed", "clean", "exact", 2, "pass">>,
     <<"view_error", "unknown", "missing", 0, "pending">>,
     <<"open", "clean", "other", 2, "pass">>,
     <<"open", "clean", "exact", 0, "pass">>,
     <<"open", "clean", "missing", 1, "pass">>,
     <<"open", "clean", "exact", 2, "pass">>,
     <<"open", "blocked", "exact", 0, "pass">>,
     <<"open", "blocked", "exact", 1, "pending">>,
     <<"open", "unstable", "exact", 0, "pass">>,
     <<"open", "unknown", "exact", 2, "pass">>,
     <<"open", "conflict", "exact", 2, "pass">>,
     <<"open", "clean", "exact", 2, "fail">>,
     <<"open", "clean", "exact", 2, "pending">>}

InRegistration(q, o) ==
    q.age < Grace /\ (o[4] < q.expect \/ o[2] \in {"blocked", "unstable"})

Advance(q) == [q EXCEPT !.age = @ + 1]

Accept(q, o, mode) ==
    [q EXCEPT !.phase = "pr_accepted", !.obs = o, !.outcome = mode]

CiStop(outcome) == {Return("needs_human", outcome)}

AutoSuccess(q, o, mode) ==
    IF q.needMerge
    THEN [q EXCEPT !.tried = TRUE, !.auto = TRUE]
    ELSE Accept(q, o, mode)

DecideMerge(q, o) ==
    IF o[5] = "pending" \/ q.auto THEN {Advance(q)}
    ELSE IF o[2] = "blocked"
         THEN IF InRegistration(q, o) THEN {Advance(q)} ELSE CiStop("pr_merge_failed")
    ELSE IF o[2] = "unknown" THEN {Advance(q)}
    ELSE IF ~InRegistration(q, o) \/ Mutation = "early_merge"
         THEN {Accept(q, o, "direct")} \cup CiStop("pr_merge_failed")
    ELSE {Advance(q)}


Observe(q, o) ==
    IF o[1] = "merged"
    THEN IF o[3] = "other" THEN CiStop("pr_merge_failed")
         ELSE {Accept(q, o, "observed")}
    ELSE IF o[1] \in {"closed", "view_error"} THEN CiStop("pr_merge_failed")
    ELSE IF o[3] = "other"
         THEN IF q.age < Grace THEN {Advance(q)} ELSE CiStop("pr_merge_failed")
    ELSE IF o[5] = "fail" THEN CiStop("ci_failed")
    ELSE IF o[2] = "conflict" THEN CiStop("pr_merge_failed")
    ELSE IF o[2] = "unstable" /\ o[4] = 0 /\ ~InRegistration(q, o)
         THEN CiStop("ci_failed")
    ELSE IF o[2] = "blocked" /\ ~q.tried
         THEN {AutoSuccess(q, o, "blocked_auto")}
              \cup DecideMerge([q EXCEPT !.tried = TRUE], o)
    ELSE DecideMerge(q, o)


CiStep(q) ==
    IF q.age = Deadline THEN CiStop("ci_timeout")
    ELSE IF q.expect = 0 /\ ~q.tried
         THEN {AutoSuccess(q, q.obs, "no_workflow_auto"), [q EXCEPT !.tried = TRUE]}
    ELSE UNION {Observe(q, o) : o \in Observations}


AfterPR(q) ==
    IF q.needMerge
    THEN {[q EXCEPT !.phase = "shipping", !.status = "shipping"]}
    ELSE {Return("delivered", q.outcome)}

Step(q) ==
    CASE q.phase = "pending" -> Entry
      [] q.phase = "qa_probe" -> QaStep(q)
      [] q.phase = "judging" -> JudgeStep(q)
      [] q.phase = "orphan_judge" -> ReapStep(q)
      [] q.phase = "late_judge" ->
           {[q EXCEPT !.phase = "judged", !.status = "judging", !.route = "fresh",
                       !.sql = "judging", !.json = "judging",
                       !.votes = <<"highA">>, !.decision = "ship"]}
      [] q.phase = "preview_delivered" -> {Return("pending", "plan")}
      [] q.phase = "judged" -> EnterTarget(q)
      [] q.phase = "closing_out" -> AfterTarget(q) \cup {Return("failed", "target_failed")}
      [] q.phase = "ci" -> CiStep(q)
      [] q.phase = "pr_accepted" -> AfterPR(q)
      [] q.phase = "shipping" ->
           {[q EXCEPT !.phase = "post_verifying", !.status = "post_verifying"],
            Return("delivered", "ship_only"), Return("aborted", "forbidden_ship"),
            Return("needs_human", "forbidden_ship"), Return("failed", "rollback")}
      [] q.phase = "post_verifying" ->
           {Return("delivered", "post_verified"), Return("failed", "rollback")}
      [] OTHER -> {}

ReleaseAt(q) ==
    (q.phase = "judged" /\ q.route = "fresh") =>
       /\ (MustAbort(q) => q.decision = "abort")
       /\ ((q.decision = "ship") = MayShip(q))
       /\ (~Complete(q) /\ ~MustAbort(q) => q.decision = "ask_human")

QaAt(q) ==
    (q.phase = "judged" /\ q.route = "qa") =>
       /\ q.qa \in GoodQA
       /\ ((q.decision = "ship") = (q.guard = "clear"))
       /\ (q.guard = "destructive" => q.decision = "abort")

PrAt(q) ==
    LET o == q.obs
    IN (q.phase = "pr_accepted") =>
       CASE q.outcome = "direct" ->
              /\ o[1] = "open" /\ o[3] # "other" /\ o[5] = "pass"
              /\ o[2] \in {"clean", "unstable"} /\ ~q.auto
              /\ ~InRegistration(q, o) /\ q.age < Deadline
         [] q.outcome = "observed" -> o[1] = "merged" /\ o[3] # "other"
         [] q.outcome = "blocked_auto" ->
              ~q.needMerge /\ o[1] = "open" /\ o[2] = "blocked"
              /\ o[3] # "other" /\ o[5] # "fail"
         [] q.outcome = "no_workflow_auto" -> ~q.needMerge /\ q.expect = 0
         [] OTHER -> FALSE

VARIABLE s
Init == s = Blank
Next == s' \in Step(s)
Spec == Init /\ [][Next]_s /\ WF_s(Next)
ReleaseDecision == ReleaseAt(s)
QaEvidence == QaAt(s)
PrEvidence == PrAt(s)
DeliveryProgress == (s.phase # "returned") ~> (s.phase = "returned")
====
~~~

## `formal/DeliveryGuardrails.cfg`

~~~cfg
SPECIFICATION Spec
CONSTANT Mutation = "baseline"
INVARIANTS ReleaseDecision QaEvidence PrEvidence
PROPERTY DeliveryProgress
CHECK_DEADLOCK FALSE
~~~

## 源码与模型映射

`s.phase` 是模型程序计数器，`s.status` 是外部可见交付状态。`judged`、`qa_probe`、`ci`、`pr_accepted`、`orphan_judge` 是模型观测点。表中行号固定在本文开头的提交。

| 源码位置与函数 | TLA+ 动作或变量 | 映射语义 |
| --- | --- | --- |
| `src/hflow/delivery.py:3093–3129, 3180–3225` `DeliveryEngine.deliver` | `Entry`、`preview_delivered`、`returned`、`status` | 入口先尝试回收，再加载或初始化记录。已交付的非预览续跑直接返回，手工未批准或计划预览返回 `pending`。模型保留已交付记录被预览覆盖的分支。 |
| `src/hflow/delivery.py:3227–3289, 3310–3369` `deliver` | `QaStep`、`JudgeStarts`、`EnterTarget`、`route` | 合并 UI 与规则报告后选择人工批准、复用已有 `judged`、复用 QA 或新裁决。新裁决的 `fix/ask_human/abort` 分别对应 `needs_fix/needs_human/aborted`。 |
| `src/hflow/delivery.py:2313–2336, 3288–3309` `_persist`、`_mark_step`、`deliver`；`src/hflow/ledger.py:1995–2025, 2111–2163` `upsert_delivery`、`reap_stale_deliveries` | `OrphanRows`、`ReapStep`、`late_judge`、`sql/json/age/live` | 任一表示为 `judging` 时选中，任一为 `delivered` 时保护。时间过阈值或无法解析则写 `failed`，迟到执行者仍可 upsert。实际回收器是账本方法，由 `deliver:3093–3100` 调用。 |
| `src/hflow/delivery.py:2709–2794, 3008–3037` `_try_reuse_qa_verdict` | `QaCases`、`ReuseOK` | 模式/风险禁用、缺身份、读失败、非净树、HEAD 或 base 不符、完整 diff 失败、最终重读漂移各有样例。最终重读按 status、HEAD、目标 ref 进行。`_parse_porcelain_v1` 过滤 `.hflow`（`287–305`）。 |
| `src/hflow/delivery.py:462–619, 622–694, 2796–2900` `_gate_strictly_passed`、`_summarize_ledger_verify_results`、`_try_reuse_qa_verdict` | `missing_gate`、`failed_verify`、`GoodQA` | 检查所有已有 gate、`closeout` 和策略要求的 gate。verify 可从 ledger 补齐，未被更新结果取代的失败阻断复用。QA gate 可由匹配裁决满足，UI gate 可以即时求值。`True` 等旧证据形式按实现的白名单分类。 |
| `src/hflow/delivery.py:2215–2310, 2902–3006` `_resolve_author_evidence`、`_try_reuse_qa_verdict`；`src/hflow/ledger.py:1610–1623` `list_verdicts` | `wrong_verdict_key/newer_negative/same_author/skip_newer` | 筛 run、subject SHA 和 QA/audit kind，按 ledger `rowid` 逆查。遇到较新的失败、未验证、阻塞发现或低/无效分数即拒绝。通过但跳审计、无可靠身份或与作者同 runner/family 可略过，缺 score 允许按置信度下限生成候选。 |
| `src/hflow/delivery.py:3039–3052` `_try_reuse_qa_verdict` | `QaStep`、`route="qa"`、`QaAt` | QA 候选继续扫描完整提交 diff 和 ship 命令。确定性拦截可以产生人工或 abort，候选来源仍保留。 |
| `src/hflow/delivery.py:388–399, 1623–1646` `hard_gate_blockers`、`run_release_judge` | `preflight_failed`、`JudgeStep` | 已观察到的 verify、safety、rules 失败先返回 `ask_human`，此分支没有 ballot。 |
| `src/hflow/delivery.py:972–1063, 1659–1696, 1709–1813` `select_judge_candidates`、`_initial_judge_runners`、`run_release_judge` | `JudgeProfiles`、`votes`、`backup`、`MissingSlot` | strict 或配置启用的 spec 高风险选双槽。初始两路并行，按槽记录。替补只填空槽，至多两次，优先异家族。无候选或槽缺失时合成 `ask_human`。 |
| `src/hflow/delivery.py:1236–1382` `enforce_delivery_guardrails` | `BaseDecision`、`WithinFloor`、`MayShip`、`MustAbort`、`Guarded` | 完整双票任一 abort 优先，两票 ship 取最低置信度，其余组合升级人工。已观察的门禁失败、有效 dirty conflict、低分、禁令挡住 ship。命令禁令也挡住 fix，破坏性匹配锁定 abort。 |
| `src/hflow/delivery.py:3371–3620, 3653–3667` `deliver`、`_commit_worktree`（`2400–2461`） | `TargetStarts`、`AfterTarget`、`target` | local commit、merge、push、open PR、auto-merge 的 Git 步压缩成结果。自定义 ship 缺配置走人工。源码按 `completed_steps` 跳过已录步骤。 |
| `src/hflow/delivery.py:893–903, 2484–2577, 3617–3650` `_find_ci_workflows`、`_run_pr_auto_merge_wait`、`deliver` | `expect/needMerge/age/tried/auto`、`CiStep`、`Observe` | 以仓库与工作树 workflow 路径并集计算预期数。无 workflow 可立即请求 `--auto`。轮询先分流 MERGED、CLOSED 和 HEAD 不符，再分析检查。已知 HEAD 不符在宽限内等待，宽限结束后失败。 |
| `src/hflow/delivery.py:120–127, 2579–2681` `_run_pr_auto_merge_wait` | `Observations`、`InRegistration`、`DecideMerge`、`Accept` | 以 Actions run ID、workflow 名或 check 名去重计数。`BLOCKED` 可单次尝试带 HEAD 钉住的 `--auto`。直接合并受宽限、pending 和 UNKNOWN 约束。有后续 ship 或 post verify 时须取得实际合并结果。 |
| `src/hflow/delivery.py:2683–2694, 3669–3833` `_run_rollback`、`deliver` | `AfterPR`、`shipping`、`post_verifying`、`Return` | shell/agent ship 与 post verify 各压缩成结果类别。执行失败可走 rollback 路径，成功落 `delivered`。没有后续阶段的 PR 可以在登记 auto 后返回。 |

## 性质与边界

| TLC 检查 | TLA+ 公式 | 保证范围 |
| --- | --- | --- |
| `ReleaseDecision` | `ReleaseAt(s)`，由 `SPECIFICATION` 检查 `[]ReleaseAt(s)` | 对新裁决，`MustAbort(s) => decision = "abort"`。`decision = "ship"` 当且仅当 `MayShip(s)`，即槽完整、所需票均 ship、最低置信度达标且无有效拦截。槽不完整且没有独立破坏性命令时升级人工。人工批准和续跑缓存另有来源。 |
| `QaEvidence` | `QaAt(s)`，即 `[](QA 判定点 => qa ∈ GoodQA /\ QA guard 结果符合输入)`，可执行定义见模块。 | 进入复用判定点必须通过证据与最后重读。`clear` 方可 ship，破坏性命中必须 abort。最终通过的快照是判定点的证据。 |
| `PrEvidence` | `PrAt(s)`，即 `[](PR 接受点 => 对应 direct / observed / blocked_auto / no_workflow_auto 分支条件)`，可执行定义见模块。 | 直接合并要求当前开放检查快照无已知失败或 pending、HEAD 没有已知冲突、已满足注册等待条件且仍在 deadline 内。已观察 MERGED 可以接受缺失 head，这与 Python 一致。两种登记 auto 的结果仅允许在 `~needMerge` 时直接被接受。 |
| `DeliveryProgress` | `(s.phase # "returned") ~> (s.phase = "returned")`，基于 `WF_s(Next)`。 | 处于流程中的调用最终得到一个结果。检查覆盖孤儿回收、替补耗尽、CI 一直无结果时超时及成功返回。业务成功和远端实际合并仍取决于外部系统。 |

- 单个 delivery ID，包含一次入口选择和一个回收后迟到的执行者样例。QA 的 `drift` 表示初查成功、最终重读失败。`wrong_base` 包括初查 HEAD/base 绑定失败。证据接受以后到应用前的变化见源码反例。
- `JudgeProfiles` 有 19 个样例，主裁决至多两槽，替补至多两个。分数压缩成达标与低于下限，guard 选一个已归一化输入，`mixedB` 可以叠加。完整 runner 池排序、JSON 语法、进程树、任意策略组合和正则语义由实现测试覆盖。
- CI 预期数 0 或 2，观测计数 0、1、2，调用方传入预期 HEAD。直接合并使用观测 head 或预期 HEAD 作为 pin，模型用等值分类覆盖这两种输入。`age=0,1` 表示注册宽限内，`2` 宽限结束，`3` 达到 deadline，只有宽限短于 deadline 的配置。源码默认注册宽限 45 秒，轮询 15 秒或缩短到 5 秒（`src/hflow/delivery.py:152–154, 2492–2501, 2671–2681`）。RPC 中途跨时限不细分。账本的 `age` 是另一个时钟，生产回收阈值为 `max(900, 3 * judge_timeout_secs)`。
- 公平性要求可执行的内部步最终会发生。模型可以持续观察到 pending，时钟在有限步内到达超时。终止状态可以 stutter，`CHECK_DEADLOCK FALSE` 允许终止。生产仍需实际调用或外部定时器触发回收。
- SQL 事务内的读写压成一步，保留事务后的覆盖风险。GitHub 保护规则、远端 auto 的最终执行、PR base、多个工作者的 exactly-once、真实 shell/Agent 行为以及非 GitHub fallback 的各子步骤超出模型范围。`completed_steps` 跳过和每步 Git 效果在源码映射里说明。

## 四个退化变体

每次仅修改 cfg 的 `Mutation` 值，保留同一组性质。下列反例通过穷举内嵌 `Step` 关系验证。

| cfg 值 | 修改行为 | 一条反例及对应性质 |
| --- | --- | --- |
| `"primary_only"` | `JudgeStep` 直接采用首票，跳过 `Guarded`。 | QA 不可复用 → 双槽为 `highA` 与 `abortA` → 首票直接得到 ship。`MustAbort` 为真，`MayShip` 为假，违反 `ReleaseDecision`。此变体同样放过低分和确定性阻塞。 |
| `"no_recheck"` | `ReuseOK` 将 `drift` 当作通过。 | 初始状态和账本均匹配 → 最终重读发现目标 ref 变化 → `QaStep` 仍以 `route="qa"` 进入 `judged`，`guard="clear"` 时 ship，违反 `QaEvidence`。 |
| `"early_merge"` | `DecideMerge` 去掉直接合并的注册宽限等待。 | 人工批准 → `pr_auto_merge`，`expect=2` → `age=0`、OPEN/CLEAN、head 一致、零个 check → `Accept(...,"direct")`，违反 `PrEvidence`。 |
| `"disable_reap"` | `ReapStep` 在过期且可回收时返回空后继。 | SQL 和 JSON 都是 judging 的孤儿到 `age=2`，进程已退出。`Next` 不可用，持续 stutter 满足弱公平性，却永远未返回，违反 `DeliveryProgress`。 |

## 可复验的检查

集成时从本报告提取两个块到 `formal/`，在允许写入 TLC 元数据的目录执行下面的命令。先跑 baseline，再替换 `Mutation` 逐一验证反例。以单 worker 的实际运行时间验收 5 秒目标。

~~~sh
cd formal
time stla tlc -workers 1 -noGenerateSpecTE \
  -config DeliveryGuardrails.cfg DeliveryGuardrails.tla
~~~

本分片只能写报告。原生 `stla tlc` 需要读取命名的模型文件并创建 `states/` 元数据。此次用原生 `stla repl` 穷举同一份内嵌模型的纯算子，并通过继承管道使用 SANY 1.7.4 和 TLC `ModelConfig` 分别验证完整模块的语法、语义和层级与 cfg 的可解析性。原生 TLC 命令及其墙钟时间待集成实测。

| 变体 | 可达状态 | ReleaseDecision 违例 | QaEvidence 违例 | PrEvidence 违例 | 无后继的非终止状态 |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline | 668 | 0 | 0 | 0 | 0 |
| primary_only | 668 | 81 | 0 | 0 | 0 |
| no_recheck | 672 | 0 | 4 | 0 | 0 |
| early_merge | 712 | 0 | 0 | 22 | 0 |
| disable_reap | 665 | 0 | 0 | 0 | 4 |

枚举从 `{Blank}` 开始，每轮找恰好再走一步的状态，同时累计所有到达状态。五组在第 15 步前沿均为空，故有限关系没有可达的非 stutter 环。baseline 的每个非终止状态均有后继，结合弱公平性可推出 `DeliveryProgress`。回收变体的四个停滞状态提供满足弱公平性的反例。REPL 每组墙钟约 0.06–0.09 秒，含启动和表达式求值。

以下命令在仓库根目录运行，无需写出模型文件。输出依次为可达状态数、最后一轮前沿大小、前沿耗尽的步数、三个安全性质的违例数，以及非终止无后继状态数。

~~~python
from pathlib import Path
import subprocess

report = Path(
    "docs/research/2027-01-01-formal-stla-and-research-persistence"
    "/01-formal-delivery-guardrails.md"
)
module = report.read_text().split("~~~tla\n", 1)[1].split("\n~~~", 1)[0]
body = module.split("CONSTANT Mutation\n", 1)[1].split("\nVARIABLE s", 1)[0]
check = r"""
RECURSIVE Scan(_, _, _)
Scan(front, seen, left) ==
    IF front = {} \/ left = 0 THEN <<seen, front, left>>
    ELSE Scan(UNION {Step(q) : q \in front}, seen \cup front, left - 1)
IN LET result == Scan({Blank}, {}, 20)
       found == result[1]
   IN <<Cardinality(found), Cardinality(result[2]), 20 - result[3],
        Cardinality({q \in found : ~ReleaseAt(q)}),
        Cardinality({q \in found : ~QaAt(q)}),
        Cardinality({q \in found : ~PrAt(q)}),
        Cardinality({q \in found : q.phase # "returned" /\ Step(q) = {}})>>
"""
for mutation in ("baseline", "primary_only", "no_recheck", "early_merge", "disable_reap"):
    expression = f'LET Mutation == "{mutation}"\n{body}{check}'
    output = subprocess.check_output(["stla", "repl", expression], text=True)
    print(mutation, output.strip())
~~~

## 当前源码反例

以下是当前实现的可达轨迹。加粗标出被破坏的约束。标为复现的项目使用注入的 Git、GitHub 或裁决器，只有注明时才执行真实内存 SQLite 事务。

1. **回收不能阻止旧执行者继续发布。** A 用 1200 秒裁决超时写 `judging`。B 用默认 300 秒超时计算 900 秒回收阈值，扫描所有 delivery。在 A 的第 901 秒，B 把记录原子写为 `failed` 并追加回收日志。A 在自身超时前得到 `ship`，用旧对象写 `judged` 步骤，进入 closeout，最终覆盖成 `delivered`，回收日志也随旧 JSON 被覆盖。真实内存 SQLite 和注入裁决已复现。若需要“回收后旧执行者失效”，账本更新与外部操作都需要核对执行代次。`src/hflow/delivery.py:3093–3100, 3288–3311, 3360–3383, 2313–2336`，`src/hflow/ledger.py:828–833, 2015–2023, 2122–2162`。
2. **只读计划能回退已交付记录。** 已有结果 ID 为 `delivered/ok=True` → CLI 同时转发 `--plan` 与 `--resume ID` → `not plan_only` 使已交付短路失效 → dry-run 末尾把同一 ID 写成 `pending/ok=True`。内存 SQLite 与 dry-run 注入已复现。`src/hflow/cli.py:2965–2968, 3034–3038`，`src/hflow/delivery.py:3105–3129, 3180–3225`。
3. **续跑可能把旧裁决用于新提交。** 持久层有 `judged/ship`、`subject_sha=H`，尚未执行 `closeout_commit` → 工作 HEAD 前进至 `B` → CLI 仍从 ledger summary 传 `H`（调用者也可省略 SHA）→ `same_judged_sha` 只比较元数据 → 未重裁决即把当前 `B` 记录为 `commit_sha`。PR 对 `B` 加 pin，账本的 `subject_sha` 仍为 `H`。注入 Git/GitHub 已复现。`src/hflow/cli.py:2989–2993`，`src/hflow/delivery.py:3119–3125, 3164–3165, 3261–3272, 2456–2461, 3627–3633`。
4. **QA 的最后重读保护不到实际提交。** 净树 `H` 的 QA 复用通过三次最终重读 → 另一个操作者在提交前添加无关的未跟踪文件 → guard 已收到空 dirty map，复用候选保持 `clean` → `local_commit` 再取真实 dirty paths 并全部暂存 → 新提交包含该文件，复用记录仍指向 `H`。这是由读取与写入分离得出的静态交错。`src/hflow/delivery.py:2994–3006, 3020–3051, 3371–3389, 2409–2460`。
5. **`safe_selective` 在本地 merge/push 反而卸掉路径范围。** 声明 `feature/`，dirty 包含 `feature/a` 与 `notes/local.txt` → 裁决返回高置信度 `ship + safe_selective`，跳过无关路径检测 → `local_merge` 或 `push_branch` 将 `allowed_paths=None` 传给 closeout → 后者暂存并提交全部非 `.hflow` dirty 文件 → 将新增提交合入目标，push 模式再推送。注入 Git 已捕获带范围外路径的 commit 参数。`local_commit` 和 GitHub PR 使用的 `_commit_worktree` 会按白名单过滤。`src/hflow/delivery.py:1315–1332, 2417–2421, 3371–3373, 3391–3419, 3432–3482`，`src/hflow/qa_closeout.py:1479–1497, 1549–1570, 1588–1593`。
6. **普通裁决可以在 required gate 缺证据时放行。** 配置 required verify → CLI 查不到 verify 摘要，`gates` 不含 verify → QA 复用拒绝 → 新裁决进入，硬门禁预检与后置 guard 都只检查已出现的失败 → 高置信度 ship 到达执行阶段。裁决 guard 已用缺 gate 输入复现。`src/hflow/cli.py:2997–3012`，`src/hflow/delivery.py:388–399, 1286–1313, 1638–1646, 2853–2874`。
7. **双裁决的异构与 abort 有不同的保证。** strict 模式只剩两个同家族 runner → 初始选择回退到同家族，两票高置信度 ship → 放行。另一个输入让首位返回 abort、另一位不可用且无替补 → 合成 `ask_human`，`raw_verdicts` 保留 abort，但 guard 没有收到 dual 列表。两种轨迹均通过注入裁决复现。`src/hflow/delivery.py:1057–1063, 1259–1284, 1764–1807`。此外，spec 为 medium、QA 为 high 时，复用路径会按 QA 风险拒绝，普通裁决路径可只选一槽，两路径的风险来源不同。`src/hflow/delivery.py:1659–1663, 2714–2722`。
8. **已有 PR 可能指向另一目标分支。** 交付期望 `main`，工作分支已有针对 `release` 的 OPEN PR → 查找只带 head/state，取第一条 URL → 自动合并只读状态、检查和 head → 原 head pin 可以成功，返回结果仍标记要求的 `main`。注入 GitHub 已捕获实际查询、pin 与返回值，未操作真实远端。`src/hflow/delivery.py:2524–2558, 2627–2665, 3573–3594, 3627–3633`。
9. **实际合并缺失 HEAD 仍可带起 post 步骤。** 设置 `expected_head_sha=H` 与 `wait_until_merged=True` → 观察到 `MERGED` 但响应未返回 `headRefOid` → 不匹配检测因实际值空而跳过 → `merged` 记为完成，后续允许 ship/post verify。mock 响应已复现。源码另显示这些命令用 `cwd=work`，中间没有切换到实际 merge commit。即使远端确实合并了 `H`，验证也可能只读取功能工作树，从而缺少对合并后目标树的验证。`src/hflow/delivery.py:2546–2558, 3617–3633, 3756–3758, 3781–3789`。
10. **不支持只读的 runner 可能以可写命令运行。** 正常裁决请求 `readonly=True` → ResourceManager 对能力不支持给出包含 `read-only` 的 `ValueError` → `_invoke_headless_cli` 用 `readonly=False` 重建并在交付 work dir 启动。降级分支可达，工作树是否真的被改取决于 runner。`src/hflow/delivery.py:1486–1513, 1709–1719`，`src/hflow/resources.py:3984–4034`。

CI 宽限本身还有一个明确的语义边界。以两个预期来源、一直 OPEN/CLEAN、零检查、HEAD 一致开始，宽限内会等待。宽限过后只要 GitHub 接受直接合并就能交付。源码依赖观察结果和分支保护，workflow 文件计数没有成为全时段的必须条件。`NEUTRAL` 与 `SKIPPED` 属于通过结论，`BLOCKED` 上的 `--auto` 也可以早于注册宽限结束。这些情况在 `PrEvidence` 中与“所有预期 workflow 都已完成”区分。`src/hflow/delivery.py:120–127, 2579–2669`。
