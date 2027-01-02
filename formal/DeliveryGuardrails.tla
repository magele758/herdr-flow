---- MODULE DeliveryGuardrails ----
EXTENDS Naturals, Sequences
CONSTANT Mutation
ASSUME Mutation \in {"baseline", "primary_only", "no_recheck", "early_merge", "disable_reap"}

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
