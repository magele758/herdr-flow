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

CONSTANTS Isolation, RepairMode, Mutation
ASSUME Isolation \in {"worktree", "shared"}
ASSUME RepairMode \in {"quality_gated", "best_of_all"}
ASSUME Mutation \in {"none", "unlock_on_ready", "no_claim_check", "skip_merge",
                     "drop_min_score", "drop_sibling_cancel", "wrong_merge_finish"}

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
NoneT == "none"
\* Zero represents an absent audit score.
ScoreChoices == IF Mutation = "drop_min_score" THEN {0, 65, 78, 90} ELSE {0, 78, 90}

VARIABLES
    status, assigned, claims, mergingTask, merged,
    retried, repairLive, repairDone, repairPass, repairScore, repairDef,
    winner, cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
    quotaUsed, pc, mergeStarted, repairCandidates

vars == << status, assigned, claims, mergingTask, merged,
           retried, repairLive, repairDone, repairPass, repairScore, repairDef,
           winner, cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
           quotaUsed, pc, mergeStarted, repairCandidates >>

Accepted == { t \in Tasks : status[t] = "accepted" }
Ready == { t \in Tasks : status[t] = "ready" }
DepsOK(t) ==
    Deps[t] \subseteq (IF Mutation = "unlock_on_ready" THEN Accepted \cup Ready ELSE Accepted)
Runnable == { t \in Tasks : (status[t] = "queued") /\ DepsOK(t) }
Running == { t \in Tasks : status[t] = "running" }
Healthy == Runners \ exhaustedR

Overlap(t, u) == (Scope[t] = 0) \/ (Scope[u] = 0) \/ (Scope[t] = Scope[u])

ClaimFree(t) ==
    IF Mutation = "no_claim_check" THEN TRUE
    ELSE \/ Isolation = "worktree"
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
    /\ mergingTask = NoneT
    /\ mergeStarted = {}
    /\ merged = {}
    /\ retried = {}
    /\ repairCandidates = [t \in Tasks |-> {}]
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
    /\ mergingTask = NoneT
    /\ t \in Runnable
    /\ r \in Healthy
    /\ Cardinality(Running) < MaxConcurrent
    /\ ClaimFree(t)
    /\ status' = [status EXCEPT ![t] = "running"]
    /\ assigned' = [assigned EXCEPT ![t] = r]
    /\ claims' = IF Isolation = "shared" THEN claims \cup {t} ELSE claims
    /\ UNCHANGED << mergingTask, merged, retried, repairLive, repairDone, repairPass,
                    repairScore, repairDef, winner, cancelled, exhaustedR,
                    exhaustedB, failoverN, auditorOf, quotaUsed, pc,
                    mergeStarted, repairCandidates >>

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
          /\ UNCHANGED << mergingTask, merged, retried, repairLive, repairDone,
                          repairPass, repairScore, repairDef, winner, cancelled,
                          auditorOf, pc, mergeStarted, repairCandidates >>

Succeed(t) ==
    /\ pc = "run"
    /\ status[t] = "running"
    /\ repairLive[t] = {}
    /\ t \notin retried
    /\ claims' = claims \ {t}
    /\ status' = [status EXCEPT ![t] =
                    IF Mutation = "skip_merge" THEN "accepted" ELSE "ready"]
    /\ UNCHANGED << assigned, mergingTask, merged, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed, pc,
                    mergeStarted, repairCandidates >>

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
         /\ repairCandidates' = [repairCandidates EXCEPT ![t] = S]
         /\ repairLive' = [repairLive EXCEPT ![t] = S]
         /\ claims' = claims \ {t}
         /\ UNCHANGED << status, assigned, mergingTask, merged, repairDone, repairPass,
                         repairScore, repairDef, winner, cancelled, exhaustedR,
                         exhaustedB, failoverN, auditorOf, quotaUsed, pc, mergeStarted >>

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
    /\ UNCHANGED << assigned, mergingTask, merged, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed, pc,
                    mergeStarted, repairCandidates >>

NoHealthyRunner(t) ==
    /\ pc = "run"
    /\ t \in Runnable
    /\ Healthy = {}
    /\ status' = [status EXCEPT ![t] = "failed"]
    /\ UNCHANGED << assigned, claims, mergingTask, merged, retried, repairLive,
                    repairDone, repairPass, repairScore, repairDef, winner,
                    cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
                    quotaUsed, pc, mergeStarted, repairCandidates >>

RepairFinish(t, r, score, defects, passed) ==
    /\ pc = "run"
    /\ r \in repairLive[t]
    /\ score \in ScoreChoices
    /\ defects \in BOOLEAN
    /\ passed \in BOOLEAN
    /\ LET fam == FamilyOf[r]
           auds == { a \in Healthy : FamilyOf[a] # fam }
           audited == auds # {}
           scoreOK == (Mutation = "drop_min_score") \/ (score = 0) \/ (score >= MinScore)
           ok == passed /\ audited /\ scoreOK
       IN /\ repairLive' = [repairLive EXCEPT ![t] = @ \ {r}]
          /\ repairDone' = [repairDone EXCEPT ![t] = @ \cup {r}]
          /\ repairScore' = [repairScore EXCEPT ![t][r] = score]
          /\ repairDef' = [repairDef EXCEPT ![t][r] = defects]
          /\ repairPass' = [repairPass EXCEPT ![t] =
                               IF ok THEN @ \cup {r} ELSE @]
          /\ auditorOf' = [auditorOf EXCEPT ![t] =
                               IF audited THEN CHOOSE a \in auds : TRUE ELSE NoneR]
          /\ UNCHANGED << status, assigned, claims, mergingTask, merged, retried,
                          winner, cancelled, exhaustedR, exhaustedB, failoverN,
                          quotaUsed, pc, mergeStarted, repairCandidates >>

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
                     /\ cancelled' =
                           IF Mutation = "drop_sibling_cancel" THEN cancelled
                           ELSE [cancelled EXCEPT ![t] =
                                   (repairDone[t] \cup repairLive[t]) \ {pick}]
                     /\ repairLive' = [repairLive EXCEPT ![t] = {}]
          /\ UNCHANGED << assigned, claims, mergingTask, merged, retried, repairDone,
                          repairPass, repairScore, repairDef, exhaustedR,
                          exhaustedB, failoverN, auditorOf, quotaUsed, pc,
                          mergeStarted, repairCandidates >>

BeginMerge(t) ==
    /\ Isolation = "worktree"
    /\ pc = "run"
    /\ mergingTask = NoneT
    /\ t \in Ready
    /\ mergingTask' = t
    /\ mergeStarted' = mergeStarted \cup {t}
    /\ pc' = "merge"
    /\ assigned' = [assigned EXCEPT ![t] =
                       IF winner[t] = NoneR THEN assigned[t] ELSE winner[t]]
    /\ UNCHANGED << status, claims, merged, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed,
                    repairCandidates >>

FinishMerge(t) ==
    /\ pc = "merge"
    /\ mergingTask # NoneT
    /\ (mergingTask = t \/ Mutation = "wrong_merge_finish")
    /\ status[t] = "ready"
    /\ merged' = merged \cup {t}
    /\ status' = [status EXCEPT ![t] = "accepted"]
    /\ mergingTask' = NoneT
    /\ pc' = "run"
    /\ UNCHANGED << assigned, claims, retried, repairLive, repairDone, repairPass,
                    repairScore, repairDef, winner, cancelled, exhaustedR,
                    exhaustedB, failoverN, auditorOf, quotaUsed, mergeStarted,
                    repairCandidates >>

AcceptWave ==
    /\ Isolation = "shared"
    /\ pc = "run"
    /\ Running = {}
    /\ Ready # {}
    /\ status' = [t \in Tasks |->
                    IF status[t] = "ready" THEN "accepted" ELSE status[t]]
    /\ merged' = merged \cup Ready
    /\ UNCHANGED << assigned, claims, mergingTask, retried, repairLive, repairDone,
                    repairPass, repairScore, repairDef, winner, cancelled,
                    exhaustedR, exhaustedB, failoverN, auditorOf, quotaUsed, pc,
                    mergeStarted, repairCandidates >>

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
    /\ UNCHANGED << assigned, claims, mergingTask, merged, retried, repairLive,
                    repairDone, repairPass, repairScore, repairDef, winner,
                    cancelled, exhaustedR, exhaustedB, failoverN, auditorOf,
                    quotaUsed, pc, mergeStarted, repairCandidates >>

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
    /\ mergingTask \in (Tasks \cup {NoneT})
    /\ mergeStarted \subseteq Tasks
    /\ repairCandidates \in [Tasks -> SUBSET Runners]
    /\ merged \subseteq Tasks
    /\ pc \in {"run", "merge"}

StartRespectsDeps ==
    \A t \in Tasks :
        (status[t] \in {"running", "ready", "accepted"}) => (Deps[t] \subseteq Accepted)

MergeSerialized ==
    /\ (mergingTask # NoneT) <=> (pc = "merge")
    /\ (mergingTask # NoneT) => (status[mergingTask] = "ready")

\* A worktree merge can only account for the task recorded by BeginMerge.
MergeTargetMatches ==
    (Isolation = "worktree") =>
        (mergeStarted = merged \cup ({mergingTask} \ {NoneT}))

AcceptedWasMerged == \A t \in Accepted : t \in merged

SharedClaimsDisjoint ==
    (Isolation = "shared") =>
        \A t, u \in claims : (t # u) => ~Overlap(t, u)

RepairFamiliesDistinct ==
    \A t \in Tasks :
        \A r, q \in (repairLive[t] \cup repairDone[t]) :
            (r # q) => (FamilyOf[r] # FamilyOf[q])

\* Keep the launched candidates visible after SelectRepair clears repairLive.
EarlyWinCancels ==
    \A t \in Tasks :
        (winner[t] # NoneR) =>
            /\ ((repairCandidates[t] \cup repairDone[t] \cup repairLive[t]) \ {winner[t]})
                    \subseteq cancelled[t]
            /\ winner[t] \notin cancelled[t]
            /\ repairLive[t] = {}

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
