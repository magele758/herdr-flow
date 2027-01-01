---- MODULE WorktreeGcSafety ----
EXTENDS Naturals
CONSTANT Mutation
ASSUME Mutation \in {"none", "guess", "staleStatus", "steal", "leak",
                     "active", "noReplan", "noRefCheck", "caller", "purge"}
VARIABLE s

(* One cleanup call and one run, with distinct starting cases for reconciliation,
   watchdog EOF, Git removal, and evidence pruning. *)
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
(* KeepEvidence protects delivery records independently of the run's liveness. *)
Protected == (Shield(s) \/ s.path # "safe") =>
             s.gone \cap {"tree", "branch", "video"} = {}
Preserve == /\ ("tree" \in s.gone => (s.discard \/ s.atRemove = "merged"))
            /\ ("branch" \in s.gone => (s.discard \/ s.hist = "merged"))
            /\ (s.discard => s.via = "stop")
KeepEvidence == /\ s.gone \cap {"verdict", "delivery"} = {}
                /\ (s.outcome # s.delivery =>
                    s.apply /\ s.old /\ s.delivery = "judging" /\ s.outcome = "failed")
Preview == ~s.apply => (~s.cancelled /\ s.closed = {} /\ s.gone = {} /\ s.delivery = s.outcome)
Released == <>(s.pc = "done" /\ s.owner \notin {"gc", "watch"})
Reconciled == (s.pc = "locked" /\ s.status \in Busy) ~> s.cancelled
(* Optional check for the documented watchdog EOF counterexample. *)
AwaitSurvivesEOF == s.status = Await => ~s.cancelled
====
