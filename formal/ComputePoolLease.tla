--------------------------- MODULE ComputePoolLease ---------------------------
EXTENDS Naturals, Sequences

CONSTANT Mutation
ASSUME Mutation \in {"none", "double", "ignoreOpen", "tripCode", "mislabel",
                     "continue", "resume", "cacheRead", "cacheWrite"}

VARIABLE s

Jobs == {1, 2}
Slots == {1, 2}
Code == "verify_fail"
Infra == "remote_env_error"
Hard == {Code, "timeout", "aborted"}
Raw == {"pass", "exit1", "targetEnv", "timeout", "aborted", "ssh", "disk"}

Classify(raw) ==
    CASE raw \in {"ssh", "disk"} -> Infra
      [] raw = "exit1" /\ Mutation = "mislabel" -> Infra
      [] raw \in {"exit1", "targetEnv"} -> Code
      [] OTHER -> raw

After(breaker, result) ==
    CASE result = Infra -> "OPEN"
      [] breaker = "HALF_OPEN" /\ result = "pass" -> "CLOSED"
      [] OTHER -> breaker

\* The initial state selects one projection: a shared slot pool or one request.
Base == [pc |-> "pool", lease |-> [job \in Jobs |-> 0], warm |-> {2},
         breaker |-> "CLOSED", before |-> "CLOSED", event |-> "init",
         n |-> 2, host |-> 1, built |-> 0, trace |-> <<>>, first |-> "",
         answer |-> "", cache |-> "untouched", fallback |-> TRUE]

Init == s \in {Base} \cup
    {[Base EXCEPT !.pc = "dispatch", !.n = count, !.fallback = fallback]
      : count \in 1..3, fallback \in BOOLEAN}

Free(q) == Slots \ {q.lease[job] : job \in Jobs}

Choices(q) ==
    LET free == IF Mutation = "double" THEN Slots ELSE Free(q)
        warm == q.warm \cap free
    IN IF warm # {} THEN warm ELSE free

Reserve(q) ==
    IF q.breaker = "OPEN" /\ Mutation # "ignoreOpen" THEN {}
    ELSE {[q EXCEPT !.lease[job] = slot, !.event = "grant", !.before = q.breaker]
          : job \in {candidate \in Jobs : q.lease[candidate] = 0}, slot \in Choices(q)}

\* A slot can become warm once synchronous setup has succeeded, even if the
\* command later fails. The Infra outcome here models a setup failure.
Finish(q) ==
    {[q EXCEPT !.lease[job] = 0, !.before = q.breaker, !.event = result,
               !.warm = IF result = Infra THEN q.warm ELSE q.warm \cup {q.lease[job]},
               !.breaker = IF result = Code /\ Mutation = "tripCode" THEN "OPEN"
                           ELSE After(q.breaker, result)]
      : job \in {candidate \in Jobs : q.lease[candidate] # 0},
        result \in Hard \cup {Infra, "pass"}}

Pool(q) == Reserve(q) \cup Finish(q) \cup
    (IF q.breaker = "OPEN" THEN
       {[q EXCEPT !.before = "OPEN", !.breaker = "HALF_OPEN", !.event = "tick"]}
     ELSE {})

Dispatch(q) ==
    {[q EXCEPT !.pc = "run", !.cache = IF q.n = 1 THEN "miss" ELSE "untouched"]}
    \cup (IF q.n = 1 \/ Mutation = "cacheRead" THEN
            {[q EXCEPT !.pc = "done", !.cache = "hit", !.answer = "pass"]}
          ELSE {})

\* Runners 1 and 2 are remote. Runner 3 is the optional local fallback.
Inputs(q) == IF q.host = 3 THEN {"pass", "exit1", "timeout", "aborted"} ELSE Raw

RunOne(q, raw) ==
    LET result == Classify(raw)
        trace == Append(q.trace, result)
        stop == result # "pass" /\ ~(Mutation = "continue" /\ result = Code)
        more == ~stop /\ Len(trace) < q.n
    IN [q EXCEPT !.pc = IF more THEN "run" ELSE "finish", !.event = raw,
                 !.trace = trace, !.built = IF result = "pass" THEN q.host ELSE q.built,
                 !.first = IF q.first = "" /\ result \in Hard THEN result ELSE q.first,
                 !.cache = IF result = "pass" /\ Mutation = "cacheWrite"
                           THEN "stored" ELSE q.cache]

Retry(q) ==
    [q EXCEPT !.pc = "run", !.host = @ + 1, !.built = 0,
              !.trace = IF Mutation = "resume" /\ Len(q.trace) > 1
                        THEN <<"pass">> ELSE <<>>]

Report(q, result) ==
    [q EXCEPT !.pc = "done", !.answer = result,
              !.cache = IF q.n = 1 /\ result = "pass" THEN "stored" ELSE q.cache]

Complete(q) ==
    LET result == q.trace[Len(q.trace)]
    IN IF result = Infra /\ (q.host = 1 \/ (q.host = 2 /\ q.fallback))
       THEN {Retry(q)} ELSE {Report(q, result)}

Step(q) ==
    CASE q.pc = "pool" -> Pool(q)
      [] q.pc = "dispatch" -> Dispatch(q)
      [] q.pc = "run" -> {RunOne(q, raw) : raw \in Inputs(q)}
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
               s.event \in {"exit1", "targetEnv"}) =>
              s.trace[Len(s.trace)] = Code

Prefix == /\ Len(s.trace) <= s.n
          /\ \A i \in 1..Len(s.trace) : i < Len(s.trace) => s.trace[i] = "pass"
          /\ (s.pc = "run" /\ Len(s.trace) > 0 /\ s.trace[Len(s.trace)] = "pass")
             => s.built = s.host

FailStop == s.first # "" =>
            (s.pc = "finish" \/ (s.pc = "done" /\ s.answer = s.first))

FullPass == (s.answer = "pass" /\ s.cache # "hit") =>
            (Len(s.trace) = s.n /\ \A i \in 1..s.n : s.trace[i] = "pass")

CacheIsolation == /\ (s.n > 1 => s.cache = "untouched")
                  /\ (s.cache = "stored" => s.answer = "pass")

Settled == (s.pc # "pool") ~> (s.pc = "done")
=============================================================================
