---------------------- MODULE OrderingAgentPending ----------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS Removed, HartCount, GlobalQueue
Harts == 0..(HartCount - 1)
VARIABLES issued, pending, durable, inflight, stage
vars == <<issued, pending, durable, inflight, stage>>

Init == /\ issued = {} /\ pending = {} /\ durable = {}
        /\ inflight = [h \in Harts |-> {}]
        /\ stage = [h \in Harts |-> "IDLE"]

Clean(h) == /\ stage[h] = "IDLE" /\ h \notin issued
            /\ issued' = issued \cup {h}
            /\ pending' = IF Removed = "drop-provider" THEN pending
                          ELSE pending \cup {h}
            /\ UNCHANGED <<durable, inflight, stage>>

BeginFence(h) ==
    /\ stage[h] = "IDLE"
    /\ LET captured == IF GlobalQueue THEN pending
                       ELSE pending \cap {h}
       IN /\ pending' = pending \ captured
          /\ inflight' = [inflight EXCEPT ![h] = captured]
          /\ stage' = [stage EXCEPT ![h] = IF captured = {} THEN "DONE"
                                          ELSE "DRAINING"]
    /\ UNCHANGED <<issued, durable>>

FinishSuccess(h) == /\ stage[h] = "DRAINING"
                    /\ durable' = durable \cup inflight[h]
                    /\ inflight' = [inflight EXCEPT ![h] = {}]
                    /\ stage' = [stage EXCEPT ![h] = "DONE"]
                    /\ UNCHANGED <<issued, pending>>

FinishFailure(h) == /\ stage[h] = "DRAINING"
                    /\ inflight' = [inflight EXCEPT ![h] = {}]
                    /\ stage' = [stage EXCEPT ![h] =
                        IF Removed = "ignore-failure" THEN "DONE" ELSE "FAILED"]
                    /\ UNCHANGED <<issued, pending, durable>>

Finish(h) == FinishSuccess(h) \/ FinishFailure(h)
Next == \E h \in Harts: Clean(h) \/ BeginFence(h) \/ Finish(h)
Spec == Init /\ [][Next]_vars
        /\ (\A h \in Harts: WF_vars(BeginFence(h)) /\ WF_vars(Finish(h)))

TypeOK == /\ issued \subseteq Harts /\ pending \subseteq issued
          /\ durable \subseteq issued
          /\ inflight \in [Harts -> SUBSET Harts]
          /\ stage \in [Harts -> {"IDLE", "DRAINING", "DONE", "FAILED"}]
NoEarlySuccessfulFence == \A h \in issued: stage[h] = "DONE" => h \in durable
Completes == <> (\A h \in Harts: stage[h] \in {"DONE", "FAILED"})
=============================================================================
