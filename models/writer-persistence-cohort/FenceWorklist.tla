------------------------- MODULE FenceWorklist -------------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANT Removed
Slots == 1..3
VARIABLES local, indexed, safe, phase, captured, visits
vars == <<local, indexed, safe, phase, captured, visits>>
Init == /\ local = [s \in Slots |-> "I"] /\ indexed = {}
        /\ safe = Slots /\ phase = "IDLE" /\ captured = {} /\ visits = 0

Grant(s) == /\ phase = "IDLE" \/ (Removed = "operation-lock" /\ phase = "DRAIN")
            /\ local[s] # "M"
            /\ local' = [local EXCEPT ![s] = "M"]
            /\ indexed' = IF Removed = "grant-index" THEN indexed ELSE indexed \cup {s}
            /\ safe' = safe \ {s}
            /\ UNCHANGED <<phase, captured, visits>>

Snoop(s) == /\ local[s] = "M"
            /\ local' = [local EXCEPT ![s] = "S"]
            /\ indexed' = IF Removed = "snoop-index" THEN indexed ELSE indexed \ {s}
            /\ safe' = safe \cup {s}
            /\ UNCHANGED <<phase, captured, visits>>

Begin == /\ phase = "IDLE" /\ phase' = "DRAIN"
         /\ captured' = {s \in Slots : local[s] = "M"}
         /\ UNCHANGED <<local, indexed, safe, visits>>

Release(s) == /\ phase = "DRAIN" /\ s \in indexed
              /\ local' = [local EXCEPT ![s] = "I"]
              /\ indexed' = indexed \ {s}
              /\ safe' = IF Removed = "release-persist" THEN safe ELSE safe \cup {s}
              /\ visits' = visits + 1
              /\ UNCHANGED <<phase, captured>>

Finish == /\ phase = "DRAIN" /\ indexed = {} /\ phase' = "DONE"
          /\ UNCHANGED <<local, indexed, safe, captured, visits>>
Work == \E s \in Slots : Release(s)
Next == Begin \/ Work \/ Finish \/ (\E s \in Slots : Grant(s) \/ Snoop(s))
Spec == /\ Init /\ [][Next]_vars /\ WF_vars(Begin) /\ WF_vars(Work) /\ WF_vars(Finish)
IndexExact == indexed = {s \in Slots : local[s] = "M"}
NoLostDirty == \A s \in Slots : local[s] # "M" => s \in safe
BoundedWork == phase # "IDLE" =>
              /\ indexed \subseteq captured /\ visits <= Cardinality(captured)
CompletionClosed == phase = "DONE" => indexed = {} /\ safe = Slots
Completes == <>(phase = "DONE")
=============================================================================
