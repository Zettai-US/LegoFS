-------------------- MODULE WriterMappingAccess --------------------
EXTENDS Naturals, TLC
CONSTANT StableProtection
VARIABLES cleanState, blocks, changing, changed, fault
vars == <<cleanState, blocks, changing, changed, fault>>

Init == /\ cleanState = "WAIT"
        /\ blocks = 0
        /\ changing = FALSE
        /\ changed = FALSE
        /\ fault = FALSE

StartClean == /\ cleanState = "WAIT"
              /\ ~changing
              /\ cleanState' = "CLEANING"
              /\ UNCHANGED <<blocks, changing, changed, fault>>

CleanBlock == /\ cleanState = "CLEANING"
              /\ blocks < 3
              /\ blocks' = blocks + 1
              /\ fault' = (fault \/ changing)
              /\ UNCHANGED <<cleanState, changing, changed>>

FinishClean == /\ cleanState = "CLEANING"
               /\ blocks = 3
               /\ cleanState' = "DONE"
               /\ UNCHANGED <<blocks, changing, changed, fault>>

\* Another cell in this owner-exclusive segment changes the whole VMA's
\* protection. Model its page-table update as an interval, not an atomic
\* always-accessible switch between R and RW. A CBO can fault in that interval.
StartProtect == /\ ~changing /\ ~changed
                /\ IF StableProtection THEN cleanState # "CLEANING" ELSE TRUE
                /\ changing' = TRUE
                /\ UNCHANGED <<cleanState, blocks, changed, fault>>

FinishProtect == /\ changing
                 /\ changing' = FALSE
                 /\ changed' = TRUE
                 /\ UNCHANGED <<cleanState, blocks, fault>>

Next == StartClean \/ CleanBlock \/ FinishClean \/ StartProtect \/ FinishProtect
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(StartClean) /\ WF_vars(CleanBlock) /\ WF_vars(FinishClean)
        /\ WF_vars(StartProtect) /\ WF_vars(FinishProtect)
TypeOK == /\ cleanState \in {"WAIT", "CLEANING", "DONE"}
          /\ blocks \in 0..3
          /\ changing \in BOOLEAN /\ changed \in BOOLEAN /\ fault \in BOOLEAN
CleanAccessNeverFaults == ~fault
BothWorkersComplete == <>(cleanState = "DONE" /\ changed)
=============================================================================
