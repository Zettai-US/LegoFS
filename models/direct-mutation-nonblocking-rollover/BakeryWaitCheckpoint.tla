----------------------- MODULE BakeryWaitCheckpoint -----------------------
EXTENDS Naturals, TLC
CONSTANT Removed
VARIABLES phase, peerHeld, ownTicket, gateValid, work, fault
vars == <<phase, peerHeld, ownTicket, gateValid, work, fault>>
Quantum == 2
\* A live peer has bakery ticket 1, this waiter has ticket 2. Choosing is
\* complete. Scope: waiting/checkpoint semantics, not a full bakery proof.
Init == /\ phase = "WAITING" /\ peerHeld = TRUE /\ ownTicket = 2
        /\ gateValid = TRUE /\ work = 0 /\ fault = FALSE

Observe == /\ phase = "WAITING" /\ peerHeld
           /\ (work < Quantum \/ Removed = "checkpoint")
           /\ work' = work + 1
           /\ UNCHANGED <<phase, peerHeld, ownTicket, gateValid, fault>>

Checkpoint == /\ phase = "WAITING" /\ work = Quantum
              /\ work' = 0
              /\ IF Removed = "old-budget"
                    THEN /\ phase' = "CANCELED" /\ fault' = TRUE /\ ownTicket' = 0
                    ELSE IF Removed = "timeout-entry"
                            THEN /\ phase' = "GRANTED" /\ UNCHANGED <<fault, ownTicket>>
                            ELSE IF ~gateValid /\ Removed # "gate-check"
                                    THEN /\ phase' = "CANCELED" /\ UNCHANGED fault
                                         /\ ownTicket' = IF Removed = "cleanup" THEN ownTicket ELSE 0
                                    ELSE /\ UNCHANGED <<phase, fault>>
                                         /\ ownTicket' = IF Removed = "retain-ticket" THEN 0 ELSE ownTicket
              /\ UNCHANGED <<peerHeld, gateValid>>

ReleasePeer == /\ peerHeld /\ peerHeld' = FALSE
               /\ UNCHANGED <<phase, ownTicket, gateValid, work, fault>>
Invalidate == /\ phase = "WAITING" /\ gateValid /\ gateValid' = FALSE
              /\ UNCHANGED <<phase, peerHeld, ownTicket, work, fault>>

Enter == /\ phase = "WAITING" /\ ~peerHeld
         /\ IF gateValid \/ Removed = "gate-check"
               THEN /\ phase' = "GRANTED" /\ UNCHANGED ownTicket
               ELSE /\ phase' = "CANCELED"
                    /\ ownTicket' = IF Removed = "cleanup" THEN ownTicket ELSE 0
         /\ UNCHANGED <<peerHeld, gateValid, work, fault>>
Finish == /\ phase = "GRANTED" /\ phase' = "DONE" /\ ownTicket' = 0
          /\ UNCHANGED <<peerHeld, gateValid, work, fault>>

Next == Observe \/ Checkpoint \/ ReleasePeer \/ Invalidate \/ Enter \/ Finish
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(Observe) /\ WF_vars(Checkpoint) /\ WF_vars(ReleasePeer)
        /\ WF_vars(Enter) /\ WF_vars(Finish)
TypeOK == /\ phase \in {"WAITING", "GRANTED", "CANCELED", "DONE"}
          /\ peerHeld \in BOOLEAN /\ ownTicket \in {0, 2}
          /\ gateValid \in BOOLEAN /\ work \in 0..3 /\ fault \in BOOLEAN
NoFalseFailure == ~fault
MutualExclusion == phase = "GRANTED" => ~peerHeld
NoStaleAdmission == phase = "GRANTED" => gateValid
RetainPriority == phase = "WAITING" => ownTicket = 2
NoLeakedTicket == phase \in {"CANCELED", "DONE"} => ownTicket = 0
BoundedPolling == work <= Quantum
Completes == <>(phase \in {"CANCELED", "DONE"})
=============================================================================
