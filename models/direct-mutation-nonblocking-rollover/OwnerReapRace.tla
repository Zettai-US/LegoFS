------------------------- MODULE OwnerReapRace -------------------------
EXTENDS Naturals, TLC
CONSTANT Removed
VARIABLES lane, owner, pinned, selected, durable, grace, falseFailure, unsafeReuse
vars == <<lane, owner, pinned, selected, durable, grace, falseFailure, unsafeReuse>>
Init == /\ lane = "REVOKED" /\ owner = "CAPTURE" /\ pinned = FALSE
        /\ selected = FALSE /\ durable = FALSE /\ grace = FALSE
        /\ falseFailure = FALSE /\ unsafeReuse = FALSE
CloseD == /\ ~durable /\ durable' = TRUE
          /\ UNCHANGED <<lane, owner, pinned, selected, grace, falseFailure, unsafeReuse>>
CloseGrace == /\ ~grace /\ grace' = TRUE
              /\ UNCHANGED <<lane, owner, pinned, selected, durable, falseFailure, unsafeReuse>>
Capture == /\ owner = "CAPTURE" /\ owner' = "LOCK"
           /\ selected' = (lane = "REVOKED")
           /\ UNCHANGED <<lane, pinned, durable, grace, falseFailure, unsafeReuse>>
Lock == /\ owner = "LOCK" /\ owner' = "INSPECT" /\ pinned' = TRUE
        /\ selected' = IF Removed = "recapture" THEN selected ELSE lane = "REVOKED"
        /\ UNCHANGED <<lane, durable, grace, falseFailure, unsafeReuse>>
Inspect == /\ owner = "INSPECT" /\ durable
           /\ owner' = "DONE" /\ pinned' = FALSE
           /\ falseFailure' = (selected /\ lane # "REVOKED")
           /\ UNCHANGED <<lane, selected, durable, grace, unsafeReuse>>
Reap == /\ lane = "REVOKED"
        /\ (~pinned \/ Removed = "pin")
        /\ ((durable /\ grace) \/ Removed = "reuse-proof")
        /\ lane' = "RETIRED"
        /\ unsafeReuse' = ~(durable /\ grace)
        /\ UNCHANGED <<owner, pinned, selected, durable, grace, falseFailure>>
Reassign == /\ lane = "RETIRED" /\ lane' = "OTHER_REQUESTER"
            /\ UNCHANGED <<owner, pinned, selected, durable, grace, falseFailure, unsafeReuse>>
Next == CloseD \/ CloseGrace \/ Capture \/ Lock \/ Inspect \/ Reap \/ Reassign
Spec == /\ Init /\ [][Next]_vars /\ WF_vars(CloseD) /\ WF_vars(CloseGrace)
        /\ WF_vars(Capture) /\ WF_vars(Lock) /\ WF_vars(Inspect)
NoFalseFailure == ~falseFailure
NoUnsafeReuse == ~unsafeReuse
Completes == <>(owner = "DONE")
=============================================================================
