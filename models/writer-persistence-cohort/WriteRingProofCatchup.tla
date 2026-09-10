------------------------- MODULE WriteRingProofCatchup -------------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS Removed, Scenario
VARIABLES v, a, d, p, slots, proofs, scanError
vars == <<v, a, d, p, slots, proofs, scanError>>
Depth == IF Scenario = "wrap" THEN 2 ELSE 3
Count == IF Scenario = "wrap" THEN 4 ELSE 3
Required == IF Scenario = "wrap" THEN {Count-1} ELSE {0,2}
Init == /\ v = 0 /\ a = 0 /\ d = 0 /\ p = 0
        /\ slots = [i \in 0..(Depth-1) |-> Count]
        /\ proofs = {} /\ scanError = FALSE
Publish == /\ v < Count /\ v-d < Depth
           /\ slots' = [slots EXCEPT ![v % Depth] = v]
           /\ v' = v+1 /\ UNCHANGED <<a, d, p, proofs, scanError>>
Apply == /\ a < v /\ a' = a+1 /\ UNCHANGED <<v, d, p, slots, proofs, scanError>>
AuthorityComplete == /\ d < a /\ d \notin Required /\ d' = d+1
                     /\ UNCHANGED <<v, a, p, slots, proofs, scanError>>
Ready(i) == /\ i < a /\ slots[i % Depth] = i
            /\ (i \notin Required \/ i \in proofs)
Prefix(start) == CHOOSE stop \in start..v:
                   /\ \A i \in start..(stop-1): Ready(i)
                   /\ stop = v \/ ~Ready(stop)
Submit(i) == /\ i < a /\ i >= d /\ i \notin proofs
             /\ proofs' = proofs \cup {i}
             /\ UNCHANGED <<v, a, d, p, slots, scanError>>
\* Abstract the prefix scan after real proof publication, without a timeout.
Catchup == /\ proofs # {} /\ p < Count
           /\ LET start == IF Removed = "stale-proof-cursor" THEN p
                           ELSE IF p < d THEN d ELSE p
              IN p' = Prefix(start)
           /\ UNCHANGED <<v, a, d, slots, proofs, scanError>>
MixedPrefix == \E i \in d..(p-1): i \notin Required
Consume == /\ d < a /\ d \in Required /\ d < p /\ d \in proofs
           /\ ~(Removed = "reject-mixed-prefix" /\ MixedPrefix)
           /\ d' = d+1 /\ UNCHANGED <<v, a, p, slots, proofs, scanError>>
Scan == /\ ~scanError
        /\ (Removed = "strict-D-le-P" /\ d > p)
           \/ (~scanError /\ Removed = "reject-mixed-prefix" /\ d < p /\ MixedPrefix)
        /\ scanError' = TRUE /\ UNCHANGED <<v, a, d, p, slots, proofs>>
Next == Publish \/ Apply \/ AuthorityComplete \/ Catchup \/ Consume \/ Scan
        \/ (\E i \in Required: Submit(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Publish) /\ WF_vars(Apply)
        /\ (\A i \in Required: WF_vars(Submit(i))) /\ WF_vars(Catchup)
        /\ WF_vars(Consume) /\ WF_vars(AuthorityComplete) /\ WF_vars(Scan)
Safety == /\ 0 <= d /\ d <= a /\ a <= v /\ v <= Count
          /\ 0 <= p /\ p <= v /\ v-d <= Depth
          /\ proofs \subseteq Required
          /\ (\A i \in Required: i < d => i \in proofs)
NoSpuriousError == ~scanError
Completes == <>(d = Count)
=============================================================================
