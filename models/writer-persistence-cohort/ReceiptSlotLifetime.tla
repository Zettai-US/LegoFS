------------------------- MODULE ReceiptSlotLifetime -------------------------
EXTENDS Naturals
CONSTANTS Route, Removed
VARIABLES durable, cellValid, cached, pc, observedCell, result
vars == <<durable, cellValid, cached, pc, observedCell, result>>
Init == /\ durable = FALSE /\ cellValid = TRUE /\ cached = TRUE
        /\ pc = 0 /\ observedCell = TRUE /\ result = "pending"
CompleteAuthority == /\ ~durable /\ durable' = TRUE
                     /\ UNCHANGED <<cellValid, cached, pc, observedCell, result>>
Reuse == /\ durable /\ cellValid /\ cellValid' = FALSE
         /\ UNCHANGED <<durable, cached, pc, observedCell, result>>
Evict == /\ cached /\ cached' = FALSE
         /\ UNCHANGED <<durable, cellValid, pc, observedCell, result>>
Begin == /\ pc = 0
         /\ IF Route = "command"
               THEN /\ pc' = 3
                    /\ result' = IF Removed = "cache-lifetime" /\ ~cached
                                     THEN "error" ELSE "command"
               ELSE IF durable /\ Removed # "ignore-durable"
                    THEN /\ pc' = 3 /\ result' = "no-proof"
                    ELSE /\ pc' = 1 /\ UNCHANGED result
         /\ UNCHANGED <<durable, cellValid, cached, observedCell>>
ReadCell == /\ pc = 1 /\ pc' = 2 /\ observedCell' = cellValid
            /\ UNCHANGED <<durable, cellValid, cached, result>>
Finish == /\ pc = 2 /\ pc' = 3
          /\ result' = IF durable /\ Removed # "missing-d-recheck" /\ Removed # "ignore-durable"
                       THEN "no-proof"
                       ELSE IF observedCell THEN "required" ELSE "error"
          /\ UNCHANGED <<durable, cellValid, cached, observedCell>>
Worker == Begin \/ ReadCell \/ Finish
Next == CompleteAuthority \/ Reuse \/ Evict \/ Worker
Spec == Init /\ [][Next]_vars /\ WF_vars(Worker)
NoSpuriousError == result # "error"
NoUnprovenCompletion == result # "no-proof" \/ durable
Completes == <>(pc = 3)
=============================================================================
