--------------------------- MODULE CowRetirement ---------------------------
EXTENDS Naturals, TLC
CONSTANT Removed
VARIABLES cow, cleaned, receipt, captured, logged, completed, packedReady,
          reader, retired, remaining, work
vars == <<cow, cleaned, receipt, captured, logged, completed, packedReady,
          reader, retired, remaining, work>>
Init == /\ cow = FALSE /\ cleaned = FALSE /\ receipt = FALSE
        /\ captured = 0 /\ logged = 0 /\ completed = 0
        /\ packedReady = FALSE /\ reader = TRUE /\ retired = FALSE
        /\ remaining = 3 /\ work = 0
\* Old generation is V at epoch 1. New payload is materialized/persisted
\* independently; its publication and old generation retirement are epoch 2.
Cow == /\ ~cow /\ (Removed # "join-old-prefix" \/ completed >= 1)
       /\ cow' = TRUE
       /\ UNCHANGED <<cleaned, receipt, captured, logged, completed, packedReady,
                       reader, retired, remaining, work>>
Clean == /\ ~cleaned /\ cleaned' = TRUE
         /\ UNCHANGED <<cow, receipt, captured, logged, completed, packedReady,
                         reader, retired, remaining, work>>
\* The calling application cannot flush the old receipt until COW replies.
Receipt == /\ cow /\ cleaned /\ ~receipt /\ receipt' = TRUE
           /\ UNCHANGED <<cow, cleaned, captured, logged, completed, packedReady,
                           reader, retired, remaining, work>>
Capture == /\ captured = 0 /\ completed < (IF cow THEN 2 ELSE 1)
           /\ captured' = IF cow THEN 2 ELSE 1
           /\ UNCHANGED <<cow, cleaned, receipt, logged, completed, packedReady,
                           reader, retired, remaining, work>>
Append == /\ captured > logged
          /\ (receipt \/ Removed = "omit-receipt")
          /\ logged' = captured
          /\ UNCHANGED <<cow, cleaned, receipt, captured, completed, packedReady,
                          reader, retired, remaining, work>>
Complete == /\ logged > completed /\ completed' = logged
            /\ packedReady' = TRUE /\ captured' = 0
            /\ UNCHANGED <<cow, cleaned, receipt, logged, reader, retired,
                            remaining, work>>
Unmap == /\ reader /\ reader' = FALSE
         /\ UNCHANGED <<cow, cleaned, receipt, captured, logged, completed,
                         packedReady, retired, remaining, work>>
Reap == /\ cow /\ remaining > 0
        /\ (IF Removed = "append-is-completion" THEN logged ELSE completed)
              >= (IF Removed = "old-cut-releases-new-retirement" THEN 1 ELSE 2)
        /\ (~reader \/ Removed = "omit-grace")
        /\ LET n == IF Removed = "unbounded-reap" THEN remaining
                    ELSE IF remaining > 2 THEN 2 ELSE remaining
           IN /\ remaining' = remaining - n /\ work' = n
        /\ retired' = TRUE
        /\ UNCHANGED <<cow, cleaned, receipt, captured, logged, completed,
                        packedReady, reader>>
Next == Cow \/ Clean \/ Receipt \/ Capture \/ Append \/ Complete \/ Unmap \/ Reap
Spec == Init /\ [][Next]_vars /\ WF_vars(Cow) /\ WF_vars(Clean)
        /\ WF_vars(Receipt) /\ WF_vars(Capture) /\ WF_vars(Append)
        /\ WF_vars(Complete) /\ WF_vars(Unmap) /\ WF_vars(Reap)
TypeOK == /\ cow \in BOOLEAN /\ cleaned \in BOOLEAN /\ receipt \in BOOLEAN
          /\ captured \in 0..2 /\ logged \in 0..2 /\ completed \in 0..2
          /\ packedReady \in BOOLEAN /\ reader \in BOOLEAN /\ retired \in BOOLEAN
          /\ remaining \in 0..3 /\ work \in 0..3
NoFalseD == logged > 0 => receipt /\ cleaned
RetirementSafe == retired => completed >= 2 /\ packedReady /\ ~reader
BoundedWork == work <= 2
Completes == <>(cow /\ completed = 2 /\ remaining = 0)
=============================================================================
