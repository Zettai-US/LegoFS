-------------------------- MODULE RootVisibilityCut --------------------------
EXTENDS Naturals, TLC
CONSTANTS Removed, ReadKey
VARIABLES rootCut, writer, changedVersion, reader, capturedCut,
          capturedVersion, acceptedVersion, acceptedCut
vars == <<rootCut, writer, changedVersion, reader, capturedCut,
          capturedVersion, acceptedVersion, acceptedCut>>
\* The writer is already preparing key B. The incarnation descriptor and A
\* are unchanged. Pausing this writer must not close reads of stable key A.
Init == /\ rootCut = (IF Removed = "odd-window" THEN 3 ELSE 2)
        /\ writer = "PREPARING" /\ changedVersion = 4
        /\ reader = "START" /\ capturedCut = 0 /\ capturedVersion = 0
        /\ acceptedVersion = 0 /\ acceptedCut = 0
PublishCut ==
    /\ (ReadKey = "B" \/ Removed = "final-cut") /\ writer = "PREPARING"
    /\ rootCut' = 4 /\ writer' = "DONE"
    /\ UNCHANGED <<changedVersion, reader, capturedCut, capturedVersion,
                    acceptedVersion, acceptedCut>>
LoadRoot ==
    /\ reader = "START" /\ rootCut % 2 = 0
    /\ capturedCut' = rootCut /\ reader' = "RECORD"
    /\ UNCHANGED <<rootCut, writer, changedVersion, capturedVersion,
                    acceptedVersion, acceptedCut>>
LoadRecord ==
    /\ reader = "RECORD"
    /\ capturedVersion' = IF ReadKey = "A" THEN 2 ELSE changedVersion
    /\ reader' = "VALIDATE"
    /\ UNCHANGED <<rootCut, writer, changedVersion, capturedCut,
                    acceptedVersion, acceptedCut>>
Valid == (capturedVersion <= capturedCut \/ Removed = "future-guard")
         /\ (capturedCut = rootCut \/ Removed = "final-cut")
Validate ==
    /\ reader = "VALIDATE"
    /\ IF Valid
       THEN /\ reader' = "DONE" /\ acceptedVersion' = capturedVersion
            /\ acceptedCut' = rootCut
       ELSE /\ reader' = "START"
            /\ UNCHANGED <<acceptedVersion, acceptedCut>>
    /\ UNCHANGED <<rootCut, writer, changedVersion, capturedCut, capturedVersion>>
Next == PublishCut \/ LoadRoot \/ LoadRecord \/ Validate
Spec == Init /\ [][Next]_vars /\ WF_vars(PublishCut)
        /\ WF_vars(LoadRoot) /\ WF_vars(LoadRecord) /\ WF_vars(Validate)
NoFutureRecord == reader = "DONE" => acceptedVersion <= capturedCut
ConsistentCut == reader = "DONE" => acceptedCut = capturedCut
Completes == <>(reader = "DONE")
=============================================================================
