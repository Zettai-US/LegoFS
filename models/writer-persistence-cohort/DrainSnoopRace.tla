----------------------- MODULE DrainSnoopRace -----------------------
EXTENDS Naturals, TLC
CONSTANT RetryDowngradedHolder
VARIABLES phase, local, holder, epoch, snapshotEpoch, dataSafe, fault, requests
vars == <<phase, local, holder, epoch, snapshotEpoch, dataSafe, fault, requests>>

\* Diagnostic abstraction of an ordinary FENCE draining an unrelated dirty
\* control line after a payload CBO. No application protocol violation is
\* required: a remote reader is allowed to request the control line.
Init == /\ phase = "PENDING"
        /\ local = "M" /\ holder = TRUE /\ epoch = 5 /\ snapshotEpoch = 0
        /\ dataSafe = FALSE /\ fault = FALSE
        /\ requests = 0

Snapshot == /\ phase = "PENDING"
            /\ phase' = "PUTM_SENT" /\ snapshotEpoch' = epoch
            /\ requests' = 1
            /\ UNCHANGED <<local, holder, epoch, dataSafe, fault>>

\* The snoop wins the directory lock; it returns the dirty bytes and leaves
\* this endpoint a clean SHARED holder at a newer epoch.
Downgrade == /\ phase = "PUTM_SENT" /\ local = "M"
             /\ local' = "S" /\ epoch' = epoch + 1 /\ dataSafe' = TRUE
             /\ UNCHANGED <<phase, holder, snapshotEpoch, fault, requests>>

Invalidate == /\ phase \in {"PUTM_SENT", "PUTS_RETRY"} /\ local # "I"
              /\ local' = "I" /\ holder' = FALSE /\ epoch' = epoch + 1
              /\ dataSafe' = TRUE
              /\ UNCHANGED <<phase, snapshotEpoch, fault, requests>>

Reply == /\ phase = "PUTM_SENT"
         /\ IF local \in {"M", "I"}
               THEN /\ phase' = "DONE" /\ local' = "I" /\ holder' = FALSE
                    /\ dataSafe' = TRUE /\ UNCHANGED <<fault, requests>>
               ELSE /\ UNCHANGED <<local, holder, dataSafe>>
                    /\ IF RetryDowngradedHolder /\ local = "S"
                              /\ epoch > snapshotEpoch /\ dataSafe
                          THEN /\ phase' = "PUTS_RETRY" /\ requests' = 2
                               /\ UNCHANGED fault
                          ELSE /\ phase' = "DONE" /\ fault' = TRUE
                               /\ UNCHANGED requests
         /\ UNCHANGED <<epoch, snapshotEpoch>>

\* Merely suppressing INVALID_STATE and discarding local S is NOT a fix:
\* the directory would still track this holder. A valid completion must
\* retain the clean holder or complete its proper release. Model the latter.
ReleaseShared == /\ phase = "PUTS_RETRY" /\ local \in {"S", "I"}
                 /\ phase' = "DONE" /\ local' = "I" /\ holder' = FALSE
                 /\ UNCHANGED <<epoch, snapshotEpoch, dataSafe, fault, requests>>

Next == Snapshot \/ Downgrade \/ Invalidate \/ Reply \/ ReleaseShared
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(Snapshot) /\ WF_vars(Reply) /\ WF_vars(ReleaseShared)
TypeOK == /\ phase \in {"PENDING", "PUTM_SENT", "PUTS_RETRY", "DONE"}
          /\ local \in {"M", "S", "I"} /\ epoch \in 5..7
          /\ snapshotEpoch \in {0, 5} /\ holder \in BOOLEAN
          /\ dataSafe \in BOOLEAN /\ fault \in BOOLEAN
          /\ requests \in 0..2
BoundedReleaseWork == requests <= 2
NoSpuriousFault == ~fault
NoDirtyLoss == (local = "I" => dataSafe)
HolderAgreement == (holder <=> local # "I")
DrainCompletes == <>(phase = "DONE")
=============================================================================
