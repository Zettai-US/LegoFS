----------------------- MODULE CatalogGrantProgress -----------------------
EXTENDS Naturals, TLC
CONSTANT Removed
VARIABLES grant, pending, rootsWritten, peerPublished, catalogChanging,
          reader, admission, staleRead, barrier
vars == <<grant, pending, rootsWritten, peerPublished, catalogChanging,
          reader, admission, staleRead, barrier>>

\* A pending grant for B collides with an in-progress catalog retirement of A.
\* A peer already owns a published B lane. The captured reader predates A's
\* retirement and must relinquish its admission before awaiting a fresh view.
Init == /\ grant = "RESERVED" /\ pending = TRUE /\ rootsWritten = FALSE
        /\ peerPublished = TRUE /\ catalogChanging = TRUE
        /\ reader = "CAPTURED" /\ admission = TRUE /\ staleRead = FALSE
        /\ barrier = "REQUESTED"

RejectGrant ==
    /\ grant = "RESERVED" /\ catalogChanging
    /\ grant' = "REJECTED"
    /\ rootsWritten' = (Removed = "prepublication-check")
    /\ UNCHANGED <<pending, peerPublished, catalogChanging, reader,
                    admission, staleRead, barrier>>
CancelExactPending ==
    /\ grant = "REJECTED" /\ Removed # "pending-cancel"
    /\ grant' = "CANCELED" /\ pending' = FALSE
    /\ peerPublished' = (Removed # "exact-cancel")
    /\ UNCHANGED <<rootsWritten, catalogChanging, reader, admission,
                    staleRead, barrier>>
ObserveChanging ==
    /\ reader = "CAPTURED" /\ catalogChanging
    /\ reader' = "WAITING"
    /\ admission' = (Removed = "release-admission")
    /\ UNCHANGED <<grant, pending, rootsWritten, peerPublished,
                    catalogChanging, staleRead, barrier>>
FinishCatalogRetirement ==
    /\ catalogChanging /\ ~admission
    \* Preserve the observed failing interleaving: rejection occurred before
    \* the unrelated colliding catalog entry finished its grace period.
    /\ grant # "RESERVED"
    /\ catalogChanging' = FALSE
    /\ UNCHANGED <<grant, pending, rootsWritten, peerPublished, reader,
                    admission, staleRead, barrier>>
FreshRead ==
    /\ reader = "WAITING"
    /\ (~catalogChanging \/ Removed = "readiness-check")
    /\ reader' = "DONE" /\ staleRead' = catalogChanging
    /\ UNCHANGED <<grant, pending, rootsWritten, peerPublished,
                    catalogChanging, admission, barrier>>
BeginBarrier ==
    /\ barrier = "REQUESTED" /\ grant # "RESERVED"
    /\ ~pending /\ ~catalogChanging
    /\ barrier' = "CLOSING"
    /\ UNCHANGED <<grant, pending, rootsWritten, peerPublished,
                    catalogChanging, reader, admission, staleRead>>
FinishBarrier ==
    /\ barrier = "CLOSING" /\ ~admission
    /\ barrier' = "DONE"
    /\ UNCHANGED <<grant, pending, rootsWritten, peerPublished,
                    catalogChanging, reader, admission, staleRead>>
ReplacementGrant ==
    /\ grant = "CANCELED" /\ barrier = "DONE"
    /\ grant' = "PUBLISHED" /\ rootsWritten' = TRUE
    /\ UNCHANGED <<pending, peerPublished, catalogChanging, reader,
                    admission, staleRead, barrier>>
Next == RejectGrant \/ CancelExactPending \/ ObserveChanging
        \/ FinishCatalogRetirement \/ FreshRead \/ BeginBarrier
        \/ FinishBarrier \/ ReplacementGrant
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(RejectGrant) /\ WF_vars(CancelExactPending)
        /\ WF_vars(ObserveChanging) /\ WF_vars(FinishCatalogRetirement)
        /\ WF_vars(FreshRead) /\ WF_vars(BeginBarrier)
        /\ WF_vars(FinishBarrier) /\ WF_vars(ReplacementGrant)
NoPrematurePublication == rootsWritten => grant = "PUBLISHED"
NoLostPeer == peerPublished
NoStaleRead == ~staleRead
Completes == <>(grant = "PUBLISHED" /\ reader = "DONE" /\ barrier = "DONE")
=============================================================================
