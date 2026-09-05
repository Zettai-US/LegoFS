---------------------- MODULE ArenaGrantProgress ----------------------
EXTENDS Integers, Naturals, TLC

CONSTANTS EnabledFeatures, CommitCount

FeatureUniverse == {"DEPENDENCY_INDEPENDENT_GRANT_CUT"}
Has(feature) == feature \in EnabledFeatures

GrantStates == {"NONE", "REQUESTED", "WAIT_PAYLOAD_D", "DURABLE", "RETURNED"}
StorageStates == {"FREE", "COMMIT", "GRANT"}

VARIABLES visible, sealed, receipts, durable,
          commitActive, responsePending, grant, storage

vars == <<visible, sealed, receipts, durable,
          commitActive, responsePending, grant, storage>>

Init ==
    /\ EnabledFeatures \subseteq FeatureUniverse
    /\ CommitCount = 2
    /\ visible = 0
    /\ sealed = 0
    /\ receipts = 0
    /\ durable = 0
    /\ commitActive = FALSE
    /\ responsePending = FALSE
    /\ grant = "NONE"
    /\ storage = "FREE"

SubmitFirstCommit ==
    /\ visible = 0
    /\ storage = "FREE"
    /\ ~commitActive
    /\ storage' = "COMMIT"
    /\ commitActive' = TRUE
    /\ UNCHANGED <<visible, sealed, receipts, durable,
                    responsePending, grant>>

FinishCommit ==
    /\ storage = "COMMIT"
    /\ commitActive
    /\ visible < CommitCount
    /\ storage' = "FREE"
    /\ commitActive' = FALSE
    /\ responsePending' = TRUE
    /\ visible' = visible + 1
    /\ UNCHANGED <<sealed, receipts, durable, grant>>

DeliverCommitResponse ==
    /\ responsePending
    /\ responsePending' = FALSE
    /\ sealed' = sealed + 1
    /\ UNCHANGED <<visible, receipts, durable,
                    commitActive, grant, storage>>

RequestGrant ==
    /\ visible = 1
    /\ sealed = 1
    /\ grant = "NONE"
    /\ grant' = "REQUESTED"
    /\ UNCHANGED <<visible, sealed, receipts, durable,
                    commitActive, responsePending, storage>>

StartGrantCut ==
    /\ grant = "REQUESTED"
    /\ storage = "FREE"
    /\ storage' = "GRANT"
    /\ IF Has("DEPENDENCY_INDEPENDENT_GRANT_CUT")
          THEN grant' = "DURABLE"
          ELSE grant' = "WAIT_PAYLOAD_D"
    /\ UNCHANGED <<visible, sealed, receipts, durable,
                    commitActive, responsePending>>

FinishGrantCut ==
    /\ grant = "DURABLE"
    /\ storage = "GRANT"
    /\ grant' = "RETURNED"
    /\ storage' = "FREE"
    /\ UNCHANGED <<visible, sealed, receipts, durable,
                    commitActive, responsePending>>

FinishJoinedGrantCut ==
    /\ grant = "WAIT_PAYLOAD_D"
    /\ storage = "GRANT"
    /\ durable = visible
    /\ grant' = "RETURNED"
    /\ storage' = "FREE"
    /\ UNCHANGED <<visible, sealed, receipts, durable,
                    commitActive, responsePending>>

SubmitSecondCommit ==
    /\ grant = "RETURNED"
    /\ visible = 1
    /\ storage = "FREE"
    /\ ~commitActive
    /\ storage' = "COMMIT"
    /\ commitActive' = TRUE
    /\ UNCHANGED <<visible, sealed, receipts, durable,
                    responsePending, grant>>

FlushReceiptCohort ==
    /\ sealed = CommitCount
    /\ receipts < sealed
    /\ receipts' = sealed
    /\ UNCHANGED <<visible, sealed, durable, commitActive,
                    responsePending, grant, storage>>

AdvanceDurablePrefix ==
    /\ receipts > durable
    /\ durable' = receipts
    /\ UNCHANGED <<visible, sealed, receipts, commitActive,
                    responsePending, grant, storage>>

Terminal ==
    /\ grant = "RETURNED"
    /\ durable = CommitCount
    /\ UNCHANGED vars

Next ==
    \/ SubmitFirstCommit
    \/ FinishCommit
    \/ DeliverCommitResponse
    \/ RequestGrant
    \/ StartGrantCut
    \/ FinishGrantCut
    \/ FinishJoinedGrantCut
    \/ SubmitSecondCommit
    \/ FlushReceiptCohort
    \/ AdvanceDurablePrefix
    \/ Terminal

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(SubmitFirstCommit)
    /\ WF_vars(FinishCommit)
    /\ WF_vars(DeliverCommitResponse)
    /\ WF_vars(RequestGrant)
    /\ WF_vars(StartGrantCut)
    /\ WF_vars(FinishGrantCut)
    /\ WF_vars(FinishJoinedGrantCut)
    /\ WF_vars(SubmitSecondCommit)
    /\ WF_vars(FlushReceiptCohort)
    /\ WF_vars(AdvanceDurablePrefix)

TypeOK ==
    /\ visible \in 0..CommitCount
    /\ sealed \in 0..CommitCount
    /\ receipts \in 0..CommitCount
    /\ durable \in 0..CommitCount
    /\ commitActive \in BOOLEAN
    /\ responsePending \in BOOLEAN
    /\ grant \in GrantStates
    /\ storage \in StorageStates

DurabilityIsDependencyClosed == durable <= receipts /\ receipts <= sealed /\ sealed <= visible
ReturnedGrantIsRecoverable == grant = "RETURNED" => Has("DEPENDENCY_INDEPENDENT_GRANT_CUT") \/ durable = visible
EventuallyCompletes == <>(grant = "RETURNED" /\ durable = CommitCount)

======================================================================
