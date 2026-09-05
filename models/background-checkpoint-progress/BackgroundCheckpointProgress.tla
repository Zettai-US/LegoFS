---------------- MODULE BackgroundCheckpointProgress ----------------
EXTENDS Integers, Naturals, TLC

CONSTANTS EnabledFeatures, CohortSize

FeatureUniverse == {"NONBLOCKING_BACKGROUND_CHECKPOINT"}
Has(feature) == feature \in EnabledFeatures

StorageStates == {"FREE", "COMMIT", "CHECKPOINT"}
CheckpointStates == {"IDLE", "SKIPPED", "WAIT_D", "WRITE", "DONE"}

VARIABLES visible, durable, commits, sealed, receipts,
          responsePending, storage, checkpoint, checkpointTarget

vars == <<visible, durable, commits, sealed, receipts,
          responsePending, storage, checkpoint, checkpointTarget>>

Init ==
    /\ EnabledFeatures \subseteq FeatureUniverse
    /\ CohortSize = 2
    /\ visible = 0
    /\ durable = 0
    /\ commits = 0
    /\ sealed = 0
    /\ receipts = 0
    /\ responsePending = FALSE
    /\ storage = "FREE"
    /\ checkpoint = "IDLE"
    /\ checkpointTarget = 0

SubmitCommit ==
    /\ storage = "FREE"
    /\ commits < CohortSize
    /\ ~responsePending
    /\ storage' = "COMMIT"
    /\ UNCHANGED <<visible, durable, commits, sealed, receipts,
                    responsePending, checkpoint, checkpointTarget>>

FinishCommit ==
    /\ storage = "COMMIT"
    /\ storage' = "FREE"
    /\ visible' = visible + 1
    /\ commits' = commits + 1
    /\ responsePending' = TRUE
    /\ UNCHANGED <<durable, sealed, receipts, checkpoint, checkpointTarget>>

DeliverCommitResponse ==
    /\ responsePending
    /\ responsePending' = FALSE
    /\ sealed' = sealed + 1
    /\ UNCHANGED <<visible, durable, commits, receipts,
                    storage, checkpoint, checkpointTarget>>

StartCheckpointWithOpenCut ==
    /\ checkpoint = "IDLE"
    /\ storage = "FREE"
    /\ visible > durable
    /\ IF Has("NONBLOCKING_BACKGROUND_CHECKPOINT")
          THEN /\ checkpoint' = "SKIPPED"
               /\ storage' = storage
          ELSE /\ checkpoint' = "WAIT_D"
               /\ storage' = "CHECKPOINT"
    /\ checkpointTarget' = visible
    /\ UNCHANGED <<visible, durable, commits, sealed, receipts, responsePending>>

RetrySkippedCheckpoint ==
    /\ checkpoint = "SKIPPED"
    /\ checkpoint' = "IDLE"
    /\ UNCHANGED <<visible, durable, commits, sealed, receipts,
                    responsePending, storage, checkpointTarget>>

FlushReceiptCohort ==
    /\ sealed = CohortSize
    /\ receipts < sealed
    /\ receipts' = sealed
    /\ UNCHANGED <<visible, durable, commits, sealed,
                    responsePending, storage, checkpoint, checkpointTarget>>

AdvanceDurablePrefix ==
    /\ receipts > durable
    /\ durable' = receipts
    /\ UNCHANGED <<visible, commits, sealed, receipts,
                    responsePending, storage, checkpoint, checkpointTarget>>

FinishCheckpointWait ==
    /\ checkpoint = "WAIT_D"
    /\ durable >= checkpointTarget
    /\ checkpoint' = "WRITE"
    /\ UNCHANGED <<visible, durable, commits, sealed, receipts,
                    responsePending, storage, checkpointTarget>>

StartClosedCutCheckpoint ==
    /\ checkpoint = "IDLE"
    /\ storage = "FREE"
    /\ visible = durable
    /\ visible = CohortSize
    /\ storage' = "CHECKPOINT"
    /\ checkpoint' = "WRITE"
    /\ checkpointTarget' = visible
    /\ UNCHANGED <<visible, durable, commits, sealed, receipts, responsePending>>

FinishCheckpointWrite ==
    /\ checkpoint = "WRITE"
    /\ storage = "CHECKPOINT"
    /\ checkpoint' = "DONE"
    /\ storage' = "FREE"
    /\ UNCHANGED <<visible, durable, commits, sealed, receipts,
                    responsePending, checkpointTarget>>

Terminal ==
    /\ checkpoint = "DONE"
    /\ UNCHANGED vars

Next ==
    \/ SubmitCommit
    \/ FinishCommit
    \/ DeliverCommitResponse
    \/ StartCheckpointWithOpenCut
    \/ RetrySkippedCheckpoint
    \/ FlushReceiptCohort
    \/ AdvanceDurablePrefix
    \/ FinishCheckpointWait
    \/ StartClosedCutCheckpoint
    \/ FinishCheckpointWrite
    \/ Terminal

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(SubmitCommit)
    /\ WF_vars(FinishCommit)
    /\ WF_vars(DeliverCommitResponse)
    /\ WF_vars(RetrySkippedCheckpoint)
    /\ WF_vars(FlushReceiptCohort)
    /\ WF_vars(AdvanceDurablePrefix)
    /\ WF_vars(FinishCheckpointWait)
    /\ WF_vars(StartClosedCutCheckpoint)
    /\ WF_vars(FinishCheckpointWrite)

TypeOK ==
    /\ visible \in 0..CohortSize
    /\ durable \in 0..CohortSize
    /\ commits \in 0..CohortSize
    /\ sealed \in 0..CohortSize
    /\ receipts \in 0..CohortSize
    /\ responsePending \in BOOLEAN
    /\ storage \in StorageStates
    /\ checkpoint \in CheckpointStates
    /\ checkpointTarget \in 0..CohortSize

DurabilityIsPrefix == durable <= receipts /\ receipts <= sealed /\ sealed <= visible
CheckpointWritesClosedCut == checkpoint \in {"WRITE", "DONE"} => durable >= checkpointTarget
EventuallyCheckpointed == <>(checkpoint = "DONE" /\ durable = CohortSize)

=====================================================================
