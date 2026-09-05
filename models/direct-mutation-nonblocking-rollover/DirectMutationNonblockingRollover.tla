-------------------- MODULE DirectMutationNonblockingRollover --------------------
EXTENDS Integers, Naturals, FiniteSets, TLC

CONSTANTS EnabledFeatures, RetryLimit, FreshLaneAvailable, PersistenceAvailable,
          LaneCapacity, BatchLimit, ForegroundLimit

FeatureUniverse == {
    "CAPACITY_SIGNAL",
    "APPLY_PREFIX",
    "CATALOG_CLOSE",
    "QSBR_GRACE",
    "FRESH_LANE_HANDOFF",
    "DURABLE_BEFORE_REUSE",
    "FRESH_GENERATION",
    "STATE_DRIVEN_BACKPRESSURE", "BOUNDED_BATCH", "BOUNDED_FOREGROUND",
    "WORKER_FAIRNESS"
}

Has(feature) == feature \in EnabledFeatures

OldPhases == {
    "EXHAUSTED", "APPLYING", "APPLIED", "CATALOG_CLOSED",
    "GRACED", "SEALED_PENDING_D", "D_CLOSED", "REUSABLE"
}
ClientStates == {"TRY", "WAIT", "SUCCESS", "EIO"}

VARIABLES oldPhase, client, retries, prefixApplied, prefixDurable,
          catalogOpen, readerActive, graceDone, oldDetached, oldReused,
          freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork

vars == <<oldPhase, client, retries, prefixApplied, prefixDurable,
          catalogOpen, readerActive, graceDone, oldDetached, oldReused,
          freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

Init ==
    /\ EnabledFeatures \subseteq FeatureUniverse
    /\ RetryLimit > 0
    /\ FreshLaneAvailable \in BOOLEAN
    /\ PersistenceAvailable \in BOOLEAN
    /\ LaneCapacity > BatchLimit
    /\ BatchLimit > ForegroundLimit
    /\ ForegroundLimit >= 0
    /\ oldPhase = "EXHAUSTED"
    /\ client = "TRY"
    /\ retries = 0
    /\ prefixApplied = FALSE
    /\ prefixDurable = FALSE
    /\ catalogOpen = TRUE
    /\ readerActive = TRUE
    /\ graceDone = FALSE
    /\ oldDetached = FALSE
    /\ oldReused = FALSE
    /\ freshActive = FALSE
    /\ freshGeneration = 1
    /\ applyWork = 0
    /\ workerBatchWork = 0
    /\ foregroundWork = 0

StartRollover ==
    /\ oldPhase = "EXHAUSTED"
    /\ client = "TRY"
    /\ Has("CAPACITY_SIGNAL")
    /\ oldPhase' = "APPLYING"
    /\ client' = "WAIT"
    /\ foregroundWork' = IF Has("BOUNDED_FOREGROUND") THEN 0 ELSE LaneCapacity
    /\ applyWork' = IF Has("BOUNDED_FOREGROUND") THEN applyWork ELSE LaneCapacity
    /\ UNCHANGED workerBatchWork
    /\ UNCHANGED <<retries, prefixApplied, prefixDurable, catalogOpen,
                    readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration>>

ReplayExhaustedLease ==
    /\ oldPhase = "EXHAUSTED"
    /\ client = "TRY"
    /\ ~Has("CAPACITY_SIGNAL")
    /\ client' =
          IF ~Has("STATE_DRIVEN_BACKPRESSURE") /\ retries = RetryLimit
          THEN "EIO"
          ELSE "WAIT"
    /\ retries' = IF retries < RetryLimit THEN retries + 1 ELSE retries
    /\ UNCHANGED <<oldPhase, prefixApplied, prefixDurable, catalogOpen,
                    readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

FinishApply ==
    /\ oldPhase = "APPLYING"
    /\ applyWork = LaneCapacity \/ ~Has("APPLY_PREFIX")
    /\ oldPhase' = "APPLIED"
    /\ prefixApplied' = Has("APPLY_PREFIX")
    /\ UNCHANGED <<client, retries, prefixDurable, catalogOpen,
                    readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

ApplyQuantum ==
    /\ oldPhase = "APPLYING"
    /\ applyWork < LaneCapacity
    /\ Has("APPLY_PREFIX")
    /\ LET remaining == LaneCapacity - applyWork
           budget == IF Has("BOUNDED_BATCH") THEN BatchLimit ELSE LaneCapacity
           work == IF remaining < budget THEN remaining ELSE budget
       IN /\ applyWork' = applyWork + work
          /\ workerBatchWork' = work
    /\ UNCHANGED <<oldPhase, client, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, foregroundWork>>

CloseCatalog ==
    /\ oldPhase = "APPLIED"
    /\ oldPhase' = "CATALOG_CLOSED"
    /\ catalogOpen' = IF Has("CATALOG_CLOSE") THEN FALSE ELSE catalogOpen
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

ReaderExit ==
    /\ oldPhase = "CATALOG_CLOSED"
    /\ readerActive
    /\ readerActive' = FALSE
    /\ UNCHANGED <<oldPhase, client, retries, prefixApplied, prefixDurable,
                    catalogOpen, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

FinishGrace ==
    /\ oldPhase = "CATALOG_CLOSED"
    /\ IF Has("QSBR_GRACE") THEN ~readerActive ELSE TRUE
    /\ oldPhase' = "GRACED"
    /\ graceDone' = Has("QSBR_GRACE")
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

DetachOld ==
    /\ oldPhase = "GRACED"
    /\ oldPhase' = "SEALED_PENDING_D"
    /\ oldDetached' = TRUE
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

GrantFresh ==
    /\ oldPhase = "SEALED_PENDING_D"
    /\ client \in {"TRY", "WAIT"}
    /\ FreshLaneAvailable
    /\ Has("FRESH_LANE_HANDOFF")
    /\ freshActive' = TRUE
    /\ freshGeneration' = IF Has("FRESH_GENERATION") THEN 2 ELSE 1
    /\ client' = "SUCCESS"
    /\ UNCHANGED <<oldPhase, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, oldDetached, oldReused, applyWork, workerBatchWork, foregroundWork>>

AdvanceDurable ==
    /\ oldPhase = "SEALED_PENDING_D"
    /\ PersistenceAvailable
    /\ oldPhase' = "D_CLOSED"
    /\ prefixDurable' = Has("DURABLE_BEFORE_REUSE") /\ prefixApplied
    /\ UNCHANGED <<client, retries, prefixApplied, catalogOpen,
                    readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

ReuseOld ==
    /\ oldPhase = "D_CLOSED"
    /\ oldPhase' = "REUSABLE"
    /\ oldReused' = TRUE
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, oldDetached,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

GrantReused ==
    /\ oldPhase = "REUSABLE"
    /\ client \in {"TRY", "WAIT"}
    /\ ~freshActive
    /\ freshActive' = TRUE
    /\ freshGeneration' = IF Has("FRESH_GENERATION") THEN 2 ELSE 1
    /\ client' = "SUCCESS"
    /\ UNCHANGED <<oldPhase, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, oldDetached, oldReused, applyWork, workerBatchWork, foregroundWork>>

WakeClient ==
    /\ client = "WAIT"
    /\ ~freshActive
    /\ client' = "TRY"
    /\ UNCHANGED <<oldPhase, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, oldDetached,
                    oldReused, freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

RetryPending ==
    /\ client = "TRY"
    /\ oldPhase # "EXHAUSTED"
    /\ ~freshActive
    /\ client' =
          IF ~Has("STATE_DRIVEN_BACKPRESSURE") /\ retries = RetryLimit
          THEN "EIO"
          ELSE "WAIT"
    /\ retries' = IF retries < RetryLimit THEN retries + 1 ELSE retries
    /\ UNCHANGED <<oldPhase, prefixApplied, prefixDurable, catalogOpen,
                    readerActive, graceDone, oldDetached, oldReused,
                    freshActive, freshGeneration, applyWork, workerBatchWork, foregroundWork>>

Next ==
    \/ StartRollover
    \/ ApplyQuantum
    \/ ReplayExhaustedLease
    \/ FinishApply
    \/ CloseCatalog
    \/ ReaderExit
    \/ FinishGrace
    \/ DetachOld
    \/ GrantFresh
    \/ AdvanceDurable
    \/ ReuseOld
    \/ GrantReused
    \/ WakeClient
    \/ RetryPending

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(StartRollover)
    /\ WF_vars(FinishApply)
    /\ IF Has("WORKER_FAIRNESS") THEN WF_vars(ApplyQuantum) ELSE TRUE
    /\ WF_vars(CloseCatalog)
    /\ WF_vars(ReaderExit)
    /\ WF_vars(FinishGrace)
    /\ WF_vars(DetachOld)
    /\ WF_vars(GrantFresh)
    /\ WF_vars(AdvanceDurable)
    /\ WF_vars(ReuseOld)
    /\ WF_vars(GrantReused)
    /\ WF_vars(WakeClient)

TypeOK ==
    /\ oldPhase \in OldPhases
    /\ client \in ClientStates
    /\ retries \in 0..RetryLimit
    /\ prefixApplied \in BOOLEAN
    /\ prefixDurable \in BOOLEAN
    /\ catalogOpen \in BOOLEAN
    /\ readerActive \in BOOLEAN
    /\ graceDone \in BOOLEAN
    /\ oldDetached \in BOOLEAN
    /\ oldReused \in BOOLEAN
    /\ freshActive \in BOOLEAN
    /\ freshGeneration \in 1..2
    /\ applyWork \in 0..LaneCapacity
    /\ workerBatchWork \in 0..LaneCapacity
    /\ foregroundWork \in 0..LaneCapacity

BoundedWorkerBatch == workerBatchWork <= BatchLimit
BoundedForegroundWork == foregroundWork <= ForegroundLimit
AppliedRequiresCompleteWork == prefixApplied => applyWork = LaneCapacity

NoInternalEIO == client # "EIO"
DetachRequiresApplied == oldDetached => prefixApplied
DetachRequiresCatalogClose == oldDetached => ~catalogOpen
DetachRequiresGrace == oldDetached => graceDone /\ ~readerActive
ReuseRequiresDetached == oldReused => oldDetached
ReuseRequiresDurable == oldReused => prefixDurable
FreshGrantUsesFreshGeneration == freshActive => freshGeneration = 2
PoolExhaustionBackpressures ==
    (~FreshLaneAvailable /\ ~PersistenceAvailable) => client # "SUCCESS"
ClientEventuallySucceeds == <>(client = "SUCCESS")

=============================================================================
