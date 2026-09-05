-------------------- MODULE WriterPersistenceCohort --------------------
EXTENDS Integers, Naturals, FiniteSets, TLC

CONSTANTS JobCount, Scenario, EnabledFeatures

Jobs == 1..JobCount
Scenarios == {"SUCCESS", "FAILURE"}
OrderingAgents == {1, 2}

FeatureUniverse == {
    "VALIDATE_ALL_BEFORE_CLEAN",
    "CLEAN_REQUIRES_IMMUTABLE_SEAL",
    "SEAL_REVOKES_ALL_WRITE_ALIASES",
    "CLEAN_DRAIN_SAME_ORDERING_AGENT",
    "SHARED_PROVIDER_DRAIN",
    "HANDOFF_REQUIRES_CLOSED_ADMISSION",
    "HANDOFF_REQUIRES_BALANCED_LANE",
    "DRAIN_REQUIRES_HANDOFF",
    "HANDOFF_RELEASE_AFTER_DRAIN",
    "RECEIPT_AFTER_HANDOFF_RELEASE",
    "COHORT_FAILURE_ATOMIC",
    "D_REQUIRES_RECEIPT",
    "CONTINUOUS_D_PREFIX",
    "FSYNC_CAPTURE_CUT",
    "FSYNC_WAIT_PREFIX",
    "REUSE_AFTER_D"
}

Has(feature) == feature \in EnabledFeatures

VARIABLES stage, writerState, writeAlias, redirtied,
          validated, cleaned, workerAgent, cleanAgent,
          drained, drainCount, failed,
          admission, laneBalanced, handoff,
          receipts, durable, durablePrefix, fsyncState, fsyncCut, reused

vars == <<stage, writerState, writeAlias, redirtied,
          validated, cleaned, workerAgent, cleanAgent,
          drained, drainCount, failed,
          admission, laneBalanced, handoff,
          receipts, durable, durablePrefix, fsyncState, fsyncCut, reused>>

Init ==
    /\ JobCount >= 2
    /\ Scenario \in Scenarios
    /\ EnabledFeatures \subseteq FeatureUniverse
    /\ stage = "NEW"
    /\ writerState = "WRITABLE"
    /\ writeAlias = TRUE
    /\ redirtied = FALSE
    /\ validated = {}
    /\ cleaned = {}
    /\ workerAgent = 1
    /\ cleanAgent = 0
    /\ drained = FALSE
    /\ drainCount = 0
    /\ failed = FALSE
    /\ admission = "OPEN"
    /\ laneBalanced \in BOOLEAN
    /\ handoff = "IDLE"
    /\ receipts = {}
    /\ durable = {}
    /\ durablePrefix = 0
    /\ fsyncState = "IDLE"
    /\ fsyncCut = 0
    /\ reused = {}

SealCohort ==
    /\ Scenario = "SUCCESS"
    /\ writerState = "WRITABLE"
    /\ writerState' = "SEALED"
    /\ writeAlias' = IF Has("SEAL_REVOKES_ALL_WRITE_ALIASES") THEN FALSE ELSE TRUE
    /\ UNCHANGED <<stage, redirtied, validated, cleaned, workerAgent, cleanAgent,
                    drained, drainCount, failed, admission, laneBalanced, handoff,
                    receipts, durable, durablePrefix, fsyncState, fsyncCut, reused>>

ValidateCohort ==
    /\ Scenario = "SUCCESS"
    /\ stage = "NEW"
    /\ stage' = "VALIDATED"
    /\ validated' = IF Has("VALIDATE_ALL_BEFORE_CLEAN") THEN Jobs ELSE {1}
    /\ UNCHANGED <<writerState, writeAlias, redirtied, cleaned, workerAgent, cleanAgent,
                    drained, drainCount, failed, admission, laneBalanced, handoff,
                    receipts, durable, durablePrefix, fsyncState, fsyncCut, reused>>

CleanCohort ==
    /\ Scenario = "SUCCESS"
    /\ stage = "VALIDATED"
    /\ IF Has("VALIDATE_ALL_BEFORE_CLEAN") THEN validated = Jobs ELSE TRUE
    /\ IF Has("CLEAN_REQUIRES_IMMUTABLE_SEAL") THEN writerState = "SEALED" ELSE TRUE
    /\ stage' = "CLEANED"
    /\ cleaned' = Jobs
    /\ cleanAgent' = workerAgent
    /\ UNCHANGED <<writerState, writeAlias, redirtied, validated, workerAgent,
                    drained, drainCount, failed, admission, laneBalanced, handoff,
                    receipts, durable, durablePrefix, fsyncState, fsyncCut, reused>>

RedirtyThroughAlias ==
    /\ stage = "CLEANED"
    /\ writeAlias
    /\ ~redirtied
    /\ redirtied' = TRUE
    /\ UNCHANGED <<stage, writerState, writeAlias, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, handoff, receipts, durable,
                    durablePrefix, fsyncState, fsyncCut, reused>>

MigrateWorker ==
    /\ stage = "CLEANED"
    /\ ~drained
    /\ ~Has("CLEAN_DRAIN_SAME_ORDERING_AGENT")
    /\ workerAgent' = 3 - workerAgent
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    cleanAgent, drained, drainCount, failed, admission,
                    laneBalanced, handoff, receipts, durable, durablePrefix,
                    fsyncState, fsyncCut, reused>>

StartFsync ==
    /\ fsyncState = "IDLE"
    /\ fsyncState' = "WAITING"
    /\ fsyncCut' = IF Has("FSYNC_CAPTURE_CUT") THEN JobCount ELSE 0
    /\ admission' = "CLOSED"
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    laneBalanced, handoff, receipts, durable, durablePrefix, reused>>

BalanceLane ==
    /\ fsyncState = "WAITING"
    /\ ~laneBalanced
    /\ laneBalanced' = TRUE
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, handoff, receipts, durable, durablePrefix,
                    fsyncState, fsyncCut, reused>>

AcquireHandoff ==
    /\ handoff = "IDLE"
    /\ IF Has("HANDOFF_REQUIRES_CLOSED_ADMISSION")
          THEN admission = "CLOSED"
          ELSE TRUE
    /\ IF Has("HANDOFF_REQUIRES_BALANCED_LANE")
          THEN laneBalanced
          ELSE TRUE
    /\ handoff' = "GRANTED"
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, receipts, durable, durablePrefix,
                    fsyncState, fsyncCut, reused>>

DrainCohort ==
    /\ Scenario = "SUCCESS"
    /\ stage = "CLEANED"
    /\ cleaned = Jobs
    /\ ~redirtied
    /\ IF Has("CLEAN_DRAIN_SAME_ORDERING_AGENT")
          THEN workerAgent = cleanAgent
          ELSE TRUE
    /\ IF Has("DRAIN_REQUIRES_HANDOFF") THEN handoff = "GRANTED" ELSE TRUE
    /\ stage' = "DRAINED"
    /\ drained' = TRUE
    /\ drainCount' = IF Has("SHARED_PROVIDER_DRAIN") THEN 1 ELSE JobCount
    /\ UNCHANGED <<writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, failed, admission, laneBalanced,
                    handoff, receipts, durable, durablePrefix, fsyncState,
                    fsyncCut, reused>>

ReleaseHandoff ==
    /\ handoff = "GRANTED"
    /\ IF Has("HANDOFF_RELEASE_AFTER_DRAIN") THEN drained ELSE TRUE
    /\ handoff' = "RELEASED"
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, receipts, durable, durablePrefix,
                    fsyncState, fsyncCut, reused>>

ReceiptCohort ==
    /\ Scenario = "SUCCESS"
    /\ ~failed
    /\ receipts = {}
    /\ IF Has("RECEIPT_AFTER_HANDOFF_RELEASE")
          THEN handoff = "RELEASED"
          ELSE TRUE
    /\ receipts' = Jobs
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, handoff, durable, durablePrefix,
                    fsyncState, fsyncCut, reused>>

FailCohort ==
    /\ Scenario = "FAILURE"
    /\ stage # "FAILED"
    /\ stage' = "FAILED"
    /\ failed' = TRUE
    /\ receipts' = IF Has("COHORT_FAILURE_ATOMIC") THEN {} ELSE {1}
    /\ UNCHANGED <<writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, admission,
                    laneBalanced, handoff, durable, durablePrefix, fsyncState,
                    fsyncCut, reused>>

AdvanceDurable(j) ==
    /\ j \in Jobs \ durable
    /\ IF Has("D_REQUIRES_RECEIPT") THEN j \in receipts ELSE TRUE
    /\ IF Has("CONTINUOUS_D_PREFIX") THEN j = durablePrefix + 1 ELSE TRUE
    /\ durable' = durable \cup {j}
    /\ durablePrefix' = IF j = durablePrefix + 1 THEN j ELSE durablePrefix
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, handoff, receipts, fsyncState,
                    fsyncCut, reused>>

ReturnFsync ==
    /\ fsyncState = "WAITING"
    /\ IF Has("FSYNC_WAIT_PREFIX")
          THEN \A j \in 1..fsyncCut : j \in durable
          ELSE TRUE
    /\ fsyncState' = "DONE"
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, handoff, receipts, durable,
                    durablePrefix, fsyncCut, reused>>

Reuse(j) ==
    /\ j \in Jobs \ reused
    /\ IF Has("REUSE_AFTER_D") THEN j \in durable ELSE TRUE
    /\ reused' = reused \cup {j}
    /\ UNCHANGED <<stage, writerState, writeAlias, redirtied, validated, cleaned,
                    workerAgent, cleanAgent, drained, drainCount, failed,
                    admission, laneBalanced, handoff, receipts, durable,
                    durablePrefix, fsyncState, fsyncCut>>

Next ==
    \/ SealCohort
    \/ ValidateCohort
    \/ CleanCohort
    \/ RedirtyThroughAlias
    \/ MigrateWorker
    \/ StartFsync
    \/ BalanceLane
    \/ AcquireHandoff
    \/ DrainCohort
    \/ ReleaseHandoff
    \/ ReceiptCohort
    \/ FailCohort
    \/ \E j \in Jobs : AdvanceDurable(j)
    \/ ReturnFsync
    \/ \E j \in Jobs : Reuse(j)

Spec == Init /\ [][Next]_vars

SuccessNext ==
    \/ SealCohort
    \/ ValidateCohort
    \/ CleanCohort
    \/ StartFsync
    \/ BalanceLane
    \/ AcquireHandoff
    \/ DrainCohort
    \/ ReleaseHandoff
    \/ ReceiptCohort
    \/ \E j \in Jobs : AdvanceDurable(j)
    \/ ReturnFsync
    \/ \E j \in Jobs : Reuse(j)

FairSpec ==
    /\ Init
    /\ [][SuccessNext]_vars
    /\ WF_vars(SealCohort)
    /\ WF_vars(ValidateCohort)
    /\ WF_vars(CleanCohort)
    /\ WF_vars(StartFsync)
    /\ WF_vars(BalanceLane)
    /\ WF_vars(AcquireHandoff)
    /\ WF_vars(DrainCohort)
    /\ WF_vars(ReleaseHandoff)
    /\ WF_vars(ReceiptCohort)
    /\ \A j \in Jobs : WF_vars(AdvanceDurable(j))
    /\ WF_vars(ReturnFsync)

TypeOK ==
    /\ stage \in {"NEW", "VALIDATED", "CLEANED", "DRAINED", "FAILED"}
    /\ writerState \in {"WRITABLE", "SEALED"}
    /\ writeAlias \in BOOLEAN
    /\ redirtied \in BOOLEAN
    /\ validated \subseteq Jobs
    /\ cleaned \subseteq Jobs
    /\ workerAgent \in OrderingAgents
    /\ cleanAgent \in OrderingAgents \cup {0}
    /\ drained \in BOOLEAN
    /\ drainCount \in Nat
    /\ failed \in BOOLEAN
    /\ admission \in {"OPEN", "CLOSED"}
    /\ laneBalanced \in BOOLEAN
    /\ handoff \in {"IDLE", "GRANTED", "RELEASED"}
    /\ receipts \subseteq Jobs
    /\ durable \subseteq Jobs
    /\ durablePrefix \in 0..JobCount
    /\ fsyncState \in {"IDLE", "WAITING", "DONE"}
    /\ fsyncCut \in 0..JobCount
    /\ reused \subseteq Jobs

CleanRequiresWholeCohortValidation == cleaned # {} => validated = Jobs
CleanHasImmutableSeal == cleaned # {} => writerState = "SEALED"
SealRevokesAllWriteAliases == writerState = "SEALED" => ~writeAlias
CleanedPayloadCannotBeRedirtied == ~redirtied
CleanDrainUsesSameOrderingAgent == drained => cleanAgent = workerAgent
OneProviderDrainPerCohort == drainCount <= 1
HandoffHasClosedAdmission == handoff # "IDLE" => admission = "CLOSED"
HandoffHasBalancedLane == handoff # "IDLE" => laneBalanced
DrainHasGrantedHandoff == drained => handoff \in {"GRANTED", "RELEASED"}
ReleasedHandoffHasDrain == handoff = "RELEASED" => drained
ReceiptHasSharedDrainEvidence == receipts # {} => (drained /\ drainCount = 1)
ReceiptHasReleasedHandoff == receipts # {} => handoff = "RELEASED"
FailedCohortHasNoReceipt == failed => receipts = {}
DurableHasReceipt == durable \subseteq receipts
DurableSetIsContinuousPrefix == durable = {j \in Jobs : j <= durablePrefix}
FsyncReturnsCapturedDurableCut ==
    fsyncState = "DONE" =>
        /\ fsyncCut = JobCount
        /\ \A j \in 1..fsyncCut : j \in durable
ReuseRequiresDurability == reused \subseteq durable

SuccessEventuallyDurable == <> (durable = Jobs /\ fsyncState = "DONE")

=======================================================================
