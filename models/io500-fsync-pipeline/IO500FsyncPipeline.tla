-------------------- MODULE IO500FsyncPipeline --------------------
EXTENDS Integers, Naturals, FiniteSets, TLC

CONSTANTS ExtentCount, MaxValue, Scenario, EnabledFeatures

Extents == 1..ExtentCount
Scenarios == {"GENERAL", "DRAIN"}

FeatureUniverse == {
    "IMMUTABLE_EXTENTS",
    "UNIQUE_EXTENT_RANGES",
    "CONTROL_PAYLOAD_PARTITION",
    "QUEUE_HAPPENS_BEFORE",
    "RECEIPT_AFTER_PERSIST_FENCE",
    "D_REQUIRES_RECEIPT",
    "CONTINUOUS_D_PREFIX",
    "FSYNC_CAPTURE_V",
    "FSYNC_WAIT_D",
    "RECOVERY_FROM_D",

    \* These five switches model the current endpoint-wide persistence
    \* handoff.  None is enabled by the pipeline candidate.
    "GLOBAL_APPLICATION_ADMISSION",
    "ENDPOINT_CALL_GATE",
    "DRAIN_ALL_LANES",
    "HANDOFF_REQUEST_GRANT",
    "STOP_AUTHORITY_POLLING"
}

Has(feature) == feature \in EnabledFeatures

ZeroExtents == [e \in Extents |-> 0]
OneExtents == [e \in Extents |-> 1]
FalseExtents == [e \in Extents |-> FALSE]
TrueExtents == [e \in Extents |-> TRUE]

PayloadRange(e) ==
    IF Has("UNIQUE_EXTENT_RANGES") THEN e ELSE 1

ControlRange ==
    IF Has("CONTROL_PAYLOAD_PARTITION") THEN 0 ELSE 1

VARIABLES extent, endpoint, fsync, lifecycle

vars == <<extent, endpoint, fsync, lifecycle>>

EmptyExtentState == [
    value |-> ZeroExtents,
    active |-> FalseExtents,
    sealed |-> FalseExtents,
    sealedValue |-> ZeroExtents,
    published |-> FalseExtents,
    publishedValue |-> ZeroExtents,
    persisting |-> FalseExtents,
    observedValue |-> ZeroExtents,
    cleaned |-> FalseExtents,
    cleanedValue |-> ZeroExtents,
    fenced |-> FalseExtents,
    persistentValue |-> ZeroExtents,
    receipted |-> FalseExtents,
    durable |-> FalseExtents,
    durableValue |-> ZeroExtents
]

InitialEndpoint == [
    admissionOpen |-> TRUE,
    callGateHeld |-> FALSE,
    lanesDrained |-> FALSE,
    handoffRequested |-> FALSE,
    handoffGranted |-> FALSE,
    authorityPolling |-> TRUE
]

InitialFsync == [
    state |-> "IDLE",
    cut |-> 0,
    visibleAtCall |-> 0
]

InitialLifecycle == [
    visiblePrefix |-> 0,
    durablePrefix |-> 0,
    crashed |-> FALSE,
    recovered |-> FALSE,
    crashCount |-> 0
]

InitGeneral ==
    /\ extent = EmptyExtentState
    /\ endpoint = InitialEndpoint
    /\ fsync = InitialFsync
    /\ lifecycle = InitialLifecycle

InitDrain ==
    /\ extent = [
        value |-> OneExtents,
        active |-> FalseExtents,
        sealed |-> TrueExtents,
        sealedValue |-> OneExtents,
        published |-> TrueExtents,
        publishedValue |-> OneExtents,
        persisting |-> FalseExtents,
        observedValue |-> ZeroExtents,
        cleaned |-> FalseExtents,
        cleanedValue |-> ZeroExtents,
        fenced |-> FalseExtents,
        persistentValue |-> ZeroExtents,
        receipted |-> FalseExtents,
        durable |-> FalseExtents,
        durableValue |-> ZeroExtents
            ]
    /\ endpoint = InitialEndpoint
    /\ fsync = [
        state |-> "WAITING",
        cut |-> ExtentCount,
        visibleAtCall |-> ExtentCount
            ]
    /\ lifecycle = [
        visiblePrefix |-> ExtentCount,
        durablePrefix |-> 0,
        crashed |-> FALSE,
        recovered |-> FALSE,
        crashCount |-> 0
        ]

Init ==
    /\ Scenario \in Scenarios
    /\ EnabledFeatures \subseteq FeatureUniverse
    /\ IF Scenario = "DRAIN" THEN InitDrain ELSE InitGeneral

BeginWrite(e) ==
    /\ Scenario = "GENERAL"
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ ~extent.active[e]
    /\ ~extent.durable[e]
    /\ IF Has("IMMUTABLE_EXTENTS") THEN ~extent.sealed[e] ELSE TRUE
    /\ IF Has("GLOBAL_APPLICATION_ADMISSION")
          THEN endpoint.admissionOpen
          ELSE TRUE
    /\ extent' = [extent EXCEPT !.active[e] = TRUE]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

Store(e) ==
    /\ Scenario = "GENERAL"
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ extent.active[e]
    /\ extent.value[e] < MaxValue
    /\ extent' = [extent EXCEPT !.value[e] = @ + 1]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

EndWrite(e) ==
    /\ extent.active[e]
    /\ extent' = [extent EXCEPT !.active[e] = FALSE]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

Seal(e) ==
    /\ Scenario = "GENERAL"
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ extent.value[e] > 0
    /\ ~extent.sealed[e]
    /\ extent' = [extent EXCEPT
        !.active[e] = FALSE,
        !.sealed[e] = TRUE,
        !.sealedValue[e] = extent.value[e]
        ]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

Publish(e) ==
    /\ Scenario = "GENERAL"
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ e = lifecycle.visiblePrefix + 1
    /\ extent.value[e] > 0
    /\ ~extent.published[e]
    /\ IF Has("IMMUTABLE_EXTENTS") THEN extent.sealed[e] ELSE TRUE
    /\ extent' = [extent EXCEPT
        !.published[e] = TRUE,
        !.publishedValue[e] = extent.value[e]
        ]
    /\ lifecycle' = [lifecycle EXCEPT !.visiblePrefix = e]
    /\ UNCHANGED <<endpoint, fsync>>

CloseGlobalAdmission ==
    /\ Has("GLOBAL_APPLICATION_ADMISSION")
    /\ endpoint.admissionOpen
    /\ \A e \in Extents : ~extent.active[e]
    /\ endpoint' = [endpoint EXCEPT !.admissionOpen = FALSE]
    /\ UNCHANGED <<extent, fsync, lifecycle>>

LockEndpointCallGate ==
    /\ Has("ENDPOINT_CALL_GATE")
    /\ ~endpoint.callGateHeld
    /\ IF Has("GLOBAL_APPLICATION_ADMISSION")
          THEN ~endpoint.admissionOpen
          ELSE TRUE
    /\ endpoint' = [endpoint EXCEPT !.callGateHeld = TRUE]
    /\ UNCHANGED <<extent, fsync, lifecycle>>

DrainAllLanes ==
    /\ Has("DRAIN_ALL_LANES")
    /\ ~endpoint.lanesDrained
    /\ IF Has("ENDPOINT_CALL_GATE") THEN endpoint.callGateHeld ELSE TRUE
    /\ endpoint' = [endpoint EXCEPT !.lanesDrained = TRUE]
    /\ UNCHANGED <<extent, fsync, lifecycle>>

RequestHandoff ==
    /\ Has("HANDOFF_REQUEST_GRANT")
    /\ ~endpoint.handoffRequested
    /\ IF Has("DRAIN_ALL_LANES") THEN endpoint.lanesDrained ELSE TRUE
    /\ endpoint' = [endpoint EXCEPT !.handoffRequested = TRUE]
    /\ UNCHANGED <<extent, fsync, lifecycle>>

GrantHandoff ==
    /\ Has("HANDOFF_REQUEST_GRANT")
    /\ endpoint.handoffRequested
    /\ ~endpoint.handoffGranted
    /\ endpoint' = [endpoint EXCEPT !.handoffGranted = TRUE]
    /\ UNCHANGED <<extent, fsync, lifecycle>>

StopAuthorityPolling ==
    /\ Has("STOP_AUTHORITY_POLLING")
    /\ endpoint.authorityPolling
    /\ IF Has("HANDOFF_REQUEST_GRANT") THEN endpoint.handoffGranted ELSE TRUE
    /\ endpoint' = [endpoint EXCEPT !.authorityPolling = FALSE]
    /\ UNCHANGED <<extent, fsync, lifecycle>>

PersistenceAdmissionReady ==
    /\ IF Has("GLOBAL_APPLICATION_ADMISSION")
          THEN ~endpoint.admissionOpen
          ELSE TRUE
    /\ IF Has("ENDPOINT_CALL_GATE")
          THEN endpoint.callGateHeld
          ELSE TRUE
    /\ IF Has("DRAIN_ALL_LANES")
          THEN endpoint.lanesDrained
          ELSE TRUE
    /\ IF Has("HANDOFF_REQUEST_GRANT")
          THEN endpoint.handoffGranted
          ELSE TRUE
    /\ IF Has("STOP_AUTHORITY_POLLING")
          THEN ~endpoint.authorityPolling
          ELSE TRUE

BeginPersist(e) ==
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ extent.value[e] > 0
    /\ ~extent.persisting[e]
    /\ ~extent.cleaned[e]
    /\ IF Has("IMMUTABLE_EXTENTS") THEN extent.sealed[e] ELSE TRUE
    /\ PersistenceAdmissionReady
    /\ \E observed \in 0..extent.value[e] :
        /\ IF Has("QUEUE_HAPPENS_BEFORE")
              THEN observed = extent.value[e]
              ELSE TRUE
        /\ extent' = [extent EXCEPT
            !.persisting[e] = TRUE,
            !.observedValue[e] = observed
            ]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

CompleteClean(e) ==
    /\ extent.persisting[e]
    /\ extent' = [extent EXCEPT
        !.persisting[e] = FALSE,
        !.cleaned[e] = TRUE,
        !.cleanedValue[e] = extent.observedValue[e]
        ]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

PersistFence(e) ==
    /\ extent.cleaned[e]
    /\ ~extent.fenced[e]
    /\ extent' = [extent EXCEPT
        !.fenced[e] = TRUE,
        !.persistentValue[e] = extent.cleanedValue[e]
        ]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

IssueReceipt(e) ==
    /\ ~extent.receipted[e]
    /\ IF Has("RECEIPT_AFTER_PERSIST_FENCE")
          THEN extent.fenced[e]
          ELSE extent.cleaned[e]
    /\ extent' = [extent EXCEPT !.receipted[e] = TRUE]
    /\ UNCHANGED <<endpoint, fsync, lifecycle>>

AdvanceDurablePrefix(e) ==
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ extent.published[e]
    /\ ~extent.durable[e]
    /\ e > lifecycle.durablePrefix
    /\ IF Has("D_REQUIRES_RECEIPT") THEN extent.receipted[e] ELSE TRUE
    /\ IF Has("CONTINUOUS_D_PREFIX")
          THEN e = lifecycle.durablePrefix + 1
          ELSE TRUE
    /\ extent' = [extent EXCEPT
        !.durable[e] = TRUE,
        !.durableValue[e] = extent.persistentValue[e]
        ]
    /\ lifecycle' = [lifecycle EXCEPT !.durablePrefix = e]
    /\ UNCHANGED <<endpoint, fsync>>

StartFsync ==
    /\ Scenario = "GENERAL"
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ fsync.state = "IDLE"
    /\ lifecycle.visiblePrefix > 0
    /\ \E cut \in 0..lifecycle.visiblePrefix :
        /\ IF Has("FSYNC_CAPTURE_V")
              THEN cut = lifecycle.visiblePrefix
              ELSE TRUE
        /\ fsync' = [fsync EXCEPT
            !.state = "WAITING",
            !.cut = cut,
            !.visibleAtCall = lifecycle.visiblePrefix
            ]
    /\ UNCHANGED <<extent, endpoint, lifecycle>>

ReturnFsync ==
    /\ fsync.state = "WAITING"
    /\ IF Has("FSYNC_WAIT_D")
          THEN lifecycle.durablePrefix >= fsync.cut
          ELSE TRUE
    /\ fsync' = [fsync EXCEPT !.state = "RETURNED"]
    /\ UNCHANGED <<extent, endpoint, lifecycle>>

ReleaseEndpointHandoff ==
    /\ \A e \in Extents : ~extent.persisting[e]
    /\ \/ endpoint.callGateHeld
       \/ endpoint.lanesDrained
       \/ endpoint.handoffRequested
       \/ endpoint.handoffGranted
       \/ ~endpoint.admissionOpen
       \/ ~endpoint.authorityPolling
    /\ endpoint' = InitialEndpoint
    /\ UNCHANGED <<extent, fsync, lifecycle>>

Crash ==
    /\ Scenario = "GENERAL"
    /\ ~lifecycle.crashed
    /\ ~lifecycle.recovered
    /\ lifecycle.crashCount = 0
    /\ extent' = [extent EXCEPT
        !.active = FalseExtents,
        !.persisting = FalseExtents
        ]
    /\ endpoint' = [InitialEndpoint EXCEPT
        !.admissionOpen = FALSE,
        !.authorityPolling = FALSE
        ]
    /\ fsync' = InitialFsync
    /\ lifecycle' = [lifecycle EXCEPT
        !.crashed = TRUE,
        !.crashCount = 1
        ]

RecoveredExtent == [
    value |-> [e \in Extents |->
        IF e <= lifecycle.durablePrefix THEN extent.durableValue[e] ELSE 0],
    active |-> FalseExtents,
    sealed |-> [e \in Extents |-> e <= lifecycle.durablePrefix],
    sealedValue |-> [e \in Extents |->
        IF e <= lifecycle.durablePrefix THEN extent.durableValue[e] ELSE 0],
    published |-> [e \in Extents |-> e <= lifecycle.durablePrefix],
    publishedValue |-> [e \in Extents |->
        IF e <= lifecycle.durablePrefix THEN extent.durableValue[e] ELSE 0],
    persisting |-> FalseExtents,
    observedValue |-> ZeroExtents,
    cleaned |-> [e \in Extents |-> e <= lifecycle.durablePrefix],
    cleanedValue |-> [e \in Extents |->
        IF e <= lifecycle.durablePrefix THEN extent.durableValue[e] ELSE 0],
    fenced |-> [e \in Extents |-> e <= lifecycle.durablePrefix],
    persistentValue |-> [e \in Extents |->
        IF e <= lifecycle.durablePrefix THEN extent.durableValue[e] ELSE 0],
    receipted |-> [e \in Extents |-> e <= lifecycle.durablePrefix],
    durable |-> [e \in Extents |-> e <= lifecycle.durablePrefix],
    durableValue |-> [e \in Extents |->
        IF e <= lifecycle.durablePrefix THEN extent.durableValue[e] ELSE 0]
]

Recover ==
    /\ lifecycle.crashed
    /\ extent' =
        IF Has("RECOVERY_FROM_D") THEN RecoveredExtent ELSE extent
    /\ endpoint' = InitialEndpoint
    /\ fsync' = InitialFsync
    /\ lifecycle' = [lifecycle EXCEPT
        !.visiblePrefix =
            IF Has("RECOVERY_FROM_D")
            THEN lifecycle.durablePrefix
            ELSE lifecycle.visiblePrefix,
        !.crashed = FALSE,
        !.recovered = TRUE
        ]

Idle == UNCHANGED vars

Next ==
    \/ \E e \in Extents : BeginWrite(e)
    \/ \E e \in Extents : Store(e)
    \/ \E e \in Extents : EndWrite(e)
    \/ \E e \in Extents : Seal(e)
    \/ \E e \in Extents : Publish(e)
    \/ CloseGlobalAdmission
    \/ LockEndpointCallGate
    \/ DrainAllLanes
    \/ RequestHandoff
    \/ GrantHandoff
    \/ StopAuthorityPolling
    \/ \E e \in Extents : BeginPersist(e)
    \/ \E e \in Extents : CompleteClean(e)
    \/ \E e \in Extents : PersistFence(e)
    \/ \E e \in Extents : IssueReceipt(e)
    \/ \E e \in Extents : AdvanceDurablePrefix(e)
    \/ StartFsync
    \/ ReturnFsync
    \/ ReleaseEndpointHandoff
    \/ Crash
    \/ Recover
    \/ Idle

ExtentStateType == [
    value : [Extents -> 0..MaxValue],
    active : [Extents -> BOOLEAN],
    sealed : [Extents -> BOOLEAN],
    sealedValue : [Extents -> 0..MaxValue],
    published : [Extents -> BOOLEAN],
    publishedValue : [Extents -> 0..MaxValue],
    persisting : [Extents -> BOOLEAN],
    observedValue : [Extents -> 0..MaxValue],
    cleaned : [Extents -> BOOLEAN],
    cleanedValue : [Extents -> 0..MaxValue],
    fenced : [Extents -> BOOLEAN],
    persistentValue : [Extents -> 0..MaxValue],
    receipted : [Extents -> BOOLEAN],
    durable : [Extents -> BOOLEAN],
    durableValue : [Extents -> 0..MaxValue]
        ]

EndpointStateType == [
    admissionOpen : BOOLEAN,
    callGateHeld : BOOLEAN,
    lanesDrained : BOOLEAN,
    handoffRequested : BOOLEAN,
    handoffGranted : BOOLEAN,
    authorityPolling : BOOLEAN
]

FsyncStateType == [
    state : {"IDLE", "WAITING", "RETURNED"},
    cut : 0..ExtentCount,
    visibleAtCall : 0..ExtentCount
]

LifecycleStateType == [
    visiblePrefix : 0..ExtentCount,
    durablePrefix : 0..ExtentCount,
    crashed : BOOLEAN,
    recovered : BOOLEAN,
    crashCount : 0..1
]

TypeOK ==
    /\ ExtentCount >= 2
    /\ MaxValue >= 1
    /\ extent \in ExtentStateType
    /\ endpoint \in EndpointStateType
    /\ fsync \in FsyncStateType
    /\ lifecycle \in LifecycleStateType

SealedPayloadIsImmutable ==
    \A e \in Extents :
        extent.sealed[e] => extent.value[e] = extent.sealedValue[e]

PublishedPayloadIsImmutable ==
    \A e \in Extents :
        extent.published[e] =>
            /\ extent.sealed[e]
            /\ extent.value[e] = extent.publishedValue[e]

NoWriterPersistenceRangeRace ==
    \A p \in Extents :
        extent.persisting[p] =>
            \A w \in Extents :
                extent.active[w] => PayloadRange(p) # PayloadRange(w)

NoPersistenceRangeAlias ==
    \A left \in Extents :
        extent.persisting[left] =>
            \A right \in Extents \ {left} :
                extent.persisting[right] =>
                    PayloadRange(left) # PayloadRange(right)

NoControlPayloadRangeRace ==
    \A e \in Extents :
        extent.persisting[e] =>
            \/ ~endpoint.authorityPolling
            \/ ControlRange # PayloadRange(e)

ReceiptHasPhysicalEvidence ==
    \A e \in Extents :
        extent.receipted[e] =>
            /\ extent.cleaned[e]
            /\ extent.fenced[e]

DurablePayloadHasExactEvidence ==
    \A e \in Extents :
        extent.durable[e] =>
            /\ extent.published[e]
            /\ extent.receipted[e]
            /\ extent.fenced[e]
            /\ extent.persistentValue[e] = extent.publishedValue[e]
            /\ extent.durableValue[e] = extent.publishedValue[e]

DurablePrefixIsContinuous ==
    /\ lifecycle.durablePrefix <= lifecycle.visiblePrefix
    /\ \A e \in Extents :
        /\ (e <= lifecycle.durablePrefix => extent.durable[e])
        /\ (extent.durable[e] => e <= lifecycle.durablePrefix)

FsyncReturnsCapturedVisibleCut ==
    fsync.state = "RETURNED" =>
        /\ fsync.cut = fsync.visibleAtCall
        /\ lifecycle.durablePrefix >= fsync.visibleAtCall

RecoveryPublishesOnlyDurablePrefix ==
    lifecycle.recovered =>
        /\ lifecycle.visiblePrefix = lifecycle.durablePrefix
        /\ \A e \in Extents :
            extent.published[e] = (e <= lifecycle.durablePrefix)

Safety ==
    /\ TypeOK
    /\ SealedPayloadIsImmutable
    /\ PublishedPayloadIsImmutable
    /\ NoWriterPersistenceRangeRace
    /\ NoPersistenceRangeAlias
    /\ NoControlPayloadRangeRace
    /\ ReceiptHasPhysicalEvidence
    /\ DurablePayloadHasExactEvidence
    /\ DurablePrefixIsContinuous
    /\ FsyncReturnsCapturedVisibleCut
    /\ RecoveryPublishesOnlyDurablePrefix

Spec == Init /\ [][Next]_vars

ProgressFairness ==
    /\ WF_vars(CloseGlobalAdmission)
    /\ WF_vars(LockEndpointCallGate)
    /\ WF_vars(DrainAllLanes)
    /\ WF_vars(RequestHandoff)
    /\ WF_vars(GrantHandoff)
    /\ WF_vars(StopAuthorityPolling)
    /\ WF_vars(\E e \in Extents : BeginPersist(e))
    /\ WF_vars(\E e \in Extents : CompleteClean(e))
    /\ WF_vars(\E e \in Extents : PersistFence(e))
    /\ WF_vars(\E e \in Extents : IssueReceipt(e))
    /\ WF_vars(\E e \in Extents : AdvanceDurablePrefix(e))
    /\ WF_vars(ReturnFsync)

FairSpec == Init /\ [][Next]_vars /\ ProgressFairness

FsyncEventuallyReturns ==
    fsync.state = "WAITING" ~> fsync.state = "RETURNED"

=====================================================================
