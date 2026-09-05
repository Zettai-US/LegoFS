-------------------- MODULE DirectMutationRollover --------------------
EXTENDS Integers, Naturals, FiniteSets, TLC

CONSTANTS EnabledFeatures, RetryLimit

FeatureUniverse == {
    "CAPACITY_SIGNAL",
    "APPLY_PREFIX",
    "DURABLE_BEFORE_REUSE",
    "CATALOG_CLOSE",
    "QSBR_GRACE",
    "FRESH_GENERATION",
    "STATE_DRIVEN_BACKPRESSURE"
}

Has(feature) == feature \in EnabledFeatures

Phases == {
    "EXHAUSTED", "APPLYING", "APPLIED", "DURABLE",
    "CATALOG_CLOSED", "GRACED", "RETIRED", "FRESH"
}
ClientStates == {"TRY", "WAIT", "SUCCESS", "EIO"}

VARIABLES phase, client, retries, prefixApplied, prefixDurable,
          catalogOpen, readerActive, graceDone, retired, generation

vars == <<phase, client, retries, prefixApplied, prefixDurable,
          catalogOpen, readerActive, graceDone, retired, generation>>

Init ==
    /\ EnabledFeatures \subseteq FeatureUniverse
    /\ RetryLimit > 0
    /\ phase = "EXHAUSTED"
    /\ client = "TRY"
    /\ retries = 0
    /\ prefixApplied = FALSE
    /\ prefixDurable = FALSE
    /\ catalogOpen = TRUE
    /\ readerActive = TRUE
    /\ graceDone = FALSE
    /\ retired = FALSE
    /\ generation = 1

StartRollover ==
    /\ phase = "EXHAUSTED"
    /\ client = "TRY"
    /\ Has("CAPACITY_SIGNAL")
    /\ phase' = "APPLYING"
    /\ client' = "WAIT"
    /\ UNCHANGED <<retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, retired, generation>>

ReplayExhaustedLease ==
    /\ phase = "EXHAUSTED"
    /\ client = "TRY"
    /\ ~Has("CAPACITY_SIGNAL")
    /\ client' =
          IF ~Has("STATE_DRIVEN_BACKPRESSURE") /\ retries = RetryLimit
          THEN "EIO"
          ELSE "WAIT"
    /\ retries' = IF retries < RetryLimit THEN retries + 1 ELSE retries
    /\ UNCHANGED <<phase, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, retired, generation>>

FinishApply ==
    /\ phase = "APPLYING"
    /\ phase' = "APPLIED"
    /\ prefixApplied' = Has("APPLY_PREFIX")
    /\ UNCHANGED <<client, retries, prefixDurable, catalogOpen,
                    readerActive, graceDone, retired, generation>>

AdvanceDurable ==
    /\ phase = "APPLIED"
    /\ phase' = "DURABLE"
    /\ prefixDurable' = (Has("DURABLE_BEFORE_REUSE") /\ prefixApplied)
    /\ UNCHANGED <<client, retries, prefixApplied, catalogOpen,
                    readerActive, graceDone, retired, generation>>

CloseCatalog ==
    /\ phase = "DURABLE"
    /\ phase' = "CATALOG_CLOSED"
    /\ catalogOpen' = IF Has("CATALOG_CLOSE") THEN FALSE ELSE catalogOpen
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    readerActive, graceDone, retired, generation>>

ReaderExit ==
    /\ phase = "CATALOG_CLOSED"
    /\ readerActive
    /\ readerActive' = FALSE
    /\ UNCHANGED <<phase, client, retries, prefixApplied, prefixDurable,
                    catalogOpen, graceDone, retired, generation>>

ReaderEnter ==
    /\ phase = "CATALOG_CLOSED"
    /\ catalogOpen
    /\ ~readerActive
    /\ readerActive' = TRUE
    /\ UNCHANGED <<phase, client, retries, prefixApplied, prefixDurable,
                    catalogOpen, graceDone, retired, generation>>

FinishGrace ==
    /\ phase = "CATALOG_CLOSED"
    /\ IF Has("QSBR_GRACE") THEN ~readerActive ELSE TRUE
    /\ phase' = "GRACED"
    /\ graceDone' = Has("QSBR_GRACE")
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, retired, generation>>

Retire ==
    /\ phase = "GRACED"
    /\ phase' = "RETIRED"
    /\ retired' = TRUE
    /\ UNCHANGED <<client, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, generation>>

Regrant ==
    /\ phase = "RETIRED"
    /\ phase' = "FRESH"
    /\ generation' = IF Has("FRESH_GENERATION") THEN generation + 1 ELSE generation
    /\ client' = "SUCCESS"
    /\ UNCHANGED <<retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, retired>>

WakeClient ==
    /\ client = "WAIT"
    /\ phase # "FRESH"
    /\ client' = "TRY"
    /\ UNCHANGED <<phase, retries, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, retired, generation>>

RetryPending ==
    /\ client = "TRY"
    /\ phase \in {"APPLYING", "APPLIED", "DURABLE", "CATALOG_CLOSED", "GRACED", "RETIRED"}
    /\ client' =
          IF ~Has("STATE_DRIVEN_BACKPRESSURE") /\ retries = RetryLimit
          THEN "EIO"
          ELSE "WAIT"
    /\ retries' = IF retries < RetryLimit THEN retries + 1 ELSE retries
    /\ UNCHANGED <<phase, prefixApplied, prefixDurable,
                    catalogOpen, readerActive, graceDone, retired, generation>>

Next ==
    \/ StartRollover
    \/ ReplayExhaustedLease
    \/ FinishApply
    \/ AdvanceDurable
    \/ CloseCatalog
    \/ ReaderExit
    \/ ReaderEnter
    \/ FinishGrace
    \/ Retire
    \/ Regrant
    \/ WakeClient
    \/ RetryPending

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(StartRollover)
    /\ WF_vars(FinishApply)
    /\ WF_vars(AdvanceDurable)
    /\ WF_vars(CloseCatalog)
    /\ WF_vars(ReaderExit)
    /\ WF_vars(FinishGrace)
    /\ WF_vars(Retire)
    /\ WF_vars(Regrant)
    /\ WF_vars(WakeClient)

TypeOK ==
    /\ phase \in Phases
    /\ client \in ClientStates
    /\ retries \in 0..RetryLimit
    /\ prefixApplied \in BOOLEAN
    /\ prefixDurable \in BOOLEAN
    /\ catalogOpen \in BOOLEAN
    /\ readerActive \in BOOLEAN
    /\ graceDone \in BOOLEAN
    /\ retired \in BOOLEAN
    /\ generation \in 1..2

NoInternalEIO == client # "EIO"
RetireRequiresApplied == retired => prefixApplied
RetireRequiresDurable == retired => prefixDurable
RetireRequiresCatalogClose == retired => ~catalogOpen
RetireRequiresGrace == retired => graceDone /\ ~readerActive
RegrantUsesFreshGeneration == client = "SUCCESS" => generation = 2
ClientEventuallySucceeds == <>(client = "SUCCESS")

=====================================================================
