------------------------ MODULE RolloverCompletionWait ------------------------
EXTENDS Naturals

CONSTANT Removed

RequestStates == {"NEW", "POLL", "PARKED", "READY", "DONE"}

VARIABLES request, submissions, dispatchCredit, applied, catalogOpen,
          readerActive, detached, freshGranted, durable, oldReused,
          progressEpoch, observedEpoch

vars == <<request, submissions, dispatchCredit, applied, catalogOpen,
          readerActive, detached, freshGranted, durable, oldReused,
          progressEpoch, observedEpoch>>

Init ==
    /\ request = "NEW"
    /\ submissions = 0
    /\ dispatchCredit = FALSE
    /\ applied = FALSE
    /\ catalogOpen = TRUE
    /\ readerActive = TRUE
    /\ detached = FALSE
    /\ freshGranted = FALSE
    /\ durable = FALSE
    /\ oldReused = FALSE
    /\ progressEpoch = 0
    /\ observedEpoch = 0

Submit ==
    /\ request = "NEW"
    /\ request' = "POLL"
    /\ submissions' = submissions + 1
    /\ dispatchCredit' = TRUE
    /\ UNCHANGED <<applied, catalogOpen, readerActive, detached,
                    freshGranted, durable, oldReused, progressEpoch, observedEpoch>>

Park ==
    /\ request = "POLL"
    /\ ~freshGranted
    /\ request' = "PARKED"
    /\ dispatchCredit' = (Removed = "parked-credit")
    /\ observedEpoch' = progressEpoch
    /\ UNCHANGED <<submissions, applied, catalogOpen, readerActive, detached,
                    freshGranted, durable, oldReused, progressEpoch>>

PollReady ==
    /\ request = "POLL"
    /\ freshGranted
    /\ request' = "READY"
    /\ dispatchCredit' = TRUE
    /\ UNCHANGED <<submissions, applied, catalogOpen, readerActive, detached,
                    freshGranted, durable, oldReused, progressEpoch, observedEpoch>>

DuplicateSubmit ==
    /\ Removed = "client-retry"
    /\ request = "PARKED"
    /\ submissions' = submissions + 1
    /\ UNCHANGED <<request, dispatchCredit, applied, catalogOpen, readerActive,
                    detached, freshGranted, durable, oldReused,
                    progressEpoch, observedEpoch>>

Apply ==
    /\ ~applied
    /\ applied' = TRUE
    /\ progressEpoch' = progressEpoch + 1
    /\ UNCHANGED <<request, submissions, dispatchCredit, catalogOpen,
                    readerActive, detached, freshGranted, durable, oldReused,
                    observedEpoch>>

CloseCatalog ==
    /\ applied
    /\ catalogOpen
    /\ catalogOpen' = FALSE
    /\ progressEpoch' = progressEpoch + 1
    /\ UNCHANGED <<request, submissions, dispatchCredit, applied,
                    readerActive, detached, freshGranted, durable, oldReused,
                    observedEpoch>>

ReaderExit ==
    /\ ~catalogOpen
    /\ readerActive
    /\ readerActive' = FALSE
    /\ progressEpoch' = progressEpoch + 1
    /\ UNCHANGED <<request, submissions, dispatchCredit, applied, catalogOpen,
                    detached, freshGranted, durable, oldReused, observedEpoch>>

Detach ==
    /\ ~detached
    /\ (applied \/ Removed = "detach-before-apply")
    /\ (~catalogOpen \/ Removed = "detach-before-catalog-close")
    /\ (~readerActive \/ Removed = "detach-before-grace")
    /\ detached' = TRUE
    /\ progressEpoch' = progressEpoch + 1
    /\ UNCHANGED <<request, submissions, dispatchCredit, applied, catalogOpen,
                    readerActive, freshGranted, durable, oldReused, observedEpoch>>

GrantFresh ==
    /\ ~freshGranted
    /\ (detached \/ Removed = "time-authorizes-grant")
    /\ (Removed # "wait-for-d" \/ durable)
    /\ freshGranted' = TRUE
    /\ progressEpoch' = progressEpoch + 1
    /\ UNCHANGED <<request, submissions, dispatchCredit, applied, catalogOpen,
                    readerActive, detached, durable, oldReused, observedEpoch>>

ObserveProgress ==
    /\ Removed # "missing-wake"
    /\ request = "PARKED"
    /\ observedEpoch < progressEpoch
    /\ request' = IF freshGranted THEN "READY" ELSE "POLL"
    /\ observedEpoch' = progressEpoch
    /\ dispatchCredit' = (freshGranted)
    /\ UNCHANGED <<submissions, applied, catalogOpen, readerActive, detached,
                    freshGranted, durable, oldReused, progressEpoch>>

PublishCQ ==
    /\ request = "READY"
    /\ request' = "DONE"
    /\ dispatchCredit' = FALSE
    /\ UNCHANGED <<submissions, applied, catalogOpen, readerActive, detached,
                    freshGranted, durable, oldReused, progressEpoch, observedEpoch>>

AdvanceDurable ==
    /\ detached
    /\ ~durable
    /\ durable' = TRUE
    /\ progressEpoch' = progressEpoch + 1
    /\ UNCHANGED <<request, submissions, dispatchCredit, applied, catalogOpen,
                    readerActive, detached, freshGranted, oldReused, observedEpoch>>

ReuseOld ==
    /\ detached
    /\ ~oldReused
    /\ (durable \/ Removed = "reuse-before-d")
    /\ oldReused' = TRUE
    /\ UNCHANGED <<request, submissions, dispatchCredit, applied, catalogOpen,
                    readerActive, detached, freshGranted, durable,
                    progressEpoch, observedEpoch>>

Next == Submit \/ Park \/ PollReady \/ DuplicateSubmit \/ Apply \/ CloseCatalog \/
        ReaderExit \/ Detach \/ GrantFresh \/ ObserveProgress \/ PublishCQ \/
        AdvanceDurable \/ ReuseOld

Spec == Init /\ [][Next]_vars /\ WF_vars(Submit) /\ WF_vars(Park) /\ WF_vars(PollReady) /\
        WF_vars(Apply) /\ WF_vars(CloseCatalog) /\ WF_vars(ReaderExit) /\
        WF_vars(Detach) /\ WF_vars(GrantFresh) /\ WF_vars(ObserveProgress) /\
        WF_vars(PublishCQ)

TypeOK ==
    /\ request \in RequestStates
    /\ submissions \in Nat
    /\ dispatchCredit \in BOOLEAN
    /\ applied \in BOOLEAN
    /\ catalogOpen \in BOOLEAN
    /\ readerActive \in BOOLEAN
    /\ detached \in BOOLEAN
    /\ freshGranted \in BOOLEAN
    /\ durable \in BOOLEAN
    /\ oldReused \in BOOLEAN
    /\ progressEpoch \in Nat
    /\ observedEpoch \in Nat

SingleSubmission == submissions <= 1
NoParkedCredit == request = "PARKED" => ~dispatchCredit
DetachRequiresApply == detached => applied
DetachRequiresCatalogClose == detached => ~catalogOpen
DetachRequiresGrace == detached => ~readerActive
FreshGrantRequiresDetach == freshGranted => detached
ReuseRequiresDurable == oldReused => durable
Completes == <>(request = "DONE")

=============================================================================
