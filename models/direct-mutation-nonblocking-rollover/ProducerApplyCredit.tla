----------------------- MODULE ProducerApplyCredit -----------------------
EXTENDS Naturals, TLC
CONSTANTS Removed, Total, CreditLimit, BatchLimit
VARIABLES visible, applied, durable, producer, pinned, batchWork, reused
vars == <<visible, applied, durable, producer, pinned, batchWork, reused>>
Init == /\ visible = 0 /\ applied = 0 /\ durable = 0
        /\ producer = "TRY" /\ pinned = FALSE
        /\ batchWork = 0 /\ reused = FALSE
Pin == /\ producer = "TRY" /\ visible < Total
       /\ producer' = "PINNED" /\ pinned' = TRUE
       /\ UNCHANGED <<visible, applied, durable, batchWork, reused>>
Append == /\ producer = "PINNED"
          /\ visible - applied < CreditLimit \/ Removed = "no-credit-bound"
          /\ visible' = visible + 1
          /\ producer' = IF visible' = Total THEN "FINISHED" ELSE "TRY"
          /\ pinned' = FALSE
          /\ UNCHANGED <<applied, durable, batchWork, reused>>
Deny == /\ producer = "PINNED" /\ visible - applied >= CreditLimit
        /\ Removed # "no-credit-bound"
        /\ producer' = "WAIT"
        /\ pinned' = (Removed = "retain-admission")
        /\ UNCHANGED <<visible, applied, durable, batchWork, reused>>
Retry == /\ producer = "WAIT" /\ visible - applied < CreditLimit
         /\ producer' = "TRY" /\ pinned' = FALSE
         /\ UNCHANGED <<visible, applied, durable, batchWork, reused>>
Apply ==
    /\ applied < visible
    \* Conservatively include an authority barrier that needs reader quiescence.
    /\ ~pinned
    /\ Removed # "apply-waits-for-d" \/ durable = visible
    \* Full create-only prefixes must progress; a final short suffix is synced.
    /\ visible - applied >= BatchLimit \/ producer = "FINISHED"
    /\ LET available == visible - applied
           limit == IF Removed = "unbounded-batch" THEN Total ELSE BatchLimit
           work == IF available < limit THEN available ELSE limit
       IN /\ applied' = applied + work /\ batchWork' = work
    /\ UNCHANGED <<visible, durable, producer, pinned, reused>>
Drain == /\ producer = "FINISHED" /\ applied = visible /\ durable < applied
         /\ durable' = applied
         /\ UNCHANGED <<visible, applied, producer, pinned, batchWork, reused>>
Reuse == /\ applied = Total /\ ~reused
         /\ durable = Total \/ Removed = "reuse-before-d"
         /\ reused' = TRUE
         /\ UNCHANGED <<visible, applied, durable, producer, pinned, batchWork>>
Next == Pin \/ Append \/ Deny \/ Retry \/ Apply \/ Drain \/ Reuse
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Pin) /\ WF_vars(Append) /\ WF_vars(Deny) /\ WF_vars(Retry)
        /\ WF_vars(Apply) /\ WF_vars(Drain) /\ WF_vars(Reuse)
TypeOK == /\ visible \in 0..Total /\ applied \in 0..visible
          /\ durable \in 0..applied /\ pinned \in BOOLEAN /\ reused \in BOOLEAN
          /\ producer \in {"TRY", "PINNED", "WAIT", "FINISHED"}
          /\ batchWork \in 0..Total
BoundedUnappliedTail == visible - applied <= CreditLimit
BoundedWorkerBatch == batchWork <= BatchLimit
WaitReleasesAdmission == producer = "WAIT" => ~pinned
ReuseRequiresD == reused => durable = Total
Completes == <>reused
=============================================================================
