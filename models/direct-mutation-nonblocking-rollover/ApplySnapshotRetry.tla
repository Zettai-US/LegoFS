----------------------- MODULE ApplySnapshotRetry -----------------------
EXTENDS Integers, TLC
CONSTANTS RetryChanging, ValidateSnapshot
VARIABLES writer, worker, generation, captured, badApply
vars == <<writer, worker, generation, captured, badApply>>
Init == /\ writer = "IDLE" /\ worker = "READ"
        /\ generation = 0 /\ captured = -1 /\ badApply = FALSE
BeginWrite == /\ writer = "IDLE" /\ writer' = "BUSY"
              /\ UNCHANGED <<worker, generation, captured, badApply>>
FinishWrite == /\ writer = "BUSY" /\ writer' = "DONE"
               /\ generation' = generation + 1
               /\ UNCHANGED <<worker, captured, badApply>>
Read == /\ worker = "READ" /\ writer # "BUSY"
        /\ captured' = generation /\ worker' = "VALIDATE"
        /\ UNCHANGED <<writer, generation, badApply>>
ReadBusy == /\ worker = "READ" /\ writer = "BUSY"
            /\ worker' = IF RetryChanging THEN "RETRY" ELSE "FAILED"
            /\ UNCHANGED <<writer, generation, captured, badApply>>
Stable == writer # "BUSY" /\ captured = generation
Validate == /\ worker = "VALIDATE"
            /\ IF ValidateSnapshot /\ ~Stable
                  THEN /\ worker' = IF RetryChanging THEN "RETRY" ELSE "FAILED"
                       /\ UNCHANGED badApply
                  ELSE /\ worker' = "APPLIED"
                       /\ badApply' = ~Stable
            /\ UNCHANGED <<writer, generation, captured>>
Retry == /\ worker = "RETRY" /\ worker' = "READ"
         /\ captured' = -1
         /\ UNCHANGED <<writer, generation, badApply>>
Next == BeginWrite \/ FinishWrite \/ Read \/ ReadBusy \/ Validate \/ Retry
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(BeginWrite) /\ WF_vars(FinishWrite)
        /\ WF_vars(Read) /\ WF_vars(ReadBusy)
        /\ WF_vars(Validate) /\ WF_vars(Retry)
TypeOK == /\ writer \in {"IDLE", "BUSY", "DONE"}
          /\ worker \in {"READ", "VALIDATE", "RETRY", "APPLIED", "FAILED"}
          /\ generation \in 0..1 /\ captured \in -1..1
          /\ badApply \in BOOLEAN
NoFalseFailure == worker # "FAILED"
NoUnvalidatedApply == ~badApply
EventuallyApplied == <>(worker = "APPLIED")
=============================================================================
