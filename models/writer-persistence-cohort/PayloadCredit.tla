--------------------------- MODULE PayloadCredit ---------------------------
EXTENDS Naturals, Sequences, TLC
CONSTANT Removed
VARIABLES a, b, queue, peerActive, closed, waiting, cleanA, cleanB
vars == <<a, b, queue, peerActive, closed, waiting, cleanA, cleanB>>
States == {"NEW", "RESERVED", "QUEUED", "CLEANED", "DRAINED", "DONE"}
Outstanding(s) == s \notin {"NEW", "DONE"}
ActualBytes == (IF Outstanding(a) THEN 3 ELSE 0) + (IF Outstanding(b) THEN 4 ELSE 0)
Charged(s) == Outstanding(s) /\ ~(Removed = "early-credit" /\ s = "DRAINED")
ChargedBytes == (IF Charged(a) THEN 3 ELSE 0) + (IF Charged(b) THEN 4 ELSE 0)
Init == /\ a = "RESERVED" /\ b = "NEW" /\ queue = <<>>
        /\ peerActive = TRUE /\ closed = FALSE /\ waiting = FALSE
        /\ cleanA = FALSE /\ cleanB = FALSE
\* An already admitted peer may still own an unqueued reservation.
PeerEnqueue == /\ a = "RESERVED" /\ peerActive
               /\ a' = "QUEUED" /\ peerActive' = FALSE
               /\ queue' = Append(queue, "A")
               /\ UNCHANGED <<b, closed, waiting, cleanA, cleanB>>
Reserve == /\ b = "NEW"
           /\ ChargedBytes + 4 <= 4 \/ Removed = "no-byte-bound"
           /\ b' = "RESERVED" /\ waiting' = FALSE /\ closed' = FALSE
           /\ UNCHANGED <<a, queue, peerActive, cleanA, cleanB>>
Pressure == /\ b = "NEW" /\ ~closed /\ ~waiting /\ ChargedBytes + 4 > 4
            /\ closed' = TRUE
            /\ waiting' = (Removed = "no-pressure-flush")
            /\ UNCHANGED <<a, b, queue, peerActive, cleanA, cleanB>>
\* Exclusive close waits for the peer to enqueue before capturing the cut.
PressureFlush == /\ closed /\ ~waiting /\ b = "NEW"
                 /\ ~peerActive \/ Removed = "no-quiescence"
                 /\ queue' = Append(queue, "F") /\ waiting' = TRUE
                 /\ UNCHANGED <<a, b, peerActive, closed, cleanA, cleanB>>
EnqueueB == /\ b = "RESERVED"
            /\ b' = "QUEUED" /\ closed' = TRUE
            \* This cohort fills the byte budget: existing full-budget drain.
            /\ queue' = queue \o <<"B", "F">>
            /\ UNCHANGED <<a, peerActive, waiting, cleanA, cleanB>>
CleanA == /\ queue # <<>> /\ Head(queue) = "A" /\ a = "QUEUED"
          /\ a' = "CLEANED" /\ cleanA' = (Removed # "omit-clean")
          /\ queue' = Tail(queue)
          /\ UNCHANGED <<b, peerActive, closed, waiting, cleanB>>
CleanB == /\ queue # <<>> /\ Head(queue) = "B" /\ b = "QUEUED"
          /\ b' = "CLEANED" /\ cleanB' = (Removed # "omit-clean")
          /\ queue' = Tail(queue)
          /\ UNCHANGED <<a, peerActive, closed, waiting, cleanA>>
Drain == /\ queue # <<>> /\ Head(queue) = "F"
         /\ a' = IF a = "CLEANED" THEN "DRAINED" ELSE a
         /\ b' = IF b = "CLEANED" THEN "DRAINED" ELSE b
         /\ queue' = Tail(queue)
         /\ UNCHANGED <<peerActive, closed, waiting, cleanA, cleanB>>
ReceiptA == /\ a = "DRAINED" /\ a' = "DONE"
            /\ UNCHANGED <<b, queue, peerActive, closed, waiting, cleanA, cleanB>>
ReceiptB == /\ b = "DRAINED" /\ b' = "DONE"
            /\ UNCHANGED <<a, queue, peerActive, closed, waiting, cleanA, cleanB>>
Next == PeerEnqueue \/ Reserve \/ Pressure \/ PressureFlush \/ EnqueueB
        \/ CleanA \/ CleanB \/ Drain \/ ReceiptA \/ ReceiptB
Spec == Init /\ [][Next]_vars
        /\ WF_vars(PeerEnqueue) /\ WF_vars(Reserve) /\ WF_vars(Pressure)
        /\ WF_vars(PressureFlush) /\ WF_vars(EnqueueB)
        /\ WF_vars(CleanA) /\ WF_vars(CleanB) /\ WF_vars(Drain)
        /\ WF_vars(ReceiptA) /\ WF_vars(ReceiptB)
TypeOK == /\ a \in States /\ b \in States /\ queue \in Seq({"A", "B", "F"})
          /\ peerActive \in BOOLEAN /\ closed \in BOOLEAN /\ waiting \in BOOLEAN
          /\ cleanA \in BOOLEAN /\ cleanB \in BOOLEAN
BoundedPending == ActualBytes <= 4
NoFalseD == /\ (a \in {"DRAINED", "DONE"} => cleanA)
            /\ (b \in {"DRAINED", "DONE"} => cleanB)
Completes == <>(a = "DONE" /\ b = "DONE")
=============================================================================
