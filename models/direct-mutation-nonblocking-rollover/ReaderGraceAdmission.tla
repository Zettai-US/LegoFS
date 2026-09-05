----------------------- MODULE ReaderGraceAdmission -----------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANT Removed
Readers == {1, 2}
Receipts == {1, 2}
VARIABLES reader, receipt, accepted, durable, reclaimed, unsafeReuse
vars == <<reader, receipt, accepted, durable, reclaimed, unsafeReuse>>

\* One saturated ordinary-dispatch wave: its owners wait for every captured
\* reader to leave before reclaiming. Each reader entered before that close,
\* and must obtain a base SQ/CQ response before releasing its real protection.
\* A concurrent persistence cut can close CQ publication until both receipts
\* have entered the ledger. No timeout or fabricated receipt advances D.
Init == /\ reader = [r \in Readers |-> "QUEUED"]
        /\ receipt = [r \in Receipts |-> "QUEUED"]
        /\ accepted = {} /\ durable = FALSE
        /\ reclaimed = FALSE /\ unsafeReuse = FALSE
ReaderSlots == {r \in Readers : reader[r] = "CQWAIT"}
ReceiptSlots == {r \in Receipts : receipt[r] = "DISPATCH"}

AdmitReader(r) ==
    /\ reader[r] = "QUEUED" /\ Removed # "reader-reserve"
    /\ (Cardinality(ReaderSlots) < 1 \/ Removed = "reader-bound")
    /\ (Removed # "shared-reserve" \/ ReceiptSlots = {})
    /\ reader' = [reader EXCEPT ![r] = "CQWAIT"]
    /\ UNCHANGED <<receipt, accepted, durable, reclaimed, unsafeReuse>>
AdmitReceipt(r) ==
    /\ receipt[r] = "QUEUED" /\ Removed # "receipt-reserve"
    /\ Cardinality(ReceiptSlots) < 1
    /\ (Removed # "shared-reserve" \/ ReaderSlots = {})
    /\ receipt' = [receipt EXCEPT ![r] = "DISPATCH"]
    /\ UNCHANGED <<reader, accepted, durable, reclaimed, unsafeReuse>>
AcceptReceipt(r) ==
    /\ receipt[r] = "DISPATCH"
    /\ receipt' = [receipt EXCEPT ![r] = "CQWAIT"]
    /\ accepted' = accepted \cup {r}
    /\ UNCHANGED <<reader, durable, reclaimed, unsafeReuse>>
CloseCut ==
    /\ ~durable /\ accepted = Receipts /\ durable' = TRUE
    /\ UNCHANGED <<reader, receipt, accepted, reclaimed, unsafeReuse>>
PublishReader(r) ==
    /\ reader[r] = "CQWAIT" /\ durable
    /\ reader' = [reader EXCEPT ![r] = "CQ"]
    /\ UNCHANGED <<receipt, accepted, durable, reclaimed, unsafeReuse>>
ConsumeReader(r) ==
    /\ reader[r] = "CQ"
    /\ reader' = [reader EXCEPT ![r] = "DONE"]
    /\ UNCHANGED <<receipt, accepted, durable, reclaimed, unsafeReuse>>
PublishReceipt(r) ==
    /\ receipt[r] = "CQWAIT" /\ durable
    /\ receipt' = [receipt EXCEPT ![r] = "DONE"]
    /\ UNCHANGED <<reader, accepted, durable, reclaimed, unsafeReuse>>
AllReadersDone == \A r \in Readers : reader[r] = "DONE"
Reclaim ==
    /\ ~reclaimed /\ durable
    /\ (AllReadersDone \/ Removed = "reader-protection")
    /\ reclaimed' = TRUE /\ unsafeReuse' = ~AllReadersDone
    /\ UNCHANGED <<reader, receipt, accepted, durable>>
Next == (\E r \in Readers : AdmitReader(r) \/ PublishReader(r) \/ ConsumeReader(r))
        \/ (\E r \in Receipts : AdmitReceipt(r) \/ AcceptReceipt(r) \/ PublishReceipt(r))
        \/ CloseCut \/ Reclaim
Spec == /\ Init /\ [][Next]_vars /\ WF_vars(CloseCut) /\ WF_vars(Reclaim)
        /\ (\A r \in Readers :
                /\ (Removed = "reader-fairness" \/ WF_vars(AdmitReader(r)))
                /\ WF_vars(PublishReader(r)) /\ WF_vars(ConsumeReader(r)))
        /\ (\A r \in Receipts :
                /\ WF_vars(AdmitReceipt(r)) /\ WF_vars(AcceptReceipt(r))
                /\ WF_vars(PublishReceipt(r)))
NoUnsafeReuse == ~unsafeReuse
BoundedProgress == Cardinality(ReaderSlots) <= 1 /\ Cardinality(ReceiptSlots) <= 1
NoInventedDurability == durable => accepted = Receipts
Completes == <>(reclaimed /\ AllReadersDone /\ (\A r \in Receipts : receipt[r] = "DONE"))
=============================================================================
