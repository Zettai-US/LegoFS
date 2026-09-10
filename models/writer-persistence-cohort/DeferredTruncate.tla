--------------------------- MODULE DeferredTruncate ---------------------------
EXTENDS Naturals
CONSTANTS Route, Removed
VARIABLES wal, visibleOld, durableOld, peerReceipt, retirementHeld,
          returned, reused, crashed, recoveredOld
vars == <<wal, visibleOld, durableOld, peerReceipt, retirementHeld,
          returned, reused, crashed, recoveredOld>>
Init == /\ Route = "truncate" /\ wal = (Removed # "missing-wal")
        /\ visibleOld = TRUE /\ durableOld = TRUE /\ peerReceipt = FALSE
        /\ retirementHeld = FALSE /\ returned = FALSE /\ reused = FALSE
        /\ crashed = FALSE /\ recoveredOld = TRUE
Truncate == /\ ~returned /\ ~crashed
            /\ (Removed # "global-wait" \/ peerReceipt)
            /\ visibleOld' = FALSE /\ returned' = TRUE
            /\ retirementHeld' = (Removed # "missing-retirement")
            /\ UNCHANGED <<wal, durableOld, peerReceipt, reused, crashed, recoveredOld>>
PeerFlush == /\ returned /\ ~peerReceipt /\ peerReceipt' = TRUE
             /\ UNCHANGED <<wal, visibleOld, durableOld, retirementHeld,
                             returned, reused, crashed, recoveredOld>>
DurableCut == /\ peerReceipt /\ ~visibleOld /\ durableOld
              /\ durableOld' = FALSE /\ retirementHeld' = FALSE
              /\ UNCHANGED <<wal, visibleOld, peerReceipt, returned, reused, crashed, recoveredOld>>
Reuse == /\ ~visibleOld /\ ~retirementHeld /\ ~reused
         /\ reused' = TRUE
         /\ UNCHANGED <<wal, visibleOld, durableOld, peerReceipt,
                         retirementHeld, returned, crashed, recoveredOld>>
Crash == /\ returned /\ ~crashed /\ crashed' = TRUE
         /\ recoveredOld' = (durableOld /\ ~wal)
         /\ UNCHANGED <<wal, visibleOld, durableOld, peerReceipt,
                         retirementHeld, returned, reused>>
Next == Truncate \/ PeerFlush \/ DurableCut \/ Reuse \/ Crash
Spec == Init /\ [][Next]_vars /\ WF_vars(Truncate)
NoReuseBeforeD == ~reused \/ ~durableOld
NoLostTruncate == ~crashed \/ ~returned \/ ~recoveredOld
Completes == <>returned
=============================================================================
