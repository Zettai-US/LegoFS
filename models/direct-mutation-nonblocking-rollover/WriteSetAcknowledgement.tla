-------------------- MODULE WriteSetAcknowledgement --------------------
EXTENDS Naturals
CONSTANTS Scenario, Removed
VARIABLES live, liveTag, durable, dirty, captured, cutValue, cutTag, nextTag,
          liveWritten, overlayWritten, committed, ackTag, ackAvailable, acked, done
vars == <<live, liveTag, durable, dirty, captured, cutValue, cutTag, nextTag,
          liveWritten, overlayWritten, committed, ackTag, ackAvailable, acked, done>>
Init == /\ live = IF Scenario = "aba" THEN 2 ELSE 1
        /\ liveTag = live /\ durable = IF Scenario = "aba" THEN 1 ELSE 0
        /\ dirty = TRUE /\ captured = FALSE /\ cutValue = 0 /\ cutTag = 0
        /\ nextTag = liveTag + 1 /\ liveWritten = FALSE /\ overlayWritten = FALSE
        /\ committed = FALSE /\ ackTag = 1 /\ ackAvailable = (Scenario = "aba")
        /\ acked = FALSE /\ done = FALSE
Capture == /\ ~captured /\ ~done /\ captured' = TRUE
           /\ cutValue' = live /\ cutTag' = liveTag
           /\ ackAvailable' = (ackAvailable \/ (Removed = "early-ack"))
           /\ ackTag' = IF Removed = "early-ack" THEN liveTag ELSE ackTag
           /\ UNCHANGED <<live, liveTag, durable, dirty, nextTag, liveWritten,
                           overlayWritten, committed, acked, done>>
LiveWrite == /\ captured /\ ~liveWritten /\ ~done
             /\ live' = IF Scenario = "aba" THEN 1 ELSE 2
             /\ liveTag' = nextTag /\ nextTag' = nextTag + 1
             /\ dirty' = TRUE /\ liveWritten' = TRUE
             /\ UNCHANGED <<durable, captured, cutValue, cutTag, overlayWritten,
                             committed, ackTag, ackAvailable, acked, done>>
Overlay == /\ Scenario = "branch" /\ captured /\ ~committed /\ ~overlayWritten
           /\ cutValue' = 3
           /\ cutTag' = IF Removed = "branch-identity" THEN cutTag + 1 ELSE nextTag
           /\ nextTag' = nextTag + 1 /\ overlayWritten' = TRUE
           /\ UNCHANGED <<live, liveTag, durable, dirty, captured, liveWritten,
                           committed, ackTag, ackAvailable, acked, done>>
Commit == /\ captured /\ ~committed /\ ~done
          /\ (Scenario # "branch" \/ overlayWritten)
          /\ durable' = cutValue /\ committed' = TRUE
          /\ ackTag' = cutTag /\ ackAvailable' = TRUE
          /\ UNCHANGED <<live, liveTag, dirty, captured, cutValue, cutTag, nextTag,
                          liveWritten, overlayWritten, acked, done>>
Ack == /\ ackAvailable /\ ~acked /\ captured /\ ~done
       /\ dirty' = IF Removed = "generation" THEN FALSE
                    ELSE IF Removed = "value-only" THEN dirty /\ (live # durable)
                    ELSE dirty /\ (liveTag # ackTag)
       /\ acked' = TRUE
       /\ UNCHANGED <<live, liveTag, durable, captured, cutValue, cutTag, nextTag,
                       liveWritten, overlayWritten, committed, ackTag, ackAvailable, done>>
Finish == /\ committed /\ acked /\ liveWritten /\ ~done
          /\ durable' = live /\ dirty' = FALSE /\ done' = TRUE
          /\ UNCHANGED <<live, liveTag, captured, cutValue, cutTag, nextTag,
                          liveWritten, overlayWritten, committed, ackTag, ackAvailable, acked>>
Next == Capture \/ LiveWrite \/ Overlay \/ Commit \/ Ack \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
UncommittedRuntimeRemainsDirty == (live # durable) => dirty
RecoveryMatchesAtClosure == done => durable = live
Completes == <>done
=============================================================================
