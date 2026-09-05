------------------------- MODULE MetadataWalTail -------------------------
EXTENDS Naturals, TLC
CONSTANT Scenario, Removed
VARIABLES wal, layoutD, attrs, cursor, frameAttrs, frameCursor,
          replied, peerReceipt, peerD, checkpointed, crashed, recovered
vars == <<wal, layoutD, attrs, cursor, frameAttrs, frameCursor,
          replied, peerReceipt, peerD, checkpointed, crashed, recovered>>
Init == /\ wal = (Removed # "wal-before-reply") /\ layoutD = FALSE
        /\ attrs = 0 /\ cursor = 0 /\ frameAttrs = 0 /\ frameCursor = 0
        /\ replied = FALSE /\ peerReceipt = FALSE /\ peerD = FALSE /\ checkpointed = FALSE
        /\ crashed = FALSE /\ recovered = 0
Layout == /\ ~crashed /\ ~layoutD /\ layoutD' = TRUE
          /\ UNCHANGED <<wal, attrs, cursor, frameAttrs, frameCursor,
               replied, peerReceipt, peerD, checkpointed, crashed, recovered>>
\* Actual destructive work is durably completed first. Only the metadata
\* after-image/replay cursor is deferred; this is not relaxed data durability.
Apply == /\ ~crashed /\ cursor = 0
         /\ (layoutD \/ Removed = "layout-before-tail")
         /\ (wal \/ Removed = "wal-before-reply")
         /\ (peerReceipt \/ Removed # "tail-independence")
         /\ attrs' = 1 /\ cursor' = 1
         /\ UNCHANGED <<wal, layoutD, frameAttrs, frameCursor, replied,
              peerReceipt, peerD, checkpointed, crashed, recovered>>
Reply == /\ ~crashed /\ cursor = 1 /\ ~replied /\ replied' = TRUE
         /\ peerD' = IF Removed = "no-unrelated-D" THEN TRUE ELSE peerD
         /\ UNCHANGED <<wal, layoutD, attrs, cursor, frameAttrs, frameCursor,
              peerReceipt, checkpointed, crashed, recovered>>
\* An idle peer resumes/flushes only after the metadata syscall replies.
Receipt == /\ ~crashed /\ replied /\ ~peerReceipt /\ peerReceipt' = TRUE
           /\ UNCHANGED <<wal, layoutD, attrs, cursor, frameAttrs, frameCursor,
                replied, peerD, checkpointed, crashed, recovered>>
Frame == /\ ~crashed /\ cursor = 1 /\ peerReceipt /\ frameCursor = 0
         /\ Scenario # "before-frame"
         /\ frameCursor' = cursor
         /\ frameAttrs' = IF Removed = "paired-afterimage" THEN 0 ELSE attrs
         /\ peerD' = TRUE
         /\ UNCHANGED <<wal, layoutD, attrs, cursor, replied, peerReceipt,
              checkpointed, crashed, recovered>>
Checkpoint == /\ ~crashed /\ Scenario = "checkpoint" /\ replied /\ peerReceipt
              /\ ~checkpointed
              /\ (frameCursor = cursor \/ Removed = "checkpoint-frame")
              /\ wal' = FALSE /\ checkpointed' = TRUE
              /\ UNCHANGED <<layoutD, attrs, cursor, frameAttrs, frameCursor,
                   replied, peerReceipt, peerD, crashed, recovered>>
Crash == /\ ~crashed /\ replied /\ Scenario # "live"
         /\ CASE Scenario = "before-frame" -> frameCursor = 0
              [] Scenario = "after-frame" -> frameCursor = 1
              [] OTHER -> checkpointed
         /\ crashed' = TRUE
         \* Startup's existing attributes take precedence over namespace
         \* snapshots. Retained ahead-WAL replays idempotently, not by time.
         /\ recovered' = IF frameCursor = 0 /\ wal THEN 1 ELSE frameAttrs
         /\ UNCHANGED <<wal, layoutD, attrs, cursor, frameAttrs, frameCursor,
              replied, peerReceipt, peerD, checkpointed>>
Next == Layout \/ Apply \/ Reply \/ Receipt \/ Frame \/ Checkpoint \/ Crash
Spec == Init /\ [][Next]_vars /\ WF_vars(Layout) /\ WF_vars(Apply)
        /\ WF_vars(Reply) /\ WF_vars(Receipt) /\ WF_vars(Frame)
        /\ WF_vars(Checkpoint) /\ WF_vars(Crash)
TypeOK == /\ <<wal, layoutD, replied, peerReceipt, peerD, checkpointed, crashed>>
                \in BOOLEAN \X BOOLEAN \X BOOLEAN \X BOOLEAN \X BOOLEAN \X BOOLEAN \X BOOLEAN
          /\ attrs \in 0..1 /\ cursor \in 0..1 /\ frameAttrs \in 0..1
          /\ frameCursor \in 0..1 /\ recovered \in 0..1
WalBeforeReply == replied => (wal \/ checkpointed)
LayoutBeforeTail == cursor = 1 => layoutD
PairedFrame == frameCursor = frameAttrs
NoFalseD == peerD => peerReceipt
CheckpointSafe == checkpointed => frameCursor = 1 /\ frameAttrs = 1
RecoverySafe == crashed => recovered = 1
Completes == IF Scenario = "live" THEN <>(replied /\ peerD) ELSE <>crashed
=============================================================================
