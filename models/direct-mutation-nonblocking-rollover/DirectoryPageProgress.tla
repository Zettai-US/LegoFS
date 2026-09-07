----------------------- MODULE DirectoryPageProgress -----------------------
EXTENDS Naturals, Sequences
CONSTANT Removed
VARIABLES base, captured, delivered, offset, token, changed, restarted,
          done, invalidAccepted, lastChunk
vars == <<base, captured, delivered, offset, token, changed, restarted,
          done, invalidAccepted, lastChunk>>
Init == /\ base = <<1, 2, 3, 4>> /\ captured = base
        /\ delivered = <<>> /\ offset = 0 /\ token = 1
        /\ changed = FALSE /\ restarted = FALSE /\ done = FALSE
        /\ invalidAccepted = FALSE /\ lastChunk = 0
Change == /\ ~changed /\ base' = <<1, 2, 8, 9>> /\ changed' = TRUE
          /\ UNCHANGED <<captured, delivered, offset, token, restarted,
                          done, invalidAccepted, lastChunk>>
Restart == /\ ~done /\ ~restarted
           /\ captured' = base /\ delivered' = <<>> /\ offset' = 0
           /\ token' = token + 1 /\ restarted' = TRUE
           /\ UNCHANGED <<base, changed, done, invalidAccepted, lastChunk>>
Page == /\ ~done
        /\ LET source == IF Removed = "snapshot" THEN base ELSE captured
               end == IF offset + 2 < Len(source) THEN offset + 2 ELSE Len(source)
           IN /\ delivered' = delivered \o SubSeq(source, offset + 1, end)
              /\ offset' = end /\ done' = (end = Len(source))
              /\ lastChunk' = end - offset
        /\ UNCHANGED <<base, captured, token, changed, restarted, invalidAccepted>>
StaleToken == /\ restarted /\ ~done /\ Removed = "identity"
              /\ invalidAccepted' = TRUE
              /\ UNCHANGED <<base, captured, delivered, offset, token, changed,
                              restarted, done, lastChunk>>
SkippedOffset == /\ ~done /\ Removed = "offset"
                 /\ invalidAccepted' = TRUE
                 /\ UNCHANGED <<base, captured, delivered, offset, token,
                                 changed, restarted, done, lastChunk>>
Next == Change \/ Restart \/ Page \/ StaleToken \/ SkippedOffset
Spec == Init /\ [][Next]_vars /\ WF_vars(Page)
FixedCell == lastChunk <= 2
OneSnapshot == delivered = SubSeq(captured, 1, Len(delivered))
ExactContinuation == ~invalidAccepted
CompleteSnapshot == done => delivered = captured
Completes == <>done
=============================================================================
