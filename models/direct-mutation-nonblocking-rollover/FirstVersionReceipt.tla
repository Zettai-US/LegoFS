------------------------ MODULE FirstVersionReceipt ------------------------
EXTENDS Naturals
CONSTANTS Removed, Scenario
VARIABLES stage, eligible, layoutPublished, receipts, dependencies, persisted,
          directClose, done
vars == <<stage, eligible, layoutPublished, receipts, dependencies, persisted,
          directClose, done>>
Init == /\ stage = "private" /\ eligible = TRUE /\ layoutPublished = FALSE
        /\ receipts = 0 /\ dependencies = 0 /\ persisted = FALSE
        /\ directClose = FALSE /\ done = FALSE
Submit == /\ Scenario = "fsync" /\ stage = "private" /\ stage' = "submitted"
          /\ eligible' = (Removed = "first-version")
          /\ UNCHANGED <<layoutPublished, receipts, dependencies, persisted,
                          directClose, done>>
PublishAndFsync == /\ stage = "submitted" /\ stage' = "partial-overwrite"
                   /\ layoutPublished' = TRUE /\ dependencies' = 1
                   /\ receipts' = 1 /\ persisted' = TRUE
                   /\ UNCHANGED <<eligible, directClose, done>>
Close == /\ stage = "partial-overwrite" /\ stage' = "closed"
         /\ directClose' = eligible
         /\ receipts' = IF eligible THEN receipts + 1 ELSE receipts
         \* COW fills untouched bytes at the authority and persists the new
         \* physical generation. It does not promise another writer ticket.
         /\ UNCHANGED <<eligible, layoutPublished, dependencies, persisted, done>>
Finish == /\ stage = "closed" /\ done' = TRUE /\ stage' = "done"
          /\ UNCHANGED <<eligible, layoutPublished, receipts, dependencies,
                          persisted, directClose>>
Truncate == /\ Scenario \in {"truncate-fd", "truncate-path"}
            /\ stage = "private" /\ stage' = "expanded-hole"
            /\ eligible' = (Removed = "truncate-first-version")
            /\ UNCHANGED <<layoutPublished, receipts, dependencies, persisted,
                            directClose, done>>
FirstWrite == /\ stage = "expanded-hole"
              /\ stage' = IF Removed = "eof-layout" THEN "error" ELSE "partial-overwrite"
              /\ persisted' = TRUE
              /\ UNCHANGED <<eligible, layoutPublished, receipts, dependencies,
                              directClose, done>>
Next == Submit \/ PublishAndFsync \/ Truncate \/ FirstWrite \/ Close \/ Finish
HoleExtensionDoesNotRejectFirstWrite == stage # "error"
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
NoOrphanReceipt == receipts = dependencies
NoSecondDirectVersion == ~directClose
ClosureHasEvidence == done => persisted
Completes == <>done
=============================================================================
