------------------------ MODULE ReadyCommitGroups ------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Removed
Requests == 1..3
VARIABLES submitted, pending, active, committed, replied, leader, stopping,
          batchCommitted
vars == <<submitted, pending, active, committed, replied, leader, stopping,
          batchCommitted>>
Init == /\ submitted = {} /\ pending = {} /\ active = {}
        /\ committed = {} /\ replied = {} /\ leader = FALSE
        /\ stopping = FALSE /\ batchCommitted = FALSE
Enqueue(r) == /\ r \notin submitted
              /\ submitted' = submitted \cup {r}
              /\ pending' = pending \cup {r} /\ leader' = TRUE
              /\ UNCHANGED <<active, committed, replied, stopping, batchCommitted>>
Take == /\ leader /\ active = {} /\ pending # {}
        /\ LET cohort == IF Removed = "bound" THEN pending
                         ELSE CHOOSE c \in SUBSET pending:
                             Cardinality(c) = IF Cardinality(pending) > 2
                                              THEN 2 ELSE Cardinality(pending)
           IN /\ active' = cohort /\ pending' = pending \ cohort
              /\ replied' = IF Removed = "commit-before-reply"
                            THEN replied \cup cohort ELSE replied
        /\ batchCommitted' = FALSE
        /\ UNCHANGED <<submitted, committed, leader, stopping>>
Commit == /\ active # {} /\ ~batchCommitted
          /\ committed' = committed \cup active /\ batchCommitted' = TRUE
          /\ UNCHANGED <<submitted, pending, active, replied, leader, stopping>>
Reply == /\ active # {} /\ batchCommitted
         /\ replied' = replied \cup active /\ active' = {}
         /\ batchCommitted' = FALSE
         /\ UNCHANGED <<submitted, pending, committed, leader, stopping>>
Empty == /\ leader /\ active = {} /\ pending = {} /\ ~stopping
         /\ leader' = (Removed = "atomic-exit")
         /\ stopping' = (Removed = "atomic-exit")
         /\ UNCHANGED <<submitted, pending, active, committed, replied, batchCommitted>>
Stop == /\ stopping /\ leader' = FALSE /\ stopping' = FALSE
        /\ UNCHANGED <<submitted, pending, active, committed, replied, batchCommitted>>
Next == (\E r \in Requests: Enqueue(r)) \/ Take \/ Commit \/ Reply \/ Empty \/ Stop
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
Bounded == Cardinality(active) <= 2
ReplyHasCommit == replied \subseteq committed
Conservation == pending \cup active \cup replied = submitted
AllReadyRequestsComplete == <>(replied = Requests)
=============================================================================
