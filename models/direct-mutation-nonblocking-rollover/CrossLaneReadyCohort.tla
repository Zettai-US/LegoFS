-------------------------- MODULE CrossLaneReadyCohort -----------------------
EXTENDS Naturals, FiniteSets, Sequences

CONSTANT Removed

Lanes == {1, 2, 3}
RecordOrder == <<1, 2>>
Bound == 2

VARIABLES applied, rotation, lastCohort, replied

vars == <<applied, rotation, lastCohort, replied>>

NextLane(lane) == IF lane = 1 THEN 2 ELSE IF lane = 2 THEN 3 ELSE 1
Ready(lane) == Len(applied[lane]) < Len(RecordOrder)

FirstReady(start) ==
    IF Ready(start) THEN start
    ELSE IF Ready(NextLane(start)) THEN NextLane(start)
    ELSE IF Ready(NextLane(NextLane(start))) THEN NextLane(NextLane(start))
    ELSE 0

SecondReady(start, first) ==
    IF Ready(start) /\ start # first THEN start
    ELSE IF Ready(NextLane(start)) /\ NextLane(start) # first THEN NextLane(start)
    ELSE IF Ready(NextLane(NextLane(start))) /\ NextLane(NextLane(start)) # first
         THEN NextLane(NextLane(start))
    ELSE 0

FairCohort(start) ==
    LET first == FirstReady(start) IN
    IF first = 0 THEN {}
    ELSE LET second == SecondReady(start, first) IN
         IF second = 0 THEN {first} ELSE {first, second}

ChosenCohort ==
    IF Removed = "no-rotation"
    THEN IF Ready(1) THEN {1} ELSE {}
    ELSE IF Removed = "over-bound" /\ \A lane \in Lanes : applied[lane] = <<>>
         THEN Lanes
         ELSE FairCohort(rotation)

Init ==
    /\ applied = [lane \in Lanes |-> <<>>]
    /\ rotation = 1
    /\ lastCohort = 0
    /\ replied = {}

Round ==
    /\ ChosenCohort # {}
    /\ applied' = [lane \in Lanes |->
          IF lane \in ChosenCohort
          THEN Append(applied[lane], Len(applied[lane]) + 1)
          ELSE applied[lane]]
    /\ rotation' = IF Removed = "no-rotation" THEN 1 ELSE NextLane(rotation)
    /\ lastCohort' = Cardinality(ChosenCohort)
    /\ UNCHANGED replied

OutOfOrder ==
    /\ Removed = "lane-order"
    /\ applied[1] = <<>>
    /\ applied' = [applied EXCEPT ![1] = <<2>>]
    /\ UNCHANGED <<rotation, lastCohort, replied>>

Reply(lane) ==
    /\ lane \in Lanes \ replied
    /\ (Len(applied[lane]) = Len(RecordOrder) \/ Removed = "reply-before-apply")
    /\ replied' = replied \union {lane}
    /\ UNCHANGED <<applied, rotation, lastCohort>>

Next == Round \/ OutOfOrder \/ \E lane \in Lanes : Reply(lane)

Spec == Init /\ [][Next]_vars /\ WF_vars(Round)

TypeOK ==
    /\ applied \in [Lanes -> Seq({1, 2})]
    /\ rotation \in Lanes
    /\ lastCohort \in Nat
    /\ replied \subseteq Lanes

GlobalBound == lastCohort <= Bound
PerLaneOrder == \A lane \in Lanes :
    applied[lane] = SubSeq(RecordOrder, 1, Len(applied[lane]))
ReplyAfterApply == \A lane \in replied : Len(applied[lane]) = Len(RecordOrder)
AllReadyLanesProgress == <>(\A lane \in Lanes : Len(applied[lane]) = Len(RecordOrder))

=============================================================================
