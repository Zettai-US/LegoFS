------------------------ MODULE TerminalRecordCredit ------------------------
EXTENDS Naturals, TLC
CONSTANT Removed
Capacity == 4
VARIABLES used, live, created, unlinked, closed
vars == <<used, live, created, unlinked, closed>>
Init == /\ used = 0 /\ live = 0 /\ created = 0
        /\ unlinked = 0 /\ closed = 0
Available == Capacity - used - live
Create ==
    /\ created < 4
    /\ Available >= (IF Removed = "create-pair" THEN 1 ELSE 2)
    /\ used' = used + 1 /\ live' = live + 1 /\ created' = created + 1
    /\ UNCHANGED <<unlinked, closed>>
\* An unlink of an already closed/base file shares this immutable arena.
Unlink ==
    /\ unlinked < 4
    /\ (IF Removed = "terminal-reservation" THEN Capacity - used ELSE Available) > 0
    /\ used' = used + 1 /\ unlinked' = unlinked + 1
    /\ UNCHANGED <<live, created, closed>>
Close ==
    /\ live > 0 /\ used < Capacity
    /\ used' = used + 1 /\ live' = live - 1 /\ closed' = closed + 1
    /\ UNCHANGED <<created, unlinked>>
Next == Create \/ Unlink \/ Close
Spec == Init /\ [][Next]_vars /\ WF_vars(Close)
PhysicalBound == used <= Capacity
ReservedTerminalFits == used + live <= Capacity
NoStrandedOpen == live > 0 => used < Capacity
AllOpenedCanClose == <>(live = 0 /\ closed = created) /\ [](live > 0 => <>(live = 0))
=============================================================================
