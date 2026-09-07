------------------------- MODULE AsyncDispatchBudget -------------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS Removed, LegacyReserves
Commands == {"wait", "commit", "receipt", "reader", "mutation"}
Workers == 1
VARIABLES stage, owners, committed, receipted, durable, readerHeld, mutated
vars == <<stage, owners, committed, receipted, durable, readerHeld, mutated>>
Legacy(c) == LegacyReserves /\ c \in {"reader", "receipt"}
OrdinaryOwners == {c \in owners : ~Legacy(c)}
Init == /\ stage = [c \in Commands |-> IF c = "receipt" THEN "UNSENT" ELSE "READY"]
        /\ owners = {} /\ committed = FALSE /\ receipted = FALSE
        /\ durable = FALSE /\ readerHeld = TRUE /\ mutated = FALSE
\* A client's writer cannot send its receipt until its preceding commit CQ
\* is consumed and the lane can hand ownership to the persistence provider.
SendReceipt ==
    /\ stage["receipt"] = "UNSENT" /\ stage["commit"] = "DONE"
    /\ stage' = [stage EXCEPT !["receipt"] = "READY"]
    /\ UNCHANGED <<owners, committed, receipted, durable, readerHeld, mutated>>
Acquire(c) ==
    /\ stage[c] = "READY"
    /\ Cardinality(OrdinaryOwners) < Workers \/ Legacy(c)
    /\ stage' = [stage EXCEPT ![c] = "POLL"] /\ owners' = owners \cup {c}
    /\ UNCHANGED <<committed, receipted, durable, readerHeld, mutated>>
BackendReady(c) == CASE c = "wait" -> durable
                       [] c = "mutation" -> (~readerHeld \/ Removed = "reader-grace")
                       [] OTHER -> TRUE
Poll(c) ==
    /\ stage[c] = "POLL"
    /\ IF BackendReady(c)
       THEN /\ stage' = [stage EXCEPT ![c] = "RESPONSE"]
            /\ owners' = IF Removed = "cq-credit" THEN owners ELSE owners \ {c}
            /\ committed' = (committed \/ c = "commit")
            /\ receipted' = (receipted \/ c = "receipt")
            /\ mutated' = (mutated \/ c = "mutation")
       ELSE /\ stage' = [stage EXCEPT ![c] = "PARKED"]
            /\ owners' = IF Removed = "pending-credit" THEN owners ELSE owners \ {c}
            /\ UNCHANGED <<committed, receipted, mutated>>
    /\ UNCHANGED <<durable, readerHeld>>
Wake(c) ==
    /\ stage[c] = "PARKED" /\ BackendReady(c)
    /\ stage' = [stage EXCEPT ![c] = IF c \in owners THEN "POLL" ELSE "READY"]
    /\ UNCHANGED <<owners, committed, receipted, durable, readerHeld, mutated>>
AdvanceD ==
    /\ ~durable /\ committed /\ (receipted \/ Removed = "receipt-evidence")
    /\ durable' = TRUE
    /\ UNCHANGED <<stage, owners, committed, receipted, readerHeld, mutated>>
PublishCQ(c) ==
    /\ stage[c] = "RESPONSE"
    \* A protected reader may wait behind the same physical completion cut
    \* whose receipt is still outstanding. It retains its actual read epoch.
    /\ c # "reader" \/ durable
    /\ stage' = [stage EXCEPT ![c] = "CQ"] /\ owners' = owners \ {c}
    /\ UNCHANGED <<committed, receipted, durable, readerHeld, mutated>>
ConsumeCQ(c) ==
    /\ stage[c] = "CQ" /\ stage' = [stage EXCEPT ![c] = "DONE"]
    /\ readerHeld' = (readerHeld /\ c # "reader")
    /\ UNCHANGED <<owners, committed, receipted, durable, mutated>>
Next == SendReceipt \/ AdvanceD \/
        (\E c \in Commands : Acquire(c) \/ Poll(c) \/ Wake(c) \/ PublishCQ(c) \/ ConsumeCQ(c))
Spec == /\ Init /\ [][Next]_vars /\ WF_vars(SendReceipt) /\ WF_vars(AdvanceD)
        /\ (\A c \in Commands : WF_vars(Acquire(c)) /\ WF_vars(Poll(c))
              /\ WF_vars(Wake(c)) /\ WF_vars(PublishCQ(c)) /\ WF_vars(ConsumeCQ(c)))
BoundedExecution == Cardinality(OrdinaryOwners) <= Workers
NoParkedCredit == \A c \in owners : stage[c] = "POLL"
NoInventedD == durable => committed /\ receipted
NoUnsafeMutation == mutated => ~readerHeld
Completes == <>(\A c \in Commands : stage[c] = "DONE")
=============================================================================
