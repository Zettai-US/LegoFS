------------------------- MODULE ReceiptDisposition -------------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANT Removed
VARIABLES reply, consumed, receipts, durable
vars == <<reply, consumed, receipts, durable>>
\* Operation 1 has a deferred payload; operation 2 is a materialized COW
\* whose complete new payload was persisted by the authority before V.
Dependencies == {1}
Init == /\ reply = [op \in 1..2 |-> "NONE"] /\ consumed = {}
        /\ receipts = {} /\ durable = {}
Reply(op) == /\ reply[op] = "NONE"
             /\ reply' = [reply EXCEPT ![op] =
                  IF Removed = "false-persisted" THEN "PERSISTED"
                  ELSE IF (op \in Dependencies /\ op \notin durable)
                     \/ Removed = "unconditional-receipt"
                  THEN "DEFERRED" ELSE "PERSISTED"]
             /\ UNCHANGED <<consumed, receipts, durable>>
Consume(op) == /\ reply[op] # "NONE" /\ op \notin consumed
               /\ consumed' = consumed \cup {op}
               /\ receipts' = IF reply[op] = "DEFERRED"
                              THEN receipts \cup {op} ELSE receipts
               /\ UNCHANGED <<reply, durable>>
Cut == /\ durable = {} /\ Dependencies \subseteq receipts
       /\ durable' = Dependencies /\ UNCHANGED <<reply, consumed, receipts>>
\* A replay after D must not manufacture another outstanding dependency.
Replay == /\ durable = Dependencies /\ reply[1] = "DEFERRED"
          /\ reply' = [reply EXCEPT ![1] = "PERSISTED"]
          /\ UNCHANGED <<consumed, receipts, durable>>
Next == (\E op \in 1..2: Reply(op) \/ Consume(op)) \/ Cut \/ Replay
Spec == Init /\ [][Next]_vars /\ (\A op \in 1..2: WF_vars(Reply(op)) /\ WF_vars(Consume(op)))
        /\ WF_vars(Cut) /\ WF_vars(Replay)
TypeOK == /\ reply \in [1..2 -> {"NONE", "DEFERRED", "PERSISTED"}]
          /\ consumed \subseteq 1..2 /\ receipts \subseteq 1..2 /\ durable \subseteq Dependencies
NoOrphanReceipt == receipts \subseteq Dependencies
NoFalsePersistence == \A op \in Dependencies: reply[op] = "PERSISTED" => op \in durable
Completes == <>(consumed = 1..2 /\ durable = Dependencies /\ reply[1] = "PERSISTED")
=============================================================================
