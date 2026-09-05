-------------------------- MODULE ThreadExitStack --------------------------
EXTENDS Naturals, Sequences, TLC
CONSTANTS Removed, SelfUnmap, MunmapSuccess
VARIABLES pc, mapped, fault, calls, hooks
vars == <<pc, mapped, fault, calls, hooks>>
NativeUnmap == (SelfUnmap /\ Removed # "unmap-native") \/ Removed = "blanket-native"
NativeExit == (SelfUnmap /\ Removed # "exit-native") \/ Removed = "blanket-native"
Init == /\ pc = 0 /\ mapped = TRUE /\ fault = FALSE /\ calls = <<>> /\ hooks = 0
Unmap == /\ pc = 0 /\ pc' = 1
         /\ mapped' = ~(SelfUnmap /\ MunmapSuccess)
         /\ calls' = Append(calls, 215)
         /\ hooks' = hooks + IF NativeUnmap THEN 0 ELSE 1
         /\ UNCHANGED fault
Return == /\ pc = 1 /\ pc' = 2
          /\ fault' = (fault \/ (~NativeUnmap /\ ~mapped))
          /\ UNCHANGED <<mapped, calls, hooks>>
Exit == /\ pc = 2 /\ pc' = 3
        /\ fault' = (fault \/ (~NativeExit /\ ~mapped))
        /\ calls' = Append(calls, 93)
        /\ hooks' = hooks + IF NativeExit THEN 0 ELSE 1
        /\ UNCHANGED mapped
Next == Unmap \/ Return \/ Exit
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
TypeOK == /\ pc \in 0..3 /\ mapped \in BOOLEAN /\ fault \in BOOLEAN
          /\ hooks \in 0..2 /\ calls \in {<<>>, <<215>>, <<215, 93>>}
NoDeadStackAccess == ~fault
OrdinaryHooksPreserved == (~SelfUnmap /\ pc = 3) => hooks = 2
KernelSequencePreserved == (pc = 3) => calls = <<215, 93>>
Completes == <>(pc = 3)
=============================================================================
