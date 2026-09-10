---------------------------- MODULE AdmissionWakeup ----------------------------
EXTENDS Naturals, TLC
CONSTANTS Scenario, Removed
VARIABLES blocked, epoch, observed, registered, woken, pc
vars == <<blocked, epoch, observed, registered, woken, pc>>
Init == /\ blocked = TRUE /\ epoch = 0 /\ observed = 0
        /\ registered = FALSE /\ woken = FALSE /\ pc = "observe"
Observe == /\ pc = "observe" /\ observed' = epoch /\ pc' = "probe"
           /\ UNCHANGED <<blocked, epoch, registered, woken>>
Probe == /\ pc = "probe"
         /\ pc' = IF ~blocked THEN "done"
                   ELSE IF Removed = "return-retry" THEN "retry" ELSE "register"
         /\ UNCHANGED <<blocked, epoch, observed, registered, woken>>
\* An empty worker scan only releases its mutex; it advances no A/D epoch.
Release == /\ blocked /\ blocked' = FALSE
           /\ epoch' = IF Scenario = "mutex" THEN epoch ELSE epoch + 1
           /\ woken' = (registered /\ ~(Removed = "wrong-event"))
           /\ UNCHANGED <<observed, registered, pc>>
Register == /\ pc = "register" /\ registered' = TRUE
            /\ LET capture == IF Removed = "late-capture" THEN epoch ELSE observed
                   ready == IF Scenario = "epoch" \/ Removed = "wrong-event"
                            THEN epoch # capture ELSE ~blocked
               IN /\ observed' = capture
                  /\ pc' = IF ready THEN "probe" ELSE "wait"
            /\ UNCHANGED <<blocked, epoch, woken>>
Wake == /\ pc = "wait" /\ woken /\ pc' = "probe" /\ woken' = FALSE
        /\ UNCHANGED <<blocked, epoch, observed, registered>>
Next == Observe \/ Probe \/ Release \/ Register \/ Wake
Spec == Init /\ [][Next]_vars /\ WF_vars(Observe) /\ WF_vars(Probe)
        /\ WF_vars(Release) /\ WF_vars(Register) /\ WF_vars(Wake)
Safety == /\ epoch \in 0..1 /\ observed \in 0..1
          /\ (pc = "done" => ~blocked)
NoClientRetry == pc # "retry"
Completes == <>(pc = "done")
=============================================================================
