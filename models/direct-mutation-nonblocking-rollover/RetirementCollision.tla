-------------------------- MODULE RetirementCollision --------------------------
EXTENDS TLC
CONSTANT Removed
VARIABLES phase, reserved, peerChanging
vars == <<phase, reserved, peerChanging>>
Init == /\ phase = "TRY" /\ reserved = FALSE /\ peerChanging = TRUE
Reserve == /\ phase = "TRY" /\ phase' = "PROBE" /\ reserved' = TRUE
           /\ UNCHANGED peerChanging
\* No catalog claim is acquired when a colliding peer owns the probe chain
\* or wins its CAS. There is nothing published to undo in that peer's entry.
Reject == /\ phase = "PROBE" /\ peerChanging
          /\ phase' = IF Removed = "typed-pending" THEN "ERROR" ELSE "WAIT"
          /\ reserved' = (Removed = "local-rollback")
          /\ UNCHANGED peerChanging
PeerCompletes == /\ phase \in {"WAIT", "ERROR"} /\ peerChanging
                 /\ peerChanging' = FALSE /\ UNCHANGED <<phase, reserved>>
Resume == /\ phase = "WAIT" /\ ~reserved /\ ~peerChanging
          /\ phase' = "CLAIMED" /\ reserved' = TRUE
          /\ UNCHANGED peerChanging
Finish == /\ phase = "CLAIMED" /\ phase' = "DONE" /\ reserved' = FALSE
          /\ UNCHANGED peerChanging
Next == Reserve \/ Reject \/ PeerCompletes \/ Resume \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(Reserve) /\ WF_vars(Reject)
        /\ WF_vars(PeerCompletes) /\ WF_vars(Resume) /\ WF_vars(Finish)
NoProtocolError == phase # "ERROR"
NoClaimAgainstPeer == phase \in {"CLAIMED", "DONE"} => ~peerChanging
Completes == <>(phase = "DONE")
=============================================================================
