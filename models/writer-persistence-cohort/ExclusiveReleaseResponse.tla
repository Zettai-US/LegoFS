-------------------- MODULE ExclusiveReleaseResponse --------------------
EXTENDS Naturals, TLC
CONSTANT RejectObsoleteExclusive
VARIABLES phase, grant, dirEpoch, localEpoch, requestEpoch, requestGrant,
          holder, responseEpoch, responseStatus, beforeEpoch, committed,
          peerAdvanced, replayed, requests, fault
vars == <<phase, grant, dirEpoch, localEpoch, requestEpoch, requestGrant,
          holder, responseEpoch, responseStatus, beforeEpoch, committed,
          peerAdvanced, replayed, requests, fault>>

\* A clean E grant is snapshotted for PUTS. The snoop path may downgrade
\* it before dispatch takes the line lock. Bytes never become dirty here.
Init == /\ phase = "SENT" /\ grant = "E" /\ dirEpoch = 1 /\ localEpoch = 1
        /\ requestEpoch = 1 /\ requestGrant = "E" /\ holder = TRUE
        /\ responseEpoch = 0 /\ responseStatus = "NONE" /\ beforeEpoch = 0
        /\ committed = FALSE /\ peerAdvanced = FALSE /\ replayed = FALSE
        /\ requests = 1 /\ fault = FALSE

Downgrade == /\ phase = "SENT" /\ grant = "E" /\ holder
             /\ grant' = "S" /\ dirEpoch' = dirEpoch + 1
             /\ localEpoch' = dirEpoch + 1
             /\ UNCHANGED <<phase, requestEpoch, requestGrant, holder,
                    responseEpoch, responseStatus, beforeEpoch, committed,
                    peerAdvanced, replayed, requests, fault>>

\* Other shared memberships can advance the directory epoch without
\* changing this endpoint's acknowledged shared grant.
PeerChange == /\ phase = "SENT" /\ grant = "S" /\ ~peerAdvanced
              /\ dirEpoch' = dirEpoch + 1 /\ peerAdvanced' = TRUE
              /\ UNCHANGED <<phase, grant, localEpoch, requestEpoch,
                    requestGrant, holder, responseEpoch, responseStatus,
                    beforeEpoch, committed, replayed, requests, fault>>

Dispatch == /\ phase = "SENT" /\ holder
            /\ phase' = "REPLY" /\ beforeEpoch' = dirEpoch
            /\ IF RejectObsoleteExclusive /\ requestGrant = "E" /\ grant = "S"
                  THEN /\ responseStatus' = "STALE" /\ responseEpoch' = 0
                       /\ committed' = FALSE /\ UNCHANGED <<dirEpoch, holder>>
                  ELSE /\ responseStatus' = "OK" /\ responseEpoch' = dirEpoch + 1
                       /\ committed' = TRUE /\ dirEpoch' = dirEpoch + 1
                       /\ holder' = FALSE
            /\ UNCHANGED <<grant, localEpoch, requestEpoch, requestGrant,
                           peerAdvanced, replayed, requests, fault>>

ResponseValid == responseStatus # "OK" \/
                 IF requestGrant = "E" THEN responseEpoch = requestEpoch + 1
                 ELSE responseEpoch > requestEpoch

\* Publication keeps the unchanged wire response validator. A transition
\* which commits but cannot publish a valid response is an implementation bug.
Publish == /\ phase = "REPLY"
           /\ IF ~ResponseValid
                 THEN /\ phase' = "DONE" /\ fault' = TRUE
                 ELSE /\ phase' = IF responseStatus = "STALE" THEN "RETRY" ELSE "DONE"
                      /\ UNCHANGED fault
           /\ UNCHANGED <<grant, dirEpoch, localEpoch, requestEpoch, requestGrant,
                  holder, responseEpoch, responseStatus, beforeEpoch, committed,
                  peerAdvanced, replayed, requests>>

Replay == /\ phase = "RETRY" /\ ~replayed
          /\ replayed' = TRUE
          /\ UNCHANGED <<phase, grant, dirEpoch, localEpoch, requestEpoch,
                 requestGrant, holder, responseEpoch, responseStatus,
                 beforeEpoch, committed, peerAdvanced, requests, fault>>

Retry == /\ phase = "RETRY" /\ grant = "S" /\ holder
         /\ phase' = "SENT" /\ requestGrant' = "S" /\ requestEpoch' = localEpoch
         /\ requests' = requests + 1
         /\ UNCHANGED <<grant, dirEpoch, localEpoch, holder, responseEpoch,
                responseStatus, beforeEpoch, committed, peerAdvanced, replayed, fault>>

Next == Downgrade \/ PeerChange \/ Dispatch \/ Publish \/ Replay \/ Retry
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(Dispatch) /\ WF_vars(Publish) /\ WF_vars(Retry)
TypeOK == /\ phase \in {"SENT", "REPLY", "RETRY", "DONE"}
          /\ grant \in {"E", "S"} /\ requestGrant \in {"E", "S"}
          /\ dirEpoch \in 1..4 /\ localEpoch \in 1..2 /\ requestEpoch \in 1..2
          /\ responseEpoch \in 0..4 /\ beforeEpoch \in 0..3
          /\ responseStatus \in {"NONE", "OK", "STALE"}
          /\ holder \in BOOLEAN /\ committed \in BOOLEAN
          /\ peerAdvanced \in BOOLEAN /\ replayed \in BOOLEAN /\ fault \in BOOLEAN
          /\ requests \in 1..2
PublishableCommit == phase = "REPLY" => ResponseValid
RejectedWithoutMutation == (phase \in {"REPLY", "RETRY"} /\ responseStatus = "STALE")
                           => (holder /\ ~committed /\ dirEpoch = beforeEpoch)
CompletedRelease == phase = "DONE" => (~fault /\ ~holder)
BoundedRequests == requests <= 2
Completes == <>(phase = "DONE")
=============================================================================
