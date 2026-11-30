//! Explicit clean restart of one destination while the source remains live.
//! The caller coordinates quiescence at every source before stopping the peer.
use super::*;
use legofs_common::serving_transport::clean_restart::CxlCleanRestartStore;

impl AuthorityMesh {
    /// Close local submission only after all accepted requests were consumed.
    /// Outstanding/cancelled operations must be resolved, never abandoned here.
    pub async fn quiesce_peer(
        &self,
        destination: u32,
    ) -> Result<ServingGateSnapshot, AuthorityMeshError> {
        let slot = self.peer_slot(destination)?;
        let ready = slot.ready.read().await;
        let peer = ready.as_ref().ok_or(AuthorityMeshError::Rejected)?;
        let mut transaction = peer.transaction.lock().await;
        match *transaction {
            PeerTransaction::Quiesced(gate) => return Ok(gate),
            PeerTransaction::Idle => {}
            _ => return Err(AuthorityMeshError::Rejected),
        }
        let gate = self.peer_gate(slot)?;
        let current = gate.current().map_err(|_| AuthorityMeshError::Rejected)?;
        if current.state != ServingGateState::Serving
            || current.serving_incarnation != slot.accepted_incarnation.load(Ordering::Acquire)
        {
            return Err(AuthorityMeshError::Rejected);
        }
        let cursors = peer
            .lane
            .sequence_snapshot()
            .map_err(|_| AuthorityMeshError::Transport)?;
        if cursors.sq_produced != cursors.sq_consumed
            || cursors.sq_produced != cursors.cq_produced
            || cursors.sq_produced != cursors.cq_consumed
            || gate.current().map_err(|_| AuthorityMeshError::Rejected)? != current
        {
            return Err(AuthorityMeshError::Rejected);
        }
        *transaction = PeerTransaction::Quiesced(current);
        Ok(current)
    }

    /// Requires the exact clean successor of the locally quiesced instance.
    /// This neither stops the remote process nor authorizes an unclean takeover.
    pub async fn reconnect_peer(&self, destination: u32) -> Result<(), AuthorityMeshError> {
        let slot = self.peer_slot(destination)?;
        let mut ready = slot.ready.write().await;
        let old = ready
            .as_ref()
            .cloned()
            .ok_or(AuthorityMeshError::Rejected)?;
        let mut transaction = old.transaction.lock().await;
        let PeerTransaction::Quiesced(quiesced) = *transaction else {
            return Err(AuthorityMeshError::Rejected);
        };
        let records = CxlCleanRestartStore::open(
            slot.mapping.clone(),
            slot.layout,
            destination,
            self.format_generation,
        )
        .map_err(|_| AuthorityMeshError::Rejected)?;
        let certificate = records
            .read_certificate()
            .map_err(|_| AuthorityMeshError::Rejected)?
            .ok_or(AuthorityMeshError::Rejected)?;
        let closed = quiesced
            .transition(
                ServingGateState::AdmissionClosed,
                quiesced.serving_incarnation,
            )
            .map_err(|_| AuthorityMeshError::Rejected)?;
        if certificate.closed_gate != closed
            || certificate.transaction_prefix.log_stream_generation != self.log_stream_generation
        {
            return Err(AuthorityMeshError::Rejected);
        }
        let authorization = records
            .read_authorization(&certificate)
            .map_err(|_| AuthorityMeshError::Rejected)?
            .ok_or(AuthorityMeshError::Rejected)?;
        let target = authorization.target_serving_incarnation;
        let epoch = target >> 32;
        if epoch == 0
            || target != serving_incarnation(epoch, destination)
            || target <= quiesced.serving_incarnation
        {
            return Err(AuthorityMeshError::Rejected);
        }
        let expected = closed
            .transition(ServingGateState::CleanStopped, closed.serving_incarnation)
            .and_then(|stopped| {
                stopped.transition_recovering(
                    target,
                    authorization.controller_term,
                    authorization.controller_token,
                )
            })
            .and_then(|recovering| {
                if recovering.publication_generation
                    != authorization.target_recovering_gate_generation
                {
                    return Err(
                        legofs_common::serving_transport::gate::ServingGateError::Generation,
                    );
                }
                recovering.transition(ServingGateState::Serving, target)
            })
            .map_err(|_| AuthorityMeshError::Rejected)?;
        let gate = self.peer_gate(slot)?;
        if gate.current().map_err(|_| AuthorityMeshError::Rejected)? != expected {
            return Err(AuthorityMeshError::Rejected);
        }
        let lane = ClientLane::open(
            slot.mapping.clone(),
            slot.layout,
            slot.lane_id,
            ServingLaneRole::AUTHORITY_INTERNAL,
            self.format_generation,
            slot.layout.layout_digest(),
            epoch,
            lane_generation(epoch, slot.lane_id),
        )
        .map_err(|_| AuthorityMeshError::Transport)?;
        let cursors = lane
            .sequence_snapshot()
            .map_err(|_| AuthorityMeshError::Transport)?;
        if cursors.sq_produced != cursors.sq_consumed
            || cursors.sq_produced != cursors.cq_produced
            || cursors.sq_produced != cursors.cq_consumed
            || gate.current().map_err(|_| AuthorityMeshError::Rejected)? != expected
        {
            return Err(AuthorityMeshError::Rejected);
        }
        // Callers that captured the old Arc remain fenced after this swap.
        *transaction = PeerTransaction::Failed;
        slot.accepted_incarnation.store(target, Ordering::Release);
        *ready = Some(Arc::new(PeerLane {
            lane,
            transaction: tokio::sync::Mutex::new(PeerTransaction::Idle),
        }));
        slot.notify.notify_waiters();
        Ok(())
    }

    fn peer_slot(&self, destination: u32) -> Result<&PeerSlot, AuthorityMeshError> {
        self.peers
            .iter()
            .find(|slot| slot.destination == destination)
            .map(Arc::as_ref)
            .ok_or(AuthorityMeshError::Invalid)
    }

    fn peer_gate(&self, slot: &PeerSlot) -> Result<CxlServingGate, AuthorityMeshError> {
        CxlServingGate::open(
            slot.mapping.clone(),
            slot.layout,
            slot.destination,
            self.format_generation,
        )
        .map_err(|_| AuthorityMeshError::Rejected)
    }
}
