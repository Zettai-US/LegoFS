mod reconnect;

use std::convert::TryFrom;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::serving_transport::abi::{CompletionDisposition, ServingSqe};
use legofs_common::serving_transport::bootstrap::ServingLaneRole;
use legofs_common::serving_transport::durable_journal::{DurableJournalError, DurableJournalReader};
use legofs_common::serving_transport::gate::{
    CxlServingGate, ServingGateSnapshot, ServingGateState,
};
use legofs_common::serving_transport::internal::{
    decode_internal, encode_internal, AuthorityInternalOp, AuthorityInternalResponse,
    MarkerSegmentDescriptor, TxnMarker, TxnRef, TXN_MARKER_BYTES,
};
use legofs_common::serving_transport::lane::{ClientLane, ServingTransportError};
use legofs_common::serving_transport::layout::{
    ServingRegionLayout, DEFAULT_LANE_DEPTH, RESPONSE_CELL_BYTES,
};

#[derive(Debug)]
pub enum AuthorityMeshError {
    Invalid,
    Transport,
    Rejected,
    Protocol,
}

struct PeerLane {
    lane: ClientLane,
    transaction: tokio::sync::Mutex<PeerTransaction>,
}

#[derive(Clone, Copy)]
enum PeerTransaction {
    Idle,
    Outstanding { request_id: u64, op_id: u64 },
    Failed,
    Quiesced(ServingGateSnapshot),
}

struct PeerSlot {
    destination: u32,
    mapping: Arc<FabricRegionMapping>,
    layout: ServingRegionLayout,
    lane_id: u32,
    lane_generation: u64,
    accepted_incarnation: AtomicU64,
    ready: tokio::sync::RwLock<Option<Arc<PeerLane>>>,
    notify: tokio::sync::Notify,
}

pub struct AuthorityMesh {
    source: u32,
    session_generation: u64,
    format_generation: u32,
    log_stream_generation: u64,
    peers: Vec<Arc<PeerSlot>>,
    next_request_id: AtomicU64,
    next_op_id: AtomicU64,
    submitted: AtomicU64,
    completed: AtomicU64,
}

impl AuthorityMesh {
    #[allow(clippy::too_many_arguments)]
    pub fn map(
        device: impl AsRef<Path>,
        source: u32,
        authority_count: u32,
        region_size: u64,
        max_lanes: u32,
        alignment: u64,
        cluster_generation: u64,
        format_generation: u32,
        log_stream_generation: u64,
    ) -> Result<Arc<Self>, AuthorityMeshError> {
        if authority_count == 0
            || source >= authority_count
            || authority_count > legofs_common::serving_transport::layout::MAX_AUTHORITY_LANES
            || cluster_generation == 0
            || cluster_generation > u64::from(u32::MAX)
            || alignment == 0
            || !alignment.is_power_of_two()
            || format_generation == 0
            || log_stream_generation == 0
        {
            return Err(AuthorityMeshError::Invalid);
        }
        let partition_length = region_size
            .checked_div(u64::from(authority_count))
            .filter(|length| *length != 0 && length.is_multiple_of(alignment))
            .ok_or(AuthorityMeshError::Invalid)?;
        let mut peers = Vec::new();
        for destination in 0..authority_count {
            if destination == source {
                continue;
            }
            let partition_offset = u64::from(destination)
                .checked_mul(partition_length)
                .ok_or(AuthorityMeshError::Invalid)?;
            let layout = ServingRegionLayout::new(
                partition_offset,
                partition_length,
                max_lanes,
                DEFAULT_LANE_DEPTH,
                alignment,
            )
            .map_err(|_| AuthorityMeshError::Invalid)?;
            let lane_id = layout
                .authority_internal_lane_id(source, destination)
                .map_err(|_| AuthorityMeshError::Invalid)?;
            let mapping = Arc::new(
                FabricRegionMapping::open_aligned(
                    device.as_ref(),
                    layout.region_offset,
                    layout.region_length,
                    FabricMapAccess::ReadWrite,
                    alignment,
                )
                .map_err(|_| AuthorityMeshError::Transport)?,
            );
            peers.push(Arc::new(PeerSlot {
                destination,
                mapping,
                layout,
                lane_id,
                lane_generation: lane_generation(cluster_generation, lane_id),
                accepted_incarnation: AtomicU64::new(serving_incarnation(
                    cluster_generation,
                    destination,
                )),
                ready: tokio::sync::RwLock::new(None),
                notify: tokio::sync::Notify::new(),
            }));
        }
        Ok(Arc::new(Self {
            source,
            session_generation: cluster_generation,
            format_generation,
            log_stream_generation,
            peers,
            next_request_id: AtomicU64::new(1),
            next_op_id: AtomicU64::new(1),
            submitted: AtomicU64::new(0),
            completed: AtomicU64::new(0),
        }))
    }

    pub fn spawn_connectors(self: &Arc<Self>) -> Vec<tokio::task::JoinHandle<()>> {
        self.peers
            .iter()
            .map(|slot| {
                let slot = Arc::clone(slot);
                let session_generation = self.session_generation;
                let format_generation = self.format_generation;
                tokio::spawn(async move {
                    loop {
                        // Repeated connector startup must not replace a live
                        // lane and discard its outstanding request ownership.
                        let mut ready = slot.ready.write().await;
                        if ready.is_some() {
                            return;
                        }
                        match ClientLane::open(
                            Arc::clone(&slot.mapping),
                            slot.layout,
                            slot.lane_id,
                            ServingLaneRole::AUTHORITY_INTERNAL,
                            format_generation,
                            slot.layout.layout_digest(),
                            session_generation,
                            slot.lane_generation,
                        ) {
                            Ok(lane) => {
                                *ready = Some(Arc::new(PeerLane {
                                    lane,
                                    transaction: tokio::sync::Mutex::new(PeerTransaction::Idle),
                                }));
                                slot.notify.notify_waiters();
                                return;
                            }
                            Err(ServingTransportError::GenerationMismatch) => {
                                drop(ready);
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            Err(_) => {
                                drop(ready);
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                })
            })
            .collect()
    }

    pub async fn call(
        &self,
        destination: u32,
        operation: &AuthorityInternalOp,
    ) -> Result<AuthorityInternalResponse, AuthorityMeshError> {
        let slot = self
            .peers
            .iter()
            .find(|slot| slot.destination == destination)
            .ok_or(AuthorityMeshError::Invalid)?;
        let peer = loop {
            // Register before checking readiness: notify_waiters stores no permit.
            let notified = slot.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(peer) = slot.ready.read().await.clone() {
                break peer;
            }
            notified.await;
        };
        let body = encode_internal(operation).map_err(|_| AuthorityMeshError::Protocol)?;
        let body_len = u32::try_from(body.len()).map_err(|_| AuthorityMeshError::Protocol)?;
        let mut transaction = peer.transaction.lock().await;
        // A dropped call future releases the lock, not ownership of its SQE.
        // Consume its exact reply before admitting another request on this lane.
        if matches!(*transaction, PeerTransaction::Outstanding { .. }) {
            self.complete(&peer, &mut transaction).await?;
        }
        if matches!(
            *transaction,
            PeerTransaction::Failed | PeerTransaction::Quiesced(_)
        ) {
            return Err(AuthorityMeshError::Transport);
        }
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let op_id = self.next_op_id.fetch_add(1, Ordering::Relaxed) | (1u64 << 63);
        // Submission errors can be ambiguous. Keep the lane closed unless the
        // successful publication below establishes an outstanding identity.
        *transaction = PeerTransaction::Failed;
        peer.lane
            .submit(
                ServingSqe {
                    opcode: operation.opcode(),
                    flags: 0,
                    format_generation: self.format_generation,
                    session_generation: peer.lane.session_generation(),
                    lane_generation: peer.lane.lane_generation(),
                    request_id,
                    op_id,
                    body_len,
                    response_capacity: RESPONSE_CELL_BYTES as u32,
                },
                &body,
            )
            .map_err(|_| AuthorityMeshError::Transport)?;
        self.submitted.fetch_add(1, Ordering::Relaxed);
        *transaction = PeerTransaction::Outstanding { request_id, op_id };
        self.complete(&peer, &mut transaction).await
    }

    async fn complete(
        &self,
        peer: &PeerLane,
        transaction: &mut PeerTransaction,
    ) -> Result<AuthorityInternalResponse, AuthorityMeshError> {
        let PeerTransaction::Outstanding { request_id, op_id } = *transaction else {
            return Err(AuthorityMeshError::Transport);
        };
        loop {
            // No await between consuming a CQE and publishing Idle/Failed.
            // Cancellation at yield retains Outstanding for the next caller.
            let completion = match peer.lane.poll_completion() {
                Ok(completion) => completion,
                Err(_) => {
                    *transaction = PeerTransaction::Failed;
                    return Err(AuthorityMeshError::Transport);
                }
            };
            if let Some(completion) = completion {
                *transaction = PeerTransaction::Failed;
                if completion.cqe.disposition != CompletionDisposition::Completed
                    || completion.cqe.request_id != request_id
                    || completion.cqe.op_id != op_id
                {
                    return Err(AuthorityMeshError::Rejected);
                }
                let response = decode_internal(&completion.response)
                    .map_err(|_| AuthorityMeshError::Protocol)?;
                self.completed.fetch_add(1, Ordering::Relaxed);
                *transaction = PeerTransaction::Idle;
                return Ok(response);
            }
            tokio::task::yield_now().await;
        }
    }

    pub fn counters(&self) -> (u64, u64) {
        (
            self.submitted.load(Ordering::Relaxed),
            self.completed.load(Ordering::Relaxed),
        )
    }

    pub fn durable_journal_readers(
        &self,
        format_generation: u32,
        log_stream_generation: u64,
    ) -> Result<BTreeMap<u32, DurableJournalReader>, DurableJournalError> {
        self.peers
            .iter()
            .map(|slot| {
                DurableJournalReader::map(
                    Arc::clone(&slot.mapping),
                    slot.layout.txn_journal_offset,
                    slot.layout.txn_journal_length,
                    slot.destination,
                    format_generation,
                    log_stream_generation,
                )
                .map(|reader| (slot.destination, reader))
            })
            .collect()
    }

    pub fn authority_ids(&self) -> Vec<u32> {
        std::iter::once(self.source)
            .chain(self.peers.iter().map(|p| p.destination))
            .collect()
    }

    pub fn format_generation(&self) -> u32 {
        self.format_generation
    }

    pub fn source(&self) -> u32 {
        self.source
    }

    pub fn serving_incarnation(&self, authority: u32) -> Result<u64, AuthorityMeshError> {
        self.peers
            .iter()
            .find(|slot| slot.destination == authority)
            .map(|slot| slot.accepted_incarnation.load(Ordering::Acquire))
            .ok_or(AuthorityMeshError::Invalid)
    }

    /// Resolve and read a peer transaction marker directly from its already
    /// mapped CXL partition.  There is deliberately no internal RPC fallback.
    pub fn read_marker(&self, reference: TxnRef) -> Result<TxnMarker, AuthorityMeshError> {
        if reference.format_generation != self.format_generation
            || reference.segment_generation != self.log_stream_generation
        {
            return Err(AuthorityMeshError::Invalid);
        }
        let slot = self
            .peers
            .iter()
            .find(|slot| slot.destination == reference.authority)
            .ok_or(AuthorityMeshError::Invalid)?;
        // A TxnRef names durable object identity, not a runtime serving
        // instance.  Bind each dereference to one stable peer publication
        // universe: a marker reconstructed while the peer Gate is closed must
        // never be accepted using an observation from the old incarnation.
        // Marker segments are not reused by the current milestone, so the
        // before/after Gate generation check excludes ABA until the later
        // QSBR/reuse increment adds explicit reader admission.
        let gate = CxlServingGate::open(
            Arc::clone(&slot.mapping),
            slot.layout,
            slot.destination,
            self.format_generation,
        )
        .map_err(|_| AuthorityMeshError::Protocol)?;
        let before = gate.current().map_err(|_| AuthorityMeshError::Protocol)?;
        if before.state != ServingGateState::Serving
            || before.serving_incarnation != slot.accepted_incarnation.load(Ordering::Acquire)
        {
            return Err(AuthorityMeshError::Rejected);
        }
        let absolute = reference
            .resolve(MarkerSegmentDescriptor {
                authority: slot.destination,
                format_generation: self.format_generation,
                segment_generation: self.log_stream_generation,
                region_offset: slot.layout.marker_segment_offset,
                length: slot.layout.marker_segment_length,
            })
            .map_err(|_| AuthorityMeshError::Protocol)?;
        let bytes = slot
            .mapping
            .read(absolute, TXN_MARKER_BYTES as usize)
            .map_err(|_| AuthorityMeshError::Transport)?;
        let marker =
            TxnMarker::decode_le(&bytes.try_into().map_err(|_| AuthorityMeshError::Protocol)?)
                .map_err(|_| AuthorityMeshError::Protocol)?;
        if marker.txid != reference.txid
            || marker.digest != reference.digest
            || marker.authority != reference.authority
        {
            return Err(AuthorityMeshError::Rejected);
        }
        let after = gate.current().map_err(|_| AuthorityMeshError::Protocol)?;
        if after != before || after.state != ServingGateState::Serving {
            return Err(AuthorityMeshError::Rejected);
        }
        Ok(marker)
    }
}

pub const fn serving_incarnation(cluster_generation: u64, authority: u32) -> u64 {
    (cluster_generation << 32) | authority as u64 + 1
}

pub const fn lane_generation(cluster_generation: u64, lane_id: u32) -> u64 {
    (cluster_generation << 32) | lane_id as u64 + 1
}

/// Process-local fabric session IDs restart at one. Bind the lane's ABA
/// generation to the serving generation so a clean successor can safely reuse
/// a retired descriptor even when its first FabricSession is also `1`.
pub fn serving_session_generation(
    cluster_generation: u64,
    process_session_id: u64,
) -> Result<u64, AuthorityMeshError> {
    if cluster_generation == 0
        || cluster_generation > u64::from(u32::MAX)
        || process_session_id == 0
        || process_session_id > u64::from(u32::MAX)
    {
        return Err(AuthorityMeshError::Invalid);
    }
    Ok((cluster_generation << 32) | process_session_id)
}

#[cfg(test)]
mod generation_tests {
    use super::*;
    use legofs_common::serving_transport::internal::{TxId, TxnMarkerState};
    use std::fs::OpenOptions;

    #[test]
    fn serving_generation_prevents_process_local_session_aba() {
        let old = serving_session_generation(1, 1).unwrap();
        let successor = serving_session_generation(2, 1).unwrap();
        assert_ne!(old, successor);
        assert!(successor > old);
        assert!(serving_session_generation(0, 1).is_err());
        assert!(serving_session_generation(1, 0).is_err());
    }

    #[test]
    fn mesh_rejects_wrapping_generation_and_invalid_alignment_before_mapping() {
        for (generation, alignment) in [(u64::from(u32::MAX) + 1, 4096), (1, 0), (1, 3)] {
            assert!(matches!(
                AuthorityMesh::map(
                    "unused",
                    0,
                    2,
                    512 * 1024 * 1024,
                    24,
                    alignment,
                    generation,
                    3,
                    1
                ),
                Err(AuthorityMeshError::Invalid)
            ));
        }
    }

    #[test]
    fn direct_marker_read_requires_one_stable_serving_gate_universe() {
        let path = std::env::temp_dir().join(format!(
            "legofs-authority-marker-gate-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let region_size = 512 * 1024 * 1024;
        let partition_length = region_size / 2;
        let layout = ServingRegionLayout::new(
            partition_length,
            partition_length,
            24,
            DEFAULT_LANE_DEPTH,
            4096,
        )
        .unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(region_size).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        let incarnation = serving_incarnation(1, 1);
        let gate = CxlServingGate::initialize_genesis(
            Arc::clone(&mapping),
            layout,
            1,
            3,
            incarnation,
            1,
            incarnation,
        )
        .unwrap();
        let txid = TxId {
            coordinator_authority: 1,
            coordinator_generation: 1,
            sequence: 1,
        };
        let digest = [0x5a; 32];
        let reference = TxnRef {
            authority: 1,
            format_generation: 3,
            segment_generation: 5,
            marker_offset: 0,
            txid,
            digest,
        };
        let marker = TxnMarker {
            state: TxnMarkerState::PREPARED,
            authority: 1,
            format_generation: 3,
            segment_generation: 5,
            txid,
            log_stream_generation: 5,
            durable_seq: 1,
            digest,
            dependency_digest: [0; 32],
        };
        mapping
            .write(layout.marker_segment_offset, &marker.encode_le().unwrap())
            .unwrap();
        let mesh = AuthorityMesh::map(&path, 0, 2, region_size, 24, 4096, 1, 3, 5).unwrap();

        assert!(matches!(
            mesh.read_marker(reference),
            Err(AuthorityMeshError::Rejected)
        ));
        let serving = gate
            .transition(
                gate.current().unwrap(),
                ServingGateState::Serving,
                incarnation,
            )
            .unwrap();
        assert_eq!(mesh.read_marker(reference).unwrap(), marker);
        gate.transition(serving, ServingGateState::AdmissionClosed, incarnation)
            .unwrap();
        assert!(matches!(
            mesh.read_marker(reference),
            Err(AuthorityMeshError::Rejected)
        ));

        drop((mesh, gate, mapping));
        std::fs::remove_file(path).unwrap();
    }
}
use std::collections::BTreeMap;
