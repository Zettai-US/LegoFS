use legofs_common::serving_transport::clean_restart::{
    CleanDurablePrefixCut, CleanRestartAuthorization, CleanRestartError, CleanStopCertificate,
    CxlCleanRestartStore,
};
use legofs_common::serving_transport::gate::ServingGateState;
use legofs_common::serving_transport::recovery::{
    decode_recovery_control, encode_recovery_response, RecoveryCleanAuthorization,
    RecoveryCleanStop, RecoveryControlCodecError, RecoveryControlIdentity, RecoveryControlOp,
    RecoveryControlResponse, RecoveryLaneRetirement,
};
use std::sync::Arc;
use std::sync::Weak;
use std::time::Instant;

use crate::authority_transaction::AuthorityTransactionStore;
use crate::cxl_serving::CxlServingAuthority;
use crate::LegofsServer;

pub type BackgroundSnapshotTask = Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>;

#[derive(Clone)]
struct CleanStopContext {
    store: Arc<CxlCleanRestartStore>,
    transactions: Arc<AuthorityTransactionStore>,
    background_snapshot: BackgroundSnapshotTask,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RecoveryDispatchError {
    MalformedBody,
    OpcodeMismatch,
    ResponseTooLarge,
}

#[derive(Clone)]
pub struct RecoveryControlDispatcher {
    server: LegofsServer,
    identity: RecoveryControlIdentity,
    authority: Weak<CxlServingAuthority>,
    clean_stop: Option<CleanStopContext>,
}

impl RecoveryControlDispatcher {
    pub fn new(
        server: LegofsServer,
        identity: RecoveryControlIdentity,
        authority: Weak<CxlServingAuthority>,
    ) -> Self {
        Self {
            server,
            identity,
            authority,
            clean_stop: None,
        }
    }

    pub fn new_with_clean_stop(
        server: LegofsServer,
        identity: RecoveryControlIdentity,
        authority: Weak<CxlServingAuthority>,
        store: Arc<CxlCleanRestartStore>,
        transactions: Arc<AuthorityTransactionStore>,
        background_snapshot: BackgroundSnapshotTask,
    ) -> Self {
        Self {
            server,
            identity,
            authority,
            clean_stop: Some(CleanStopContext {
                store,
                transactions,
                background_snapshot,
            }),
        }
    }

    pub async fn dispatch(
        &self,
        opcode: u16,
        body: &[u8],
    ) -> Result<Vec<u8>, RecoveryDispatchError> {
        let operation =
            decode_recovery_control(body).map_err(|_| RecoveryDispatchError::MalformedBody)?;
        if operation.opcode() != opcode {
            return Err(RecoveryDispatchError::OpcodeMismatch);
        }
        let response = match operation {
            RecoveryControlOp::Checkpoint { identity } if identity == self.identity => {
                RecoveryControlResponse::Checkpoint(self.server.recovery_checkpoint(identity).await)
            }
            RecoveryControlOp::Checkpoint { .. } => {
                RecoveryControlResponse::Checkpoint(Err(legofs_common::error::Error::Invalid))
            }
            RecoveryControlOp::RetireCleanClientLanes { identity } if identity == self.identity => {
                let result = self.retire_clean_client_lanes(identity).await;
                RecoveryControlResponse::RetiredClientLanes(result)
            }
            RecoveryControlOp::RetireCleanClientLanes { .. } => {
                RecoveryControlResponse::RetiredClientLanes(Err(
                    legofs_common::error::Error::Invalid,
                ))
            }
            RecoveryControlOp::PrepareCleanStop { identity } if identity == self.identity => {
                RecoveryControlResponse::CleanStopPrepared(self.prepare_clean_stop(identity).await)
            }
            RecoveryControlOp::PrepareCleanStop { .. } => {
                RecoveryControlResponse::CleanStopPrepared(Err(legofs_common::error::Error::Invalid))
            }
            RecoveryControlOp::AuthorizeCleanRestart {
                identity,
                target_serving_incarnation,
                controller_term,
                controller_token,
                authorization_generation,
                one_use_nonce,
            } if identity == self.identity => {
                RecoveryControlResponse::CleanRestartAuthorized(self.authorize_clean_restart(
                    identity,
                    target_serving_incarnation,
                    controller_term,
                    controller_token,
                    authorization_generation,
                    one_use_nonce,
                ))
            }
            RecoveryControlOp::AuthorizeCleanRestart { .. } => {
                RecoveryControlResponse::CleanRestartAuthorized(Err(
                    legofs_common::error::Error::Invalid,
                ))
            }
        };
        encode_recovery_response(&response).map_err(|error| match error {
            RecoveryControlCodecError::Invalid | RecoveryControlCodecError::TooLarge => {
                RecoveryDispatchError::ResponseTooLarge
            }
        })
    }

    async fn retire_clean_client_lanes(
        &self,
        identity: RecoveryControlIdentity,
    ) -> Result<RecoveryLaneRetirement, legofs_common::error::Error> {
        let authority = self
            .authority
            .upgrade()
            .ok_or(legofs_common::error::Error::Io)?;
        let mut retired_lanes = 0u32;
        let mut active_client_lanes = 0u32;
        // RELEASE_OWNER publishes its CQ before the dispatch task clears its
        // process-local busy flag. A recovery request on another lane can
        // therefore observe a balanced, consumed release during that tiny
        // tail window. Yield only while the remaining lanes are locally busy;
        // timeout or retry count never authorizes retirement.
        for attempt in 0..8 {
            let (retired, active) = authority
                .retire_clean_client_lanes()
                .map_err(|_| legofs_common::error::Error::Io)?;
            retired_lanes = retired_lanes.saturating_add(retired);
            active_client_lanes = active;
            if active_client_lanes == 0 {
                break;
            }
            let quiescence = authority
                .clean_quiescence()
                .map_err(|_| legofs_common::error::Error::Io)?;
            if quiescence.busy_non_recovery_lanes == 0 || attempt == 7 {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok(RecoveryLaneRetirement {
            identity,
            retired_lanes,
            active_client_lanes,
        })
    }

    async fn prepare_clean_stop(
        &self,
        identity: RecoveryControlIdentity,
    ) -> Result<RecoveryCleanStop, legofs_common::error::Error> {
        let total_started = Instant::now();
        let context = self
            .clean_stop
            .as_ref()
            .ok_or(legofs_common::error::Error::NotSupported)?;
        let authority = self
            .authority
            .upgrade()
            .ok_or(legofs_common::error::Error::Io)?;
        let closed_gate = authority
            .close_serving_admission()
            .map_err(|_| legofs_common::error::Error::Io)?;
        let admission_close_ns = total_started.elapsed().as_nanos();
        let quiescence_started = Instant::now();
        let quiescence = authority
            .clean_quiescence()
            .map_err(|_| legofs_common::error::Error::Io)?;
        if !quiescence.is_clean() {
            return Err(legofs_common::error::Error::Errno(libc::EBUSY));
        }
        let quiescence_ns = quiescence_started.elapsed().as_nanos();

        let snapshot_started = Instant::now();
        let background = context.background_snapshot.lock().await.take();
        if let Some(background) = background {
            background.abort();
            let _ = background.await;
        }
        let snapshot_stop_ns = snapshot_started.elapsed().as_nanos();
        let checkpoint_started = Instant::now();
        let checkpoint = self.server.recovery_checkpoint(identity).await?;
        let checkpoint_ns = checkpoint_started.elapsed().as_nanos();
        let prefix_started = Instant::now();
        let transaction_prefix = context
            .transactions
            .durable_prefix_evidence()
            .map_err(|_| legofs_common::error::Error::Io)?;
        let transaction_prefix_ns = prefix_started.elapsed().as_nanos();
        let certificate_generation = context
            .store
            .read_certificate()
            .map_err(map_clean_error)?
            .map(|certificate| {
                certificate
                    .certificate_generation
                    .checked_add(1)
                    .ok_or(legofs_common::error::Error::Invalid)
            })
            .transpose()?
            .unwrap_or(1);
        let certificate = CleanStopCertificate::seal(
            closed_gate,
            checkpoint,
            CleanDurablePrefixCut {
                log_stream_generation: transaction_prefix.log_stream_generation,
                durable_seq: transaction_prefix.durable_seq,
                anchor_generation: transaction_prefix.anchor_generation,
                digest: transaction_prefix.digest,
            },
            quiescence.retired_client_lanes,
            quiescence.active_client_lanes,
            closed_gate.controller_term,
            closed_gate.controller_token,
            certificate_generation,
        )
        .map_err(map_clean_error)?;
        let certificate_persist_started = Instant::now();
        context
            .store
            .persist_certificate(certificate)
            .map_err(map_clean_error)?;
        let certificate_persist_ns = certificate_persist_started.elapsed().as_nanos();
        log::info!(
            "LEGOFS_CLEAN_STOP_TIMING authority={} admission_close_ns={} quiescence_ns={} snapshot_stop_ns={} checkpoint_ns={} transaction_prefix_ns={} certificate_persist_ns={} total_ns={} active_lanes={} retired_lanes={} durable_seq={}",
            identity.authority,
            admission_close_ns,
            quiescence_ns,
            snapshot_stop_ns,
            checkpoint_ns,
            transaction_prefix_ns,
            certificate_persist_ns,
            total_started.elapsed().as_nanos(),
            quiescence.active_client_lanes,
            quiescence.retired_client_lanes,
            transaction_prefix.durable_seq,
        );
        Ok(RecoveryCleanStop {
            identity,
            closed_gate_generation: closed_gate.publication_generation,
            certificate_generation,
            transaction_durable_seq: transaction_prefix.durable_seq,
            certificate_digest: certificate.digest,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn authorize_clean_restart(
        &self,
        identity: RecoveryControlIdentity,
        target_serving_incarnation: u64,
        controller_term: u64,
        controller_token: u64,
        authorization_generation: u64,
        one_use_nonce: u64,
    ) -> Result<RecoveryCleanAuthorization, legofs_common::error::Error> {
        let total_started = Instant::now();
        let context = self
            .clean_stop
            .as_ref()
            .ok_or(legofs_common::error::Error::NotSupported)?;
        let authority = self
            .authority
            .upgrade()
            .ok_or(legofs_common::error::Error::Io)?;
        let certificate = context
            .store
            .read_certificate()
            .map_err(map_clean_error)?
            .ok_or(legofs_common::error::Error::Invalid)?;
        let current_gate = authority
            .serving_gate_snapshot()
            .map_err(|_| legofs_common::error::Error::Io)?;

        if current_gate.state == ServingGateState::CleanStopped {
            let existing = context
                .store
                .read_authorization(&certificate)
                .map_err(map_clean_error)?
                .ok_or(legofs_common::error::Error::Invalid)?;
            if existing.target_serving_incarnation != target_serving_incarnation
                || existing.controller_term != controller_term
                || existing.controller_token != controller_token
                || existing.authorization_generation != authorization_generation
                || existing.one_use_nonce != one_use_nonce
            {
                return Err(legofs_common::error::Error::Invalid);
            }
            return Ok(RecoveryCleanAuthorization {
                identity,
                clean_stopped_gate_generation: current_gate.publication_generation,
                authorization_generation,
                target_serving_incarnation,
                authorization_digest: existing.digest,
            });
        }
        if current_gate != certificate.closed_gate {
            return Err(legofs_common::error::Error::Invalid);
        }
        let target_recovering_gate_generation = certificate
            .closed_gate
            .publication_generation
            .checked_add(2)
            .ok_or(legofs_common::error::Error::Invalid)?;
        let authorization = CleanRestartAuthorization::seal(
            &certificate,
            target_serving_incarnation,
            target_recovering_gate_generation,
            controller_term,
            controller_token,
            authorization_generation,
            one_use_nonce,
        )
        .map_err(map_clean_error)?;
        let authorization_persist_started = Instant::now();
        context
            .store
            .persist_authorization(authorization)
            .map_err(map_clean_error)?;
        let authorization_persist_ns = authorization_persist_started.elapsed().as_nanos();
        let gate_publish_started = Instant::now();
        let clean_stopped = authority
            .publish_clean_stopped(certificate.closed_gate)
            .map_err(|_| legofs_common::error::Error::Io)?;
        let gate_publish_ns = gate_publish_started.elapsed().as_nanos();
        log::info!(
            "LEGOFS_CLEAN_RESTART_AUTH_TIMING authority={} authorization_persist_ns={} gate_publish_ns={} total_ns={} target_serving_incarnation={}",
            identity.authority,
            authorization_persist_ns,
            gate_publish_ns,
            total_started.elapsed().as_nanos(),
            target_serving_incarnation,
        );
        Ok(RecoveryCleanAuthorization {
            identity,
            clean_stopped_gate_generation: clean_stopped.publication_generation,
            authorization_generation,
            target_serving_incarnation,
            authorization_digest: authorization.digest,
        })
    }
}

fn map_clean_error(error: CleanRestartError) -> legofs_common::error::Error {
    match error {
        CleanRestartError::NotQuiescent => legofs_common::error::Error::Errno(libc::EBUSY),
        CleanRestartError::Io => legofs_common::error::Error::Io,
        CleanRestartError::Invalid
        | CleanRestartError::Corrupt
        | CleanRestartError::Identity
        | CleanRestartError::Generation => legofs_common::error::Error::Invalid,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ServerConfig;
    use legofs_common::error::Error;
    use legofs_common::serving_transport::recovery::{
        decode_recovery_response, encode_recovery_control, opcode,
    };

    #[tokio::test]
    async fn stale_identity_and_malformed_frames_fail_closed_without_a_socket() {
        let expected = RecoveryControlIdentity {
            authority: 0,
            serving_incarnation: 7,
        };
        let dispatcher = RecoveryControlDispatcher::new(
            LegofsServer::new(&ServerConfig::memory_for_test()),
            expected,
            Weak::new(),
        );
        let stale = RecoveryControlOp::Checkpoint {
            identity: RecoveryControlIdentity {
                serving_incarnation: 6,
                ..expected
            },
        };
        let response = dispatcher
            .dispatch(
                opcode::CHECKPOINT,
                &encode_recovery_control(&stale).unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            decode_recovery_response(&response).unwrap(),
            RecoveryControlResponse::Checkpoint(Err(Error::Invalid))
        ));

        let retirement = RecoveryControlOp::RetireCleanClientLanes { identity: expected };
        let response = dispatcher
            .dispatch(
                opcode::RETIRE_CLEAN_CLIENT_LANES,
                &encode_recovery_control(&retirement).unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            decode_recovery_response(&response).unwrap(),
            RecoveryControlResponse::RetiredClientLanes(Err(Error::Io))
        ));

        let prepare = RecoveryControlOp::PrepareCleanStop { identity: expected };
        let response = dispatcher
            .dispatch(
                opcode::PREPARE_CLEAN_STOP,
                &encode_recovery_control(&prepare).unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            decode_recovery_response(&response).unwrap(),
            RecoveryControlResponse::CleanStopPrepared(Err(Error::NotSupported))
        ));

        let authorize = RecoveryControlOp::AuthorizeCleanRestart {
            identity: expected,
            target_serving_incarnation: 8,
            controller_term: 2,
            controller_token: 3,
            authorization_generation: 1,
            one_use_nonce: 4,
        };
        let response = dispatcher
            .dispatch(
                opcode::AUTHORIZE_CLEAN_RESTART,
                &encode_recovery_control(&authorize).unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            decode_recovery_response(&response).unwrap(),
            RecoveryControlResponse::CleanRestartAuthorized(Err(Error::NotSupported))
        ));

        let valid =
            encode_recovery_control(&RecoveryControlOp::Checkpoint { identity: expected }).unwrap();
        assert_eq!(
            dispatcher.dispatch(opcode::CHECKPOINT + 1, &valid).await,
            Err(RecoveryDispatchError::OpcodeMismatch)
        );
        let mut trailing = valid;
        trailing.push(0);
        assert_eq!(
            dispatcher.dispatch(opcode::CHECKPOINT, &trailing).await,
            Err(RecoveryDispatchError::MalformedBody)
        );
    }
}
