//! Typed adapters for the common role-only decision driver. Wire operations,
//! stored intent identity and decision proof kind remain distinct.
use super::*;
use legofs_common::namespace::{FileLinkIntent, FileRenameIntent};
use legofs_common::serving_transport::internal::{
    AuthorityInternalOp, DurableStreamRef, PreparedParticipant,
};

#[derive(Clone)]
pub(super) enum FileDecision {
    Link(FileLinkIntent),
    Rename(FileRenameIntent),
}
impl FileDecision {
    pub(super) fn transaction(&self) -> TxId {
        match self {
            Self::Link(i) => i.transaction,
            Self::Rename(i) => i.transaction,
        }
    }
    pub(super) fn manifest(&self) -> Result<NamespaceManifest> {
        match self {
            Self::Link(i) => i.validate(),
            Self::Rename(i) => i.validate(),
        }
        .map_err(|_| Error::Invalid)
    }
    pub(super) fn digest(&self) -> Result<[u8; 32]> {
        match self {
            Self::Link(i) => i.digest(),
            Self::Rename(i) => i.digest(),
        }
        .map_err(|_| Error::Invalid)
    }
    pub(super) fn participants(&self) -> Result<Vec<u32>> {
        match self {
            Self::Link(i) => i.participants().map(|p| p.into_keys().collect()),
            Self::Rename(i) => i.participants().map(|p| p.into_keys().collect()),
        }
        .map_err(|_| Error::Invalid)
    }
    pub(super) fn committed(&self, store: &AuthorityTransactionStore) -> Result<bool> {
        use crate::authority_transaction::AuthorityTransactionError::NotFound;
        let progress = match self {
            Self::Link(i) => store
                .file_link(i.transaction)
                .map(|p| (p.intent == *i, p.aborted, p.committed)),
            Self::Rename(i) => store
                .file_rename(i.transaction)
                .map(|p| (p.intent == *i, p.aborted, p.committed)),
        };
        match progress {
            Ok((true, false, committed)) => Ok(committed),
            Ok(_) => Err(Error::Invalid),
            Err(NotFound) => Ok(false),
            Err(_) => Err(Error::Io),
        }
    }
    pub(super) async fn ensure_views(&self, service: &NamespaceAuthority) -> Result<()> {
        match self {
            Self::Link(i) => service.ensure_file_views(i).await,
            Self::Rename(i) => service.ensure_rename_views(i).await,
        }
    }
    pub(super) fn prepare(&self, service: &NamespaceAuthority) -> Result<PreparedParticipant> {
        match self {
            Self::Link(i) => service.prepare_file_link(service.authority, i.clone()),
            Self::Rename(i) => service.prepare_file_rename(service.authority, i.clone()),
        }
    }
    pub(super) fn abort(&self, service: &NamespaceAuthority) -> Result<()> {
        match self {
            Self::Link(i) => service.abort_file_with_decision(service.authority, i.clone(), None),
            Self::Rename(i) => {
                service.abort_rename_with_decision(service.authority, i.clone(), None)
            }
        }
    }
    pub(super) fn apply(&self, service: &NamespaceAuthority) -> Result<()> {
        match self {
            Self::Link(i) => service.apply_file_link(i.transaction),
            Self::Rename(i) => service.apply_file_rename(i.transaction),
        }
    }
    pub(super) fn commit_evidence(
        &self,
        store: &AuthorityTransactionStore,
    ) -> Result<DurableStreamRef> {
        match self {
            Self::Link(i) => store.file_commit_evidence(i.transaction),
            Self::Rename(i) => store.rename_commit_evidence(i.transaction),
        }
        .map_err(|_| Error::Io)
    }
    pub(super) fn abort_evidence(
        &self,
        store: &AuthorityTransactionStore,
    ) -> Result<DurableStreamRef> {
        match self {
            Self::Link(i) => store.file_abort_evidence(i.transaction),
            Self::Rename(i) => store.rename_abort_evidence(i.transaction),
        }
        .map_err(|_| Error::Io)
    }
    pub(super) fn prepare_op(&self) -> AuthorityInternalOp {
        match self {
            Self::Link(i) => AuthorityInternalOp::FilePrepare { intent: i.clone() },
            Self::Rename(i) => AuthorityInternalOp::RenamePrepare { intent: i.clone() },
        }
    }
    pub(super) fn apply_op(&self, decision: DurableStreamRef) -> AuthorityInternalOp {
        let transaction = self.transaction();
        match self {
            Self::Link(_) => AuthorityInternalOp::FileApply {
                transaction,
                decision,
            },
            Self::Rename(_) => AuthorityInternalOp::RenameApply {
                transaction,
                decision,
            },
        }
    }
    pub(super) fn abort_op(&self, decision: DurableStreamRef) -> AuthorityInternalOp {
        match self {
            Self::Link(i) => AuthorityInternalOp::FileAbort {
                intent: i.clone(),
                decision,
            },
            Self::Rename(i) => AuthorityInternalOp::RenameAbort {
                intent: i.clone(),
                decision,
            },
        }
    }
}
