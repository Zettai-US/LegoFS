use crate::lifecycle::{LifecycleDirectGrant, LifecycleDirtySpan, LogicalRange};
use serde::{Deserialize, Serialize};
use std::convert::TryFrom;
/// Exact OFD-owned source capability plus a separately reserved commit identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceWriteTicket {
    pub grant: LifecycleDirectGrant,
    pub operation_id: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NamespaceWrite {
    pub ticket: NamespaceWriteTicket,
    pub range: LogicalRange,
    pub dirty_spans: Vec<LifecycleDirtySpan>,
    pub zero_initialized: bool,
}

/// Visibility disposition plus the exact writer obligation, if any.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceWriteOutcome {
    pub result: crate::lifecycle::LifecycleDirectWriteOutcome,
    pub persistence: Option<crate::lifecycle::PayloadPersistTicket>,
}
impl std::ops::Deref for NamespaceWriteOutcome {
    type Target = crate::lifecycle::LifecycleDirectWriteOutcome;
    fn deref(&self) -> &Self::Target {
        &self.result
    }
}

impl NamespaceWriteOutcome {
    pub fn validate_for(
        &self,
        handle: super::NamespaceOpenFile,
        write: &NamespaceWrite,
    ) -> Result<(), crate::error::Error> {
        use crate::error::Error;
        use crate::lifecycle::{
            payload_persist_range_set_digest, LifecycleReserveRequest, LifecycleWritePrecondition,
            PayloadPersistTicket, PayloadPublicationIdentity,
        };
        let request = LifecycleReserveRequest {
            op_id: write.ticket.operation_id,
            owner: handle.session.session_generation,
            file_id: handle.file.local_ino,
            range: write.range,
            precondition: LifecycleWritePrecondition::CurrentRange,
            failpoint: None,
        };
        let required = self
            .result
            .writer_receipt_for(&request, write.ticket.grant.lease)?;
        if !required {
            return if self.persistence.is_none() {
                Ok(())
            } else {
                Err(Error::Invalid)
            };
        }
        let grant = write.ticket.grant;
        let ranges = if write.zero_initialized {
            vec![(grant.data_offset, write.range.length)]
        } else {
            write
                .dirty_spans
                .iter()
                .map(|span| {
                    grant
                        .data_offset
                        .checked_add(span.offset)
                        .map(|offset| (offset, span.length))
                        .ok_or(Error::Invalid)
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let (range_set_digest, range_bytes) =
            payload_persist_range_set_digest(grant.mapping_length, &ranges)?;
        let expected = PayloadPersistTicket {
            authority_id: handle.file.home_authority,
            region_id: grant.region_id,
            allocation_generation: grant.lease.lease_epoch,
            writer_domain_id: handle.session.session_generation,
            writer_session_generation: handle.session.session_generation,
            file_id: handle.file.local_ino,
            publication_identity: PayloadPublicationIdentity::LayoutEpoch(self.result.layout_epoch),
            op_id: write.ticket.operation_id,
            extent_id: grant.lease.extent_id,
            extent_generation: grant.lease.extent_generation,
            mapping_offset: grant.mapping_offset,
            mapping_length: grant.mapping_length,
            data_offset: grant.data_offset,
            data_length: grant.data_length,
            range_count: u32::try_from(ranges.len()).map_err(|_| Error::Invalid)?,
            range_bytes,
            range_set_digest,
        };
        expected.validate()?;
        if self.persistence == Some(expected) {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }
}
