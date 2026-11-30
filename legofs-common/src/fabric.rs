use serde::{Deserialize, Serialize};
use std::convert::TryFrom;
use std::fmt;
use std::ops::{BitAnd, BitOr};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use thiserror::Error;

pub const FABRIC_PROTOCOL_VERSION: u16 = 1;
pub const FABRIC_STAGING_ALIGNMENT: u64 = 4096;
pub const FABRIC_MAX_BATCH_ITEMS: usize = 64;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricKind {
    Cxl,
}

#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricEndpoint {
    pub protocol_version: u16,
    pub owner: u64,
    pub kind: FabricKind,
    pub supported_region_ids: Vec<FabricRegionId>,
    pub capabilities: FabricCapabilities,
}

impl FabricEndpoint {
    pub fn cxl() -> Self {
        Self {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner: 0,
            kind: FabricKind::Cxl,
            supported_region_ids: Vec::new(),
            capabilities: FabricCapabilities::RPC_BLOB,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricCapabilities(u32);

impl FabricCapabilities {
    pub const NONE: Self = Self(0);
    pub const RPC_BLOB: Self = Self(1 << 0);
    pub const SHARED_REGION: Self = Self(1 << 1);
    pub const STAGED_IO: Self = Self(1 << 2);
    /// Retired wire bit. Its numeric position remains reserved so old peers
    /// cannot accidentally reinterpret it as a future capability.
    pub const TRUSTED_DIRECT_FINAL: Self = Self(1 << 3);
    pub const BATCHED_IO: Self = Self(1 << 4);
    /// Server-owned COW lifecycle with Blob payloads and no client mapping.
    pub const LIFECYCLE_BLOB: Self = Self(1 << 5);
    /// Server-authoritative unpublished COW candidate mapped as one exact
    /// region subrange. The wire never carries a server-local device path.
    pub const LIFECYCLE_DIRECT_FINAL: Self = Self(1 << 6);
    /// Metadata WAL and lifecycle layout are coordinated by stable inode and
    /// reconciled after a crash before new namespace mutations are accepted.
    pub const LIFECYCLE_NAMESPACE_RECOVERY: Self = Self(1 << 7);
    /// Server-authoritative read lease for one immutable published lifecycle
    /// extent. The client resolves the selected region locally and maps only
    /// the granted range read-only.
    pub const LIFECYCLE_DIRECT_READ: Self = Self(1 << 8);
    /// Layout-v5 coherent publication descriptors allow a client to retain an
    /// immutable direct-read lease/mapping and validate it locally.
    pub const LIFECYCLE_COHERENT_PUBLICATION: Self = Self(1 << 9);
    /// Runtime metadata records may be read directly from the negotiated CXL
    /// mapping under the ServingGate and per-lane read-admission protocol.
    /// The records are visibility state, never recovery authority.
    pub const DIRECT_METADATA_READ: Self = Self(1 << 10);
    /// Layout-v7 packs 4 KiB immutable lifecycle cells into mapping-aligned
    /// segments. The bit is negotiated independently so a v6 peer can never
    /// reinterpret a segment placement as a legacy extent mapping.
    pub const PACKED_SMALL_SEGMENTS: Self = Self(1 << 11);
    /// The authority may acquire an immutable writer-owned range through the
    /// negotiated coherent mapping and close its payload durability locally.
    pub const AUTHORITY_BI_PERSIST: Self = Self(1 << 12);
    /// The writer persists its immutable range locally and submits the exact
    /// completion receipt through the serving lane.
    pub const WRITER_PERSIST_RECEIPT: Self = Self(1 << 13);
    const KNOWN: Self = Self(
        Self::RPC_BLOB.0
            | Self::SHARED_REGION.0
            | Self::STAGED_IO.0
            | Self::BATCHED_IO.0
            | Self::LIFECYCLE_BLOB.0
            | Self::LIFECYCLE_DIRECT_FINAL.0
            | Self::LIFECYCLE_NAMESPACE_RECOVERY.0
            | Self::LIFECYCLE_DIRECT_READ.0
            | Self::LIFECYCLE_COHERENT_PUBLICATION.0
            | Self::DIRECT_METADATA_READ.0
            | Self::PACKED_SMALL_SEGMENTS.0
            | Self::AUTHORITY_BI_PERSIST.0
            | Self::WRITER_PERSIST_RECEIPT.0,
    );

    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl BitAnd for FabricCapabilities {
    type Output = Self;

    fn bitand(self, rhs: Self) -> Self::Output {
        Self(self.0 & rhs.0)
    }
}

impl BitOr for FabricCapabilities {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        Self(self.0 | rhs.0)
    }
}

/// Server-local inputs to fabric negotiation. This type is not sent to the
/// client; `negotiate_fabric` returns the bounded wire session.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricServerOffer {
    pub endpoint: FabricEndpoint,
    pub server_epoch: u64,
    pub region_size: u64,
    pub client_partition: Option<FabricPartitionRange>,
    pub server_partition: Option<FabricPartitionRange>,
    pub staging_slot_size: u64,
}

/// Result of versioned capability and shared-region negotiation.
///
/// `trusted_local_path` retains its original wire position for protocol-v1
/// decoding compatibility. New sessions always set it to `None`; endpoints
/// resolve lifecycle mappings from the negotiated region identity locally.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricSession {
    pub session_id: u64,
    pub client_owner: u64,
    pub server_owner: u64,
    pub protocol_version: u16,
    pub server_epoch: u64,
    pub kind: FabricKind,
    pub selected_region: Option<FabricRegionId>,
    pub capabilities: FabricCapabilities,
    pub region_size: u64,
    pub trusted_local_path: Option<String>,
    pub lease_epoch: u64,
    pub client_partition: Option<FabricPartition>,
    pub server_partition: Option<FabricPartition>,
    pub staging_slot_size: u64,
}

pub fn negotiate_fabric(
    client: &FabricEndpoint,
    server: &FabricServerOffer,
    session_id: u64,
) -> FabricSession {
    let compatible = client.protocol_version == FABRIC_PROTOCOL_VERSION
        && server.endpoint.protocol_version == FABRIC_PROTOCOL_VERSION
        && client.kind == server.endpoint.kind;
    let rpc_fallback = (client.capabilities & server.endpoint.capabilities)
        & (FabricCapabilities::RPC_BLOB | FabricCapabilities::LIFECYCLE_BLOB);
    let lifecycle_namespace = if compatible {
        (client.capabilities & server.endpoint.capabilities)
            & FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
    } else {
        FabricCapabilities::NONE
    };

    let mut capabilities = if compatible {
        (client.capabilities & server.endpoint.capabilities) & FabricCapabilities::KNOWN
    } else {
        rpc_fallback
    };
    let selected_region = if compatible
        && server.region_size > 0
        && capabilities.contains(FabricCapabilities::SHARED_REGION)
    {
        server
            .endpoint
            .supported_region_ids
            .iter()
            .copied()
            .find(|region| client.supported_region_ids.contains(region))
    } else {
        None
    };

    if selected_region.is_none() {
        capabilities = rpc_fallback | lifecycle_namespace;
    }

    // Protocol-v1 already carries a server-owned partition. When staged I/O
    // is absent, use that field to attest the lifecycle allocator's exact
    // subrange. Clients that map the same region for several servers can then
    // prove the allocators do not overlap before enabling direct access.
    let lifecycle_server_partition = selected_region
        .filter(|_| {
            capabilities.contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL)
                || capabilities.contains(FabricCapabilities::LIFECYCLE_DIRECT_READ)
        })
        .and_then(|region_id| {
            let range = server.server_partition?;
            if !valid_partition_range(range, server.region_size, FABRIC_STAGING_ALIGNMENT) {
                return None;
            }
            Some(FabricPartition {
                region_id,
                owner: server.endpoint.owner,
                offset: range.offset,
                length: range.length,
            })
        });
    let (client_partition, server_partition, staging_slot_size) = selected_region
        .filter(|_| capabilities.contains(FabricCapabilities::STAGED_IO))
        .and_then(|region_id| {
            staged_partitions(
                region_id,
                client.owner,
                server.endpoint.owner,
                server.region_size,
                server.staging_slot_size,
                server.client_partition,
                server.server_partition,
            )
        })
        .unwrap_or_else(|| {
            capabilities = capabilities
                & (FabricCapabilities::RPC_BLOB
                    | FabricCapabilities::LIFECYCLE_BLOB
                    | FabricCapabilities::SHARED_REGION
                    | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                    | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
                    | FabricCapabilities::LIFECYCLE_DIRECT_READ
                    | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION
                    | FabricCapabilities::DIRECT_METADATA_READ
                    | FabricCapabilities::PACKED_SMALL_SEGMENTS
                    | FabricCapabilities::AUTHORITY_BI_PERSIST
                    | FabricCapabilities::WRITER_PERSIST_RECEIPT);
            (None, lifecycle_server_partition, 0)
        });

    if capabilities.contains(FabricCapabilities::BATCHED_IO) {
        let slot_count = client_partition
            .zip(server_partition)
            .and_then(|(client, server)| {
                let client_slots = client.length.checked_div(staging_slot_size)?;
                let server_slots = server.length.checked_div(staging_slot_size)?;
                Some(client_slots.min(server_slots))
            })
            .unwrap_or(0);
        if slot_count < 2 {
            capabilities = capabilities
                & (FabricCapabilities::RPC_BLOB
                    | FabricCapabilities::LIFECYCLE_BLOB
                    | FabricCapabilities::SHARED_REGION
                    | FabricCapabilities::STAGED_IO
                    | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                    | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
                    | FabricCapabilities::LIFECYCLE_DIRECT_READ
                    | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION
                    | FabricCapabilities::DIRECT_METADATA_READ
                    | FabricCapabilities::PACKED_SMALL_SEGMENTS
                    | FabricCapabilities::AUTHORITY_BI_PERSIST
                    | FabricCapabilities::WRITER_PERSIST_RECEIPT);
        }
    }

    // Direct mutable metadata publication is enabled only when both peers
    // selected the same shared region and also negotiated the coherence
    // contract used by the existing immutable lifecycle publication path.
    if selected_region.is_none()
        || !capabilities.contains(FabricCapabilities::SHARED_REGION)
        || !capabilities.contains(FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION)
    {
        capabilities = capabilities
            & (FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::STAGED_IO
                | FabricCapabilities::BATCHED_IO
                | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
                | FabricCapabilities::LIFECYCLE_DIRECT_READ
                | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION);
    }

    FabricSession {
        session_id,
        client_owner: client.owner,
        server_owner: server.endpoint.owner,
        protocol_version: if compatible {
            FABRIC_PROTOCOL_VERSION
        } else {
            0
        },
        server_epoch: server.server_epoch,
        kind: server.endpoint.kind,
        selected_region,
        capabilities,
        region_size: if selected_region.is_some() {
            server.region_size
        } else {
            0
        },
        trusted_local_path: None,
        lease_epoch: fabric_lease_epoch(server.server_epoch, session_id),
        client_partition,
        server_partition,
        staging_slot_size,
    }
}

pub fn fabric_batch_limit(session: &FabricSession) -> usize {
    if !session
        .capabilities
        .contains(FabricCapabilities::BATCHED_IO)
        || session.staging_slot_size == 0
    {
        return 1;
    }
    let Some((client, server)) = session.client_partition.zip(session.server_partition) else {
        return 1;
    };
    let slots =
        (client.length / session.staging_slot_size).min(server.length / session.staging_slot_size);
    usize::try_from(slots)
        .unwrap_or(usize::MAX)
        .clamp(1, FABRIC_MAX_BATCH_ITEMS)
}

fn fabric_lease_epoch(server_epoch: u64, session_id: u64) -> u64 {
    let mixed = server_epoch
        .rotate_left(17)
        .wrapping_add(session_id.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    mixed.max(1)
}

fn staged_partitions(
    region_id: FabricRegionId,
    client_owner: u64,
    server_owner: u64,
    region_size: u64,
    slot_size: u64,
    client_range: Option<FabricPartitionRange>,
    server_range: Option<FabricPartitionRange>,
) -> Option<(Option<FabricPartition>, Option<FabricPartition>, u64)> {
    if slot_size == 0
        || slot_size > u64::from(u32::MAX)
        || !slot_size.is_multiple_of(FABRIC_STAGING_ALIGNMENT)
    {
        return None;
    }

    let client_range = client_range?;
    let server_range = server_range?;
    if !valid_partition_range(client_range, region_size, slot_size)
        || !valid_partition_range(server_range, region_size, slot_size)
        || ranges_overlap(client_range, server_range)?
    {
        return None;
    }

    Some((
        Some(FabricPartition {
            region_id,
            owner: client_owner,
            offset: client_range.offset,
            length: client_range.length,
        }),
        Some(FabricPartition {
            region_id,
            owner: server_owner,
            offset: server_range.offset,
            length: server_range.length,
        }),
        slot_size,
    ))
}

fn valid_partition_range(range: FabricPartitionRange, region_size: u64, slot_size: u64) -> bool {
    range.length >= slot_size
        && range.offset.is_multiple_of(FABRIC_STAGING_ALIGNMENT)
        && range.length.is_multiple_of(FABRIC_STAGING_ALIGNMENT)
        && range.length.is_multiple_of(slot_size)
        && range
            .offset
            .checked_add(range.length)
            .is_some_and(|end| end <= region_size)
}

fn ranges_overlap(first: FabricPartitionRange, second: FabricPartitionRange) -> Option<bool> {
    let first_end = first.offset.checked_add(first.length)?;
    let second_end = second.offset.checked_add(second.length)?;
    Some(first.offset < second_end && second.offset < first_end)
}

/// One server-side block within a window.
///
/// `device_offset` retains the backend byte location in the protocol-v1 wire
/// shape. It is not a client mapping grant; direct access requires a lifecycle
/// grant for an exact range and generation.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricBlockHandle {
    pub kind: FabricKind,
    pub window_id: u64,
    pub block_index: usize,
    pub block_len: usize,
    pub device_offset: u64,
}

/// Stable identity for a shared fabric region.
///
/// A device path is deliberately not part of this identity: each host must
/// resolve the same region ID to its own local mapping.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, Hash, PartialEq)]
pub struct FabricRegionId([u8; 16]);

impl FabricRegionId {
    pub fn from_u128(value: u128) -> Self {
        Self(value.to_be_bytes())
    }

    pub fn from_bytes(value: [u8; 16]) -> Self {
        Self(value)
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Derive a local, independently observed region identity from the backing
    /// object rather than trusting a caller-supplied string. A regular shared
    /// file is identified by its filesystem object identity. A DAX character
    /// device cannot use `st_ino` or the containing devtmpfs `st_dev`: those
    /// values identify a host-local device node and are not stable across CXL
    /// hosts. Device-backed test routes therefore use device identity and
    /// capacity. Real shared-CXL routes can replace this with a hardware
    /// region attestation source while keeping the same fail-closed contract.
    #[cfg(unix)]
    pub fn derive_from_local_path(path: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        let metadata = std::fs::metadata(path)?;
        let file_type = metadata.file_type();
        let kind = if file_type.is_file() {
            1u64
        } else if file_type.is_char_device() {
            2
        } else if file_type.is_block_device() {
            3
        } else {
            0
        };
        Ok(derive_region_id_from_unix_identity(
            kind,
            metadata.dev(),
            metadata.rdev(),
            metadata.len(),
            metadata.ino(),
        ))
    }

    #[cfg(not(unix))]
    pub fn derive_from_local_path(_path: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "fabric region derivation is only implemented on Unix targets",
        ))
    }
}

fn derive_region_id_from_unix_identity(
    kind: u64,
    device: u64,
    raw_device: u64,
    length: u64,
    inode: u64,
) -> FabricRegionId {
    let (hi_input, lo_input) = if kind == 2 || kind == 3 {
        // devtmpfs inode/allocation order is deliberately absent. Two guests
        // exposing the same modeled DAX endpoint must derive the same ID even
        // when their local /dev nodes have different inode numbers.
        (
            raw_device ^ length.rotate_left(31) ^ kind.rotate_left(7),
            raw_device.rotate_left(11) ^ length ^ kind.rotate_left(43),
        )
    } else {
        (
            device ^ raw_device.rotate_left(17) ^ length.rotate_left(31) ^ kind.rotate_left(7),
            inode ^ device.rotate_left(29) ^ raw_device.rotate_left(11) ^ length,
        )
    };
    let hi = stable_region_mix(hi_input);
    let lo = stable_region_mix(lo_input);
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&hi.to_be_bytes());
    bytes[8..].copy_from_slice(&lo.to_be_bytes());
    FabricRegionId::from_bytes(bytes)
}

fn stable_region_mix(mut value: u64) -> u64 {
    value ^= 0x6261_6466_732d_7267;
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[derive(Debug, Clone, Copy, Error, Eq, PartialEq)]
#[error("fabric region ID must be 32 hexadecimal digits")]
pub struct FabricRegionIdParseError;

impl FromStr for FabricRegionId {
    type Err = FabricRegionIdParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let bytes = value.as_bytes();
        let canonical = bytes.len() == 36;
        if bytes.len() != 32 && !canonical {
            return Err(FabricRegionIdParseError);
        }
        if canonical && [8, 13, 18, 23].iter().any(|index| bytes[*index] != b'-') {
            return Err(FabricRegionIdParseError);
        }

        let mut digits = [0u8; 32];
        let mut digit_count = 0;
        for (index, byte) in bytes.iter().copied().enumerate() {
            if canonical && matches!(index, 8 | 13 | 18 | 23) {
                continue;
            }
            digits[digit_count] = hex_value(byte).ok_or(FabricRegionIdParseError)?;
            digit_count += 1;
        }
        if digit_count != digits.len() {
            return Err(FabricRegionIdParseError);
        }

        let mut result = [0u8; 16];
        for (index, byte) in result.iter_mut().enumerate() {
            *byte = digits[index * 2] << 4 | digits[index * 2 + 1];
        }
        Ok(Self(result))
    }
}

impl fmt::Display for FabricRegionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, byte) in self.0.iter().enumerate() {
            if matches!(index, 4 | 6 | 8 | 10) {
                formatter.write_str("-")?;
            }
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

fn hex_value(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

/// Stable payload checksum used by staged fabric descriptors.
pub fn fabric_checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricDataPath {
    Staged,
    TrustedDirect,
    RpcBlob,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricIoDirection {
    Read,
    Write,
}

/// Point-in-time fabric telemetry. Data-path byte counters record successful
/// payload bytes only; `control_metadata_bytes` excludes staged/Blob payload.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricPathStats {
    pub control_ops: u64,
    pub control_metadata_bytes: u64,
    pub legacy_read_file_block_ops: u64,
    pub legacy_write_file_block_ops: u64,
    pub legacy_read_fabric_block_ops: u64,
    pub legacy_write_fabric_block_ops: u64,
    pub staged_read_ops: u64,
    pub staged_read_bytes: u64,
    pub staged_write_ops: u64,
    pub staged_write_bytes: u64,
    pub trusted_direct_read_ops: u64,
    pub trusted_direct_read_bytes: u64,
    pub trusted_direct_write_ops: u64,
    pub trusted_direct_write_bytes: u64,
    /// Server durability groups formed from direct-write close/fsync RPCs.
    pub direct_write_commit_groups: u64,
    pub direct_write_commit_requests: u64,
    pub direct_write_commit_grouped_requests: u64,
    pub direct_write_commit_items: u64,
    pub namespace_create_commit_groups: u64,
    pub namespace_create_commit_requests: u64,
    pub namespace_create_commit_grouped_requests: u64,
    pub namespace_remove_commit_groups: u64,
    pub namespace_remove_commit_requests: u64,
    pub namespace_remove_commit_grouped_requests: u64,
    pub blob_read_ops: u64,
    pub blob_read_bytes: u64,
    pub blob_write_ops: u64,
    pub blob_write_bytes: u64,
    pub stale_ref_rejections: u64,
    pub epoch_rejections: u64,
    pub checksum_failures: u64,
    pub lease_rejections: u64,
    pub quarantine_events: u64,
    pub owner_teardowns: u64,
    pub active_leases: u64,
    pub quarantined_slots: u64,
    pub authority_internal_submitted: u64,
    pub authority_internal_completed: u64,
    pub authority_prepare_receipts: u64,
    pub authority_committed_transactions: u64,
    pub authority_aborted_transactions: u64,
    pub authority_marker_publications: u64,
    pub authority_durable_prefix: u64,
    pub authority_journal_record_persists: u64,
    pub authority_journal_anchor_persists: u64,
}

impl FabricPathStats {
    pub fn merged(self, other: Self) -> Self {
        macro_rules! add {
            ($field:ident) => {
                self.$field.saturating_add(other.$field)
            };
        }
        Self {
            control_ops: add!(control_ops),
            control_metadata_bytes: add!(control_metadata_bytes),
            legacy_read_file_block_ops: add!(legacy_read_file_block_ops),
            legacy_write_file_block_ops: add!(legacy_write_file_block_ops),
            legacy_read_fabric_block_ops: add!(legacy_read_fabric_block_ops),
            legacy_write_fabric_block_ops: add!(legacy_write_fabric_block_ops),
            staged_read_ops: add!(staged_read_ops),
            staged_read_bytes: add!(staged_read_bytes),
            staged_write_ops: add!(staged_write_ops),
            staged_write_bytes: add!(staged_write_bytes),
            trusted_direct_read_ops: add!(trusted_direct_read_ops),
            trusted_direct_read_bytes: add!(trusted_direct_read_bytes),
            trusted_direct_write_ops: add!(trusted_direct_write_ops),
            trusted_direct_write_bytes: add!(trusted_direct_write_bytes),
            direct_write_commit_groups: add!(direct_write_commit_groups),
            direct_write_commit_requests: add!(direct_write_commit_requests),
            direct_write_commit_grouped_requests: add!(direct_write_commit_grouped_requests),
            direct_write_commit_items: add!(direct_write_commit_items),
            namespace_create_commit_groups: add!(namespace_create_commit_groups),
            namespace_create_commit_requests: add!(namespace_create_commit_requests),
            namespace_create_commit_grouped_requests: add!(
                namespace_create_commit_grouped_requests
            ),
            namespace_remove_commit_groups: add!(namespace_remove_commit_groups),
            namespace_remove_commit_requests: add!(namespace_remove_commit_requests),
            namespace_remove_commit_grouped_requests: add!(
                namespace_remove_commit_grouped_requests
            ),
            blob_read_ops: add!(blob_read_ops),
            blob_read_bytes: add!(blob_read_bytes),
            blob_write_ops: add!(blob_write_ops),
            blob_write_bytes: add!(blob_write_bytes),
            stale_ref_rejections: add!(stale_ref_rejections),
            epoch_rejections: add!(epoch_rejections),
            checksum_failures: add!(checksum_failures),
            lease_rejections: add!(lease_rejections),
            quarantine_events: add!(quarantine_events),
            owner_teardowns: add!(owner_teardowns),
            active_leases: add!(active_leases),
            quarantined_slots: add!(quarantined_slots),
            authority_internal_submitted: add!(authority_internal_submitted),
            authority_internal_completed: add!(authority_internal_completed),
            authority_prepare_receipts: add!(authority_prepare_receipts),
            authority_committed_transactions: add!(authority_committed_transactions),
            authority_aborted_transactions: add!(authority_aborted_transactions),
            authority_marker_publications: add!(authority_marker_publications),
            authority_durable_prefix: add!(authority_durable_prefix),
            authority_journal_record_persists: add!(authority_journal_record_persists),
            authority_journal_anchor_persists: add!(authority_journal_anchor_persists),
        }
    }
}

#[derive(Debug, Default)]
pub struct FabricPathCounters {
    control_ops: AtomicU64,
    control_metadata_bytes: AtomicU64,
    legacy_read_file_block_ops: AtomicU64,
    legacy_write_file_block_ops: AtomicU64,
    legacy_read_fabric_block_ops: AtomicU64,
    legacy_write_fabric_block_ops: AtomicU64,
    staged_read_ops: AtomicU64,
    staged_read_bytes: AtomicU64,
    staged_write_ops: AtomicU64,
    staged_write_bytes: AtomicU64,
    trusted_direct_read_ops: AtomicU64,
    trusted_direct_read_bytes: AtomicU64,
    trusted_direct_write_ops: AtomicU64,
    trusted_direct_write_bytes: AtomicU64,
    direct_write_commit_groups: AtomicU64,
    direct_write_commit_requests: AtomicU64,
    direct_write_commit_grouped_requests: AtomicU64,
    direct_write_commit_items: AtomicU64,
    namespace_create_commit_groups: AtomicU64,
    namespace_create_commit_requests: AtomicU64,
    namespace_create_commit_grouped_requests: AtomicU64,
    namespace_remove_commit_groups: AtomicU64,
    namespace_remove_commit_requests: AtomicU64,
    namespace_remove_commit_grouped_requests: AtomicU64,
    blob_read_ops: AtomicU64,
    blob_read_bytes: AtomicU64,
    blob_write_ops: AtomicU64,
    blob_write_bytes: AtomicU64,
    stale_ref_rejections: AtomicU64,
    epoch_rejections: AtomicU64,
    checksum_failures: AtomicU64,
    lease_rejections: AtomicU64,
    quarantine_events: AtomicU64,
    owner_teardowns: AtomicU64,
}

impl FabricPathCounters {
    pub fn record_control(&self, metadata_bytes: u64) {
        saturating_add(&self.control_ops, 1);
        saturating_add(&self.control_metadata_bytes, metadata_bytes);
    }

    pub fn record_data(&self, path: FabricDataPath, direction: FabricIoDirection, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        let (ops, byte_counter) = match (path, direction) {
            (FabricDataPath::Staged, FabricIoDirection::Read) => {
                (&self.staged_read_ops, &self.staged_read_bytes)
            }
            (FabricDataPath::Staged, FabricIoDirection::Write) => {
                (&self.staged_write_ops, &self.staged_write_bytes)
            }
            (FabricDataPath::TrustedDirect, FabricIoDirection::Read) => (
                &self.trusted_direct_read_ops,
                &self.trusted_direct_read_bytes,
            ),
            (FabricDataPath::TrustedDirect, FabricIoDirection::Write) => (
                &self.trusted_direct_write_ops,
                &self.trusted_direct_write_bytes,
            ),
            (FabricDataPath::RpcBlob, FabricIoDirection::Read) => {
                (&self.blob_read_ops, &self.blob_read_bytes)
            }
            (FabricDataPath::RpcBlob, FabricIoDirection::Write) => {
                (&self.blob_write_ops, &self.blob_write_bytes)
            }
        };
        saturating_add(ops, 1);
        saturating_add(byte_counter, bytes);
    }

    pub fn record_legacy_read_file_block(&self) {
        saturating_add(&self.legacy_read_file_block_ops, 1);
    }

    pub fn record_direct_write_commit_group(&self, requests: usize, items: usize) {
        saturating_add(&self.direct_write_commit_groups, 1);
        saturating_add(
            &self.direct_write_commit_requests,
            u64::try_from(requests).unwrap_or(u64::MAX),
        );
        if requests > 1 {
            saturating_add(
                &self.direct_write_commit_grouped_requests,
                u64::try_from(requests).unwrap_or(u64::MAX),
            );
        }
        saturating_add(
            &self.direct_write_commit_items,
            u64::try_from(items).unwrap_or(u64::MAX),
        );
    }

    pub fn record_namespace_remove_commit_group(&self, requests: usize) {
        saturating_add(&self.namespace_remove_commit_groups, 1);
        saturating_add(
            &self.namespace_remove_commit_requests,
            u64::try_from(requests).unwrap_or(u64::MAX),
        );
        if requests > 1 {
            saturating_add(
                &self.namespace_remove_commit_grouped_requests,
                u64::try_from(requests).unwrap_or(u64::MAX),
            );
        }
    }

    pub fn record_namespace_create_commit_group(&self, requests: usize) {
        saturating_add(&self.namespace_create_commit_groups, 1);
        saturating_add(
            &self.namespace_create_commit_requests,
            u64::try_from(requests).unwrap_or(u64::MAX),
        );
        if requests > 1 {
            saturating_add(
                &self.namespace_create_commit_grouped_requests,
                u64::try_from(requests).unwrap_or(u64::MAX),
            );
        }
    }

    pub fn record_legacy_write_file_block(&self) {
        saturating_add(&self.legacy_write_file_block_ops, 1);
    }

    pub fn record_legacy_read_fabric_block(&self) {
        saturating_add(&self.legacy_read_fabric_block_ops, 1);
    }

    pub fn record_legacy_write_fabric_block(&self) {
        saturating_add(&self.legacy_write_fabric_block_ops, 1);
    }

    pub fn record_rejection(&self, error: &FabricLeaseError) {
        match error {
            FabricLeaseError::StaleGeneration
            | FabricLeaseError::UnknownLease
            | FabricLeaseError::ReferenceMismatch => saturating_add(&self.stale_ref_rejections, 1),
            FabricLeaseError::EpochMismatch => saturating_add(&self.epoch_rejections, 1),
            FabricLeaseError::ChecksumMismatch => self.record_checksum_failure(),
            _ => saturating_add(&self.lease_rejections, 1),
        }
    }

    pub fn record_checksum_failure(&self) {
        saturating_add(&self.checksum_failures, 1);
    }

    pub fn record_quarantine(&self, count: usize) {
        saturating_add(
            &self.quarantine_events,
            u64::try_from(count).unwrap_or(u64::MAX),
        );
    }

    pub fn record_owner_teardown(&self) {
        saturating_add(&self.owner_teardowns, 1);
    }

    pub fn snapshot(&self, active_leases: usize, quarantined_slots: usize) -> FabricPathStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        FabricPathStats {
            control_ops: load(&self.control_ops),
            control_metadata_bytes: load(&self.control_metadata_bytes),
            legacy_read_file_block_ops: load(&self.legacy_read_file_block_ops),
            legacy_write_file_block_ops: load(&self.legacy_write_file_block_ops),
            legacy_read_fabric_block_ops: load(&self.legacy_read_fabric_block_ops),
            legacy_write_fabric_block_ops: load(&self.legacy_write_fabric_block_ops),
            staged_read_ops: load(&self.staged_read_ops),
            staged_read_bytes: load(&self.staged_read_bytes),
            staged_write_ops: load(&self.staged_write_ops),
            staged_write_bytes: load(&self.staged_write_bytes),
            trusted_direct_read_ops: load(&self.trusted_direct_read_ops),
            trusted_direct_read_bytes: load(&self.trusted_direct_read_bytes),
            trusted_direct_write_ops: load(&self.trusted_direct_write_ops),
            trusted_direct_write_bytes: load(&self.trusted_direct_write_bytes),
            direct_write_commit_groups: load(&self.direct_write_commit_groups),
            direct_write_commit_requests: load(&self.direct_write_commit_requests),
            direct_write_commit_grouped_requests: load(&self.direct_write_commit_grouped_requests),
            direct_write_commit_items: load(&self.direct_write_commit_items),
            namespace_create_commit_groups: load(&self.namespace_create_commit_groups),
            namespace_create_commit_requests: load(&self.namespace_create_commit_requests),
            namespace_create_commit_grouped_requests: load(
                &self.namespace_create_commit_grouped_requests,
            ),
            namespace_remove_commit_groups: load(&self.namespace_remove_commit_groups),
            namespace_remove_commit_requests: load(&self.namespace_remove_commit_requests),
            namespace_remove_commit_grouped_requests: load(
                &self.namespace_remove_commit_grouped_requests,
            ),
            blob_read_ops: load(&self.blob_read_ops),
            blob_read_bytes: load(&self.blob_read_bytes),
            blob_write_ops: load(&self.blob_write_ops),
            blob_write_bytes: load(&self.blob_write_bytes),
            stale_ref_rejections: load(&self.stale_ref_rejections),
            epoch_rejections: load(&self.epoch_rejections),
            checksum_failures: load(&self.checksum_failures),
            lease_rejections: load(&self.lease_rejections),
            quarantine_events: load(&self.quarantine_events),
            owner_teardowns: load(&self.owner_teardowns),
            active_leases: u64::try_from(active_leases).unwrap_or(u64::MAX),
            quarantined_slots: u64::try_from(quarantined_slots).unwrap_or(u64::MAX),
            authority_internal_submitted: 0,
            authority_internal_completed: 0,
            authority_prepare_receipts: 0,
            authority_committed_transactions: 0,
            authority_aborted_transactions: 0,
            authority_marker_publications: 0,
            authority_durable_prefix: 0,
            authority_journal_record_persists: 0,
            authority_journal_anchor_persists: 0,
        }
    }
}

fn saturating_add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricPartition {
    pub region_id: FabricRegionId,
    pub owner: u64,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricPartitionRange {
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct CxlBufferRef {
    pub region_id: FabricRegionId,
    pub owner: u64,
    pub lease_id: u64,
    pub lease_epoch: u64,
    pub generation: u64,
    pub offset: u64,
    pub length: u32,
    pub checksum: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricLeaseMode {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricLeaseState {
    Free,
    Leased,
    Producing,
    Ready,
    Consuming,
    Done,
    Quarantined,
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum FabricLeaseError {
    #[error("invalid fabric lease configuration")]
    InvalidConfig,
    #[error("fabric reference is outside its fixed partition")]
    Bounds,
    #[error("fabric reference belongs to a different region")]
    RegionMismatch,
    #[error("fabric reference belongs to a different owner")]
    OwnerMismatch,
    #[error("fabric reference belongs to a different lease epoch")]
    EpochMismatch,
    #[error("no free fabric slot is available")]
    NoSpace,
    #[error("fabric reference has a stale slot generation")]
    StaleGeneration,
    #[error("fabric lease is not active")]
    UnknownLease,
    #[error("fabric reference does not match the active lease")]
    ReferenceMismatch,
    #[error("fabric lease is in the wrong state")]
    InvalidState,
    #[error("fabric reference checksum does not match the published lease")]
    ChecksumMismatch,
    #[error("fabric lease counter is exhausted")]
    CounterExhausted,
    #[error("fabric lease registry mutex is poisoned")]
    Poisoned,
}

#[derive(Debug, Clone, Copy)]
struct ActiveLease {
    reference: CxlBufferRef,
    _mode: FabricLeaseMode,
}

#[derive(Debug)]
struct FabricSlot {
    offset: u64,
    generation: u64,
    state: FabricLeaseState,
    active: Option<ActiveLease>,
}

#[derive(Debug)]
struct FabricLeaseRegistryState {
    next_lease_id: u64,
    slots: Vec<FabricSlot>,
}

/// In-memory lease authority for one fixed, producer-owned partition.
///
/// This state machine prevents logical reuse of stale descriptors. It does not
/// revoke a process's physical mapping; callers must fence or revoke mappings
/// before calling `fence_owner` after an uncertain failure.
#[derive(Debug)]
pub struct FabricLeaseRegistry {
    partition: FabricPartition,
    epoch: u64,
    slot_size: u64,
    state: Mutex<FabricLeaseRegistryState>,
}

impl FabricLeaseRegistry {
    pub fn new(
        partition: FabricPartition,
        epoch: u64,
        slot_size: u64,
    ) -> Result<Self, FabricLeaseError> {
        partition
            .offset
            .checked_add(partition.length)
            .ok_or(FabricLeaseError::Bounds)?;
        if slot_size == 0
            || partition.length == 0
            || !partition.length.is_multiple_of(slot_size)
            || slot_size > u64::from(u32::MAX)
        {
            return Err(FabricLeaseError::InvalidConfig);
        }

        let slot_count = usize::try_from(partition.length / slot_size)
            .map_err(|_| FabricLeaseError::InvalidConfig)?;
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(slot_count)
            .map_err(|_| FabricLeaseError::InvalidConfig)?;
        for index in 0..slot_count {
            let index = u64::try_from(index).map_err(|_| FabricLeaseError::InvalidConfig)?;
            let offset = partition
                .offset
                .checked_add(
                    index
                        .checked_mul(slot_size)
                        .ok_or(FabricLeaseError::Bounds)?,
                )
                .ok_or(FabricLeaseError::Bounds)?;
            slots.push(FabricSlot {
                offset,
                generation: 1,
                state: FabricLeaseState::Free,
                active: None,
            });
        }

        Ok(Self {
            partition,
            epoch,
            slot_size,
            state: Mutex::new(FabricLeaseRegistryState {
                next_lease_id: 1,
                slots,
            }),
        })
    }

    pub fn grant(
        &self,
        owner: u64,
        mode: FabricLeaseMode,
        length: u32,
    ) -> Result<CxlBufferRef, FabricLeaseError> {
        self.grant_batch(owner, mode, std::slice::from_ref(&length))?
            .pop()
            .ok_or(FabricLeaseError::InvalidConfig)
    }

    pub fn grant_batch(
        &self,
        owner: u64,
        mode: FabricLeaseMode,
        lengths: &[u32],
    ) -> Result<Vec<CxlBufferRef>, FabricLeaseError> {
        if owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if lengths.is_empty() {
            return Err(FabricLeaseError::InvalidConfig);
        }
        if lengths
            .iter()
            .any(|length| *length == 0 || u64::from(*length) > self.slot_size)
        {
            return Err(FabricLeaseError::Bounds);
        }

        let mut state = self.lock_state()?;
        let slot_indices = state
            .slots
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| {
                (slot.state == FabricLeaseState::Free && slot.active.is_none()).then_some(index)
            })
            .take(lengths.len())
            .collect::<Vec<_>>();
        if slot_indices.len() != lengths.len() {
            return Err(FabricLeaseError::NoSpace);
        }
        let lease_count = u64::try_from(lengths.len()).map_err(|_| FabricLeaseError::Bounds)?;
        let next_lease_id = state
            .next_lease_id
            .checked_add(lease_count)
            .ok_or(FabricLeaseError::CounterExhausted)?;

        let references = slot_indices
            .iter()
            .zip(lengths)
            .enumerate()
            .map(|(index, (slot_index, length))| {
                let slot = &state.slots[*slot_index];
                CxlBufferRef {
                    region_id: self.partition.region_id,
                    owner,
                    lease_id: state.next_lease_id + index as u64,
                    lease_epoch: self.epoch,
                    generation: slot.generation,
                    offset: slot.offset,
                    length: *length,
                    checksum: 0,
                }
            })
            .collect::<Vec<_>>();

        for (slot_index, reference) in slot_indices.into_iter().zip(references.iter().copied()) {
            let slot = &mut state.slots[slot_index];
            slot.active = Some(ActiveLease {
                reference,
                _mode: mode,
            });
            slot.state = FabricLeaseState::Leased;
        }
        state.next_lease_id = next_lease_id;
        Ok(references)
    }

    pub fn state(&self, reference: &CxlBufferRef) -> Result<FabricLeaseState, FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let state = self.lock_state()?;
        let slot = &state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        Ok(slot.state)
    }

    pub fn mark_producing(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        self.transition(
            reference,
            FabricLeaseState::Leased,
            FabricLeaseState::Producing,
        )
    }

    pub fn mark_ready(
        &self,
        reference: &CxlBufferRef,
        checksum: u64,
    ) -> Result<CxlBufferRef, FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        if slot.state != FabricLeaseState::Producing {
            return Err(FabricLeaseError::InvalidState);
        }

        let active = slot.active.as_mut().ok_or(FabricLeaseError::UnknownLease)?;
        active.reference.checksum = checksum;
        slot.state = FabricLeaseState::Ready;
        Ok(active.reference)
    }

    pub fn begin_consume(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        self.transition(
            reference,
            FabricLeaseState::Ready,
            FabricLeaseState::Consuming,
        )
    }

    pub fn complete(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        if slot.state != FabricLeaseState::Consuming {
            return Err(FabricLeaseError::InvalidState);
        }

        let next_generation = slot
            .generation
            .checked_add(1)
            .ok_or(FabricLeaseError::CounterExhausted)?;
        slot.state = FabricLeaseState::Done;
        slot.active = None;
        slot.generation = next_generation;
        slot.state = FabricLeaseState::Free;
        Ok(())
    }

    pub fn quarantine(&self, reference: &CxlBufferRef) -> Result<(), FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        match slot.state {
            FabricLeaseState::Leased
            | FabricLeaseState::Producing
            | FabricLeaseState::Ready
            | FabricLeaseState::Consuming => {
                slot.state = FabricLeaseState::Quarantined;
                Ok(())
            }
            _ => Err(FabricLeaseError::InvalidState),
        }
    }

    /// Moves every uncertain lease for this fixed owner into quarantine.
    /// This does not revoke mappings and therefore does not make slots free.
    pub fn quarantine_owner(&self, owner: u64, epoch: u64) -> Result<usize, FabricLeaseError> {
        if owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if epoch != self.epoch {
            return Err(FabricLeaseError::EpochMismatch);
        }

        let mut state = self.lock_state()?;
        let mut quarantined = 0;
        for slot in &mut state.slots {
            if matches!(
                slot.state,
                FabricLeaseState::Leased
                    | FabricLeaseState::Producing
                    | FabricLeaseState::Ready
                    | FabricLeaseState::Consuming
            ) {
                slot.state = FabricLeaseState::Quarantined;
                quarantined += 1;
            }
        }
        Ok(quarantined)
    }

    /// Releases quarantined slots after the caller has externally fenced the
    /// owner and revoked any stale writable mappings.
    pub fn fence_owner(&self, owner: u64, epoch: u64) -> Result<usize, FabricLeaseError> {
        if owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if epoch != self.epoch {
            return Err(FabricLeaseError::EpochMismatch);
        }

        let mut state = self.lock_state()?;
        if state
            .slots
            .iter()
            .any(|slot| slot.state == FabricLeaseState::Quarantined && slot.generation == u64::MAX)
        {
            return Err(FabricLeaseError::CounterExhausted);
        }

        let mut released = 0;
        for slot in &mut state.slots {
            if slot.state == FabricLeaseState::Quarantined {
                slot.active = None;
                slot.generation += 1;
                slot.state = FabricLeaseState::Free;
                released += 1;
            }
        }
        Ok(released)
    }

    pub fn active_leases(&self) -> usize {
        self.lock_state_recover()
            .slots
            .iter()
            .filter(|slot| slot.active.is_some())
            .count()
    }

    pub fn quarantined_slots(&self) -> usize {
        self.lock_state_recover()
            .slots
            .iter()
            .filter(|slot| slot.state == FabricLeaseState::Quarantined)
            .count()
    }

    pub fn partition_owner(&self) -> u64 {
        self.partition.owner
    }

    pub fn lease_epoch(&self) -> u64 {
        self.epoch
    }

    fn transition(
        &self,
        reference: &CxlBufferRef,
        from: FabricLeaseState,
        to: FabricLeaseState,
    ) -> Result<(), FabricLeaseError> {
        let slot_index = self.slot_index(reference)?;
        let mut state = self.lock_state()?;
        let slot = &mut state.slots[slot_index];
        Self::validate_active(slot, reference)?;
        if slot.state != from {
            return Err(FabricLeaseError::InvalidState);
        }
        slot.state = to;
        Ok(())
    }

    fn slot_index(&self, reference: &CxlBufferRef) -> Result<usize, FabricLeaseError> {
        if reference.region_id != self.partition.region_id {
            return Err(FabricLeaseError::RegionMismatch);
        }
        if reference.owner != self.partition.owner {
            return Err(FabricLeaseError::OwnerMismatch);
        }
        if reference.lease_epoch != self.epoch {
            return Err(FabricLeaseError::EpochMismatch);
        }

        let length = u64::from(reference.length);
        let reference_end = reference
            .offset
            .checked_add(length)
            .ok_or(FabricLeaseError::Bounds)?;
        let partition_end = self
            .partition
            .offset
            .checked_add(self.partition.length)
            .ok_or(FabricLeaseError::Bounds)?;
        if length == 0
            || length > self.slot_size
            || reference.offset < self.partition.offset
            || reference_end > partition_end
        {
            return Err(FabricLeaseError::Bounds);
        }

        let relative_offset = reference.offset - self.partition.offset;
        if !relative_offset.is_multiple_of(self.slot_size) {
            return Err(FabricLeaseError::Bounds);
        }
        usize::try_from(relative_offset / self.slot_size).map_err(|_| FabricLeaseError::Bounds)
    }

    fn validate_active(
        slot: &FabricSlot,
        reference: &CxlBufferRef,
    ) -> Result<(), FabricLeaseError> {
        if reference.generation != slot.generation {
            return Err(FabricLeaseError::StaleGeneration);
        }
        let active = slot.active.ok_or(FabricLeaseError::UnknownLease)?;
        if reference.lease_id != active.reference.lease_id
            || reference.offset != active.reference.offset
            || reference.length != active.reference.length
        {
            return Err(FabricLeaseError::ReferenceMismatch);
        }
        if matches!(
            slot.state,
            FabricLeaseState::Ready | FabricLeaseState::Consuming
        ) && reference.checksum != active.reference.checksum
        {
            return Err(FabricLeaseError::ChecksumMismatch);
        }
        Ok(())
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, FabricLeaseRegistryState>, FabricLeaseError> {
        self.state.lock().map_err(|_| FabricLeaseError::Poisoned)
    }

    fn lock_state_recover(&self) -> MutexGuard<'_, FabricLeaseRegistryState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    const OWNER: u64 = 41;
    const EPOCH: u64 = 7;
    const SLOT_SIZE: u64 = 4096;

    fn region() -> FabricRegionId {
        FabricRegionId::from_u128(0x1234)
    }

    fn registry(slot_count: u64) -> FabricLeaseRegistry {
        FabricLeaseRegistry::new(
            FabricPartition {
                region_id: region(),
                owner: OWNER,
                offset: 8192,
                length: SLOT_SIZE * slot_count,
            },
            EPOCH,
            SLOT_SIZE,
        )
        .unwrap()
    }

    #[test]
    fn rejects_invalid_partition_geometry() {
        assert!(matches!(
            FabricLeaseRegistry::new(
                FabricPartition {
                    region_id: region(),
                    owner: OWNER,
                    offset: u64::MAX - 1,
                    length: 4,
                },
                EPOCH,
                SLOT_SIZE,
            ),
            Err(FabricLeaseError::Bounds)
        ));
        assert!(matches!(
            FabricLeaseRegistry::new(
                FabricPartition {
                    region_id: region(),
                    owner: OWNER,
                    offset: 0,
                    length: SLOT_SIZE,
                },
                EPOCH,
                0,
            ),
            Err(FabricLeaseError::InvalidConfig)
        ));
    }

    #[test]
    fn grants_only_within_the_fixed_owner_partition() {
        let leases = registry(2);
        let first = leases.grant(OWNER, FabricLeaseMode::Write, 3901).unwrap();
        let second = leases.grant(OWNER, FabricLeaseMode::Read, 4096).unwrap();

        assert_eq!(first.offset, 8192);
        assert_eq!(first.length, 3901);
        assert_eq!(second.offset, 8192 + SLOT_SIZE);
        assert_eq!(second.length, 4096);
        assert_eq!(leases.active_leases(), 2);
        assert!(matches!(
            leases.grant(OWNER, FabricLeaseMode::Write, 1),
            Err(FabricLeaseError::NoSpace)
        ));
        assert!(matches!(
            leases.grant(OWNER + 1, FabricLeaseMode::Write, 1),
            Err(FabricLeaseError::OwnerMismatch)
        ));
    }

    #[test]
    fn completes_the_full_state_machine_and_increments_generation() {
        let leases = registry(1);
        let granted = leases.grant(OWNER, FabricLeaseMode::Write, 32).unwrap();
        assert_eq!(leases.state(&granted).unwrap(), FabricLeaseState::Leased);

        leases.mark_producing(&granted).unwrap();
        assert_eq!(leases.state(&granted).unwrap(), FabricLeaseState::Producing);
        let ready = leases.mark_ready(&granted, 0x55aa).unwrap();
        assert_eq!(ready.checksum, 0x55aa);
        assert_eq!(leases.state(&ready).unwrap(), FabricLeaseState::Ready);
        leases.begin_consume(&ready).unwrap();
        assert_eq!(leases.state(&ready).unwrap(), FabricLeaseState::Consuming);
        leases.complete(&ready).unwrap();
        assert_eq!(leases.active_leases(), 0);

        let reused = leases.grant(OWNER, FabricLeaseMode::Write, 16).unwrap();
        assert_eq!(reused.offset, granted.offset);
        assert_ne!(reused.lease_id, granted.lease_id);
        assert_eq!(reused.generation, granted.generation + 1);
    }

    #[test]
    fn rejects_stale_generation_after_slot_reuse() {
        let leases = registry(1);
        let first = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&first).unwrap();
        let first = leases.mark_ready(&first, 1).unwrap();
        leases.begin_consume(&first).unwrap();
        leases.complete(&first).unwrap();
        let second = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();

        assert!(matches!(
            leases.state(&first),
            Err(FabricLeaseError::StaleGeneration)
        ));
        assert_eq!(leases.state(&second).unwrap(), FabricLeaseState::Leased);
    }

    #[test]
    fn rejects_wrong_region_owner_epoch_and_bounds() {
        let leases = registry(1);
        let valid = leases.grant(OWNER, FabricLeaseMode::Write, 64).unwrap();

        let mut wrong = valid;
        wrong.region_id = FabricRegionId::from_u128(0x9999);
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::RegionMismatch)
        ));

        let mut wrong = valid;
        wrong.owner += 1;
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::OwnerMismatch)
        ));

        let mut wrong = valid;
        wrong.lease_epoch += 1;
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::EpochMismatch)
        ));

        let mut wrong = valid;
        wrong.offset = u64::MAX;
        assert!(matches!(
            leases.state(&wrong),
            Err(FabricLeaseError::Bounds)
        ));
    }

    #[test]
    fn rejects_illegal_state_transitions() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();

        assert!(matches!(
            leases.begin_consume(&lease),
            Err(FabricLeaseError::InvalidState)
        ));
        assert!(matches!(
            leases.complete(&lease),
            Err(FabricLeaseError::InvalidState)
        ));
    }

    #[test]
    fn quarantined_slot_is_not_reused_until_owner_is_fenced() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&lease).unwrap();
        leases.quarantine(&lease).unwrap();

        assert_eq!(leases.quarantined_slots(), 1);
        assert!(matches!(
            leases.grant(OWNER, FabricLeaseMode::Write, 8),
            Err(FabricLeaseError::NoSpace)
        ));
        assert!(matches!(
            leases.fence_owner(OWNER + 1, EPOCH),
            Err(FabricLeaseError::OwnerMismatch)
        ));

        assert_eq!(leases.fence_owner(OWNER, EPOCH).unwrap(), 1);
        let reused = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        assert_eq!(reused.generation, lease.generation + 1);
    }

    #[test]
    fn checksum_is_part_of_the_published_reference() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&lease).unwrap();
        let ready = leases.mark_ready(&lease, 0x1122).unwrap();

        let mut corrupted = ready;
        corrupted.checksum ^= 1;
        assert!(matches!(
            leases.begin_consume(&corrupted),
            Err(FabricLeaseError::ChecksumMismatch)
        ));
        leases.begin_consume(&ready).unwrap();
    }

    #[test]
    fn counter_exhaustion_does_not_partially_complete_a_lease() {
        let leases = registry(1);
        let lease = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&lease).unwrap();
        let lease = leases.mark_ready(&lease, 1).unwrap();
        leases.begin_consume(&lease).unwrap();

        let saturated = {
            let mut state = leases.state.lock().unwrap();
            let slot = &mut state.slots[0];
            slot.generation = u64::MAX;
            let active = slot.active.as_mut().unwrap();
            active.reference.generation = u64::MAX;
            active.reference
        };

        assert!(matches!(
            leases.complete(&saturated),
            Err(FabricLeaseError::CounterExhausted)
        ));
        assert_eq!(
            leases.state(&saturated).unwrap(),
            FabricLeaseState::Consuming
        );
        assert_eq!(leases.active_leases(), 1);
    }

    #[test]
    fn owner_teardown_quarantines_every_uncertain_state_until_fenced() {
        let leases = registry(2);
        let producing = leases.grant(OWNER, FabricLeaseMode::Write, 8).unwrap();
        leases.mark_producing(&producing).unwrap();

        let consuming = leases.grant(OWNER, FabricLeaseMode::Read, 8).unwrap();
        leases.mark_producing(&consuming).unwrap();
        let consuming = leases.mark_ready(&consuming, 17).unwrap();
        leases.begin_consume(&consuming).unwrap();

        assert_eq!(leases.quarantine_owner(OWNER, EPOCH).unwrap(), 2);
        assert_eq!(
            leases.state(&producing).unwrap(),
            FabricLeaseState::Quarantined
        );
        assert_eq!(
            leases.state(&consuming).unwrap(),
            FabricLeaseState::Quarantined
        );
        assert_eq!(leases.quarantine_owner(OWNER, EPOCH).unwrap(), 0);
        assert!(matches!(
            leases.grant(OWNER, FabricLeaseMode::Write, 8),
            Err(FabricLeaseError::NoSpace)
        ));
        assert!(matches!(
            leases.quarantine_owner(OWNER + 1, EPOCH),
            Err(FabricLeaseError::OwnerMismatch)
        ));
        assert!(matches!(
            leases.quarantine_owner(OWNER, EPOCH + 1),
            Err(FabricLeaseError::EpochMismatch)
        ));

        assert_eq!(leases.fence_owner(OWNER, EPOCH).unwrap(), 2);
        assert_eq!(leases.active_leases(), 0);
    }

    #[test]
    fn batch_grant_is_transactional_for_validation_capacity_and_counters() {
        let leases = registry(2);
        assert!(matches!(
            leases.grant_batch(OWNER, FabricLeaseMode::Write, &[]),
            Err(FabricLeaseError::InvalidConfig)
        ));
        assert!(matches!(
            leases.grant_batch(OWNER, FabricLeaseMode::Write, &[8, 0]),
            Err(FabricLeaseError::Bounds)
        ));
        assert_eq!(leases.active_leases(), 0);

        assert!(matches!(
            leases.grant_batch(OWNER, FabricLeaseMode::Write, &[8, 8, 8]),
            Err(FabricLeaseError::NoSpace)
        ));
        assert_eq!(leases.active_leases(), 0);

        {
            let mut state = leases.state.lock().unwrap();
            state.next_lease_id = u64::MAX;
        }
        assert!(matches!(
            leases.grant_batch(OWNER, FabricLeaseMode::Write, &[8, 8]),
            Err(FabricLeaseError::CounterExhausted)
        ));
        assert_eq!(leases.active_leases(), 0);

        {
            let mut state = leases.state.lock().unwrap();
            state.next_lease_id = 1;
        }
        let batch = leases
            .grant_batch(OWNER, FabricLeaseMode::Write, &[8, 16])
            .unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].lease_id, 1);
        assert_eq!(batch[1].lease_id, 2);
        assert_eq!(batch[0].offset, 8192);
        assert_eq!(batch[1].offset, 8192 + SLOT_SIZE);
        assert_eq!(leases.active_leases(), 2);
    }

    #[test]
    fn path_counters_report_exact_routes_and_rejections() {
        let counters = FabricPathCounters::default();
        counters.record_control(96);
        counters.record_data(FabricDataPath::Staged, FabricIoDirection::Write, 4096);
        counters.record_data(FabricDataPath::Staged, FabricIoDirection::Read, 2048);
        counters.record_data(
            FabricDataPath::TrustedDirect,
            FabricIoDirection::Write,
            1024,
        );
        counters.record_data(FabricDataPath::TrustedDirect, FabricIoDirection::Read, 512);
        counters.record_data(FabricDataPath::RpcBlob, FabricIoDirection::Write, 256);
        counters.record_data(FabricDataPath::RpcBlob, FabricIoDirection::Read, 128);
        counters.record_rejection(&FabricLeaseError::StaleGeneration);
        counters.record_rejection(&FabricLeaseError::EpochMismatch);
        counters.record_checksum_failure();
        counters.record_quarantine(2);
        counters.record_owner_teardown();

        let stats = counters.snapshot(3, 2);
        assert_eq!(stats.control_ops, 1);
        assert_eq!(stats.control_metadata_bytes, 96);
        assert_eq!(
            (stats.staged_write_ops, stats.staged_write_bytes),
            (1, 4096)
        );
        assert_eq!((stats.staged_read_ops, stats.staged_read_bytes), (1, 2048));
        assert_eq!(
            (
                stats.trusted_direct_write_ops,
                stats.trusted_direct_write_bytes
            ),
            (1, 1024)
        );
        assert_eq!(
            (
                stats.trusted_direct_read_ops,
                stats.trusted_direct_read_bytes
            ),
            (1, 512)
        );
        assert_eq!((stats.blob_write_ops, stats.blob_write_bytes), (1, 256));
        assert_eq!((stats.blob_read_ops, stats.blob_read_bytes), (1, 128));
        assert_eq!(stats.stale_ref_rejections, 1);
        assert_eq!(stats.epoch_rejections, 1);
        assert_eq!(stats.checksum_failures, 1);
        assert_eq!(stats.quarantine_events, 2);
        assert_eq!(stats.owner_teardowns, 1);
        assert_eq!(stats.active_leases, 3);
        assert_eq!(stats.quarantined_slots, 2);
    }
}

#[cfg(test)]
mod negotiation_tests {
    use super::*;

    #[derive(Serialize)]
    struct LegacyFabricSessionV1 {
        session_id: u64,
        client_owner: u64,
        server_owner: u64,
        protocol_version: u16,
        server_epoch: u64,
        kind: FabricKind,
        selected_region: Option<FabricRegionId>,
        capabilities: FabricCapabilities,
        region_size: u64,
        trusted_local_path: Option<String>,
        lease_epoch: u64,
        client_partition: Option<FabricPartition>,
        server_partition: Option<FabricPartition>,
        staging_slot_size: u64,
    }

    const CLIENT_OWNER: u64 = 17;
    const SERVER_OWNER: u64 = 29;

    fn region(value: u128) -> FabricRegionId {
        FabricRegionId::from_u128(value)
    }

    fn endpoint(
        owner: u64,
        regions: Vec<FabricRegionId>,
        capabilities: FabricCapabilities,
    ) -> FabricEndpoint {
        FabricEndpoint {
            protocol_version: FABRIC_PROTOCOL_VERSION,
            owner,
            kind: FabricKind::Cxl,
            supported_region_ids: regions,
            capabilities,
        }
    }

    fn offer(regions: Vec<FabricRegionId>, capabilities: FabricCapabilities) -> FabricServerOffer {
        FabricServerOffer {
            endpoint: endpoint(SERVER_OWNER, regions, capabilities),
            server_epoch: 9,
            region_size: 128 * 1024 * 1024,
            client_partition: None,
            server_partition: None,
            staging_slot_size: 0,
        }
    }

    #[test]
    fn protocol_v1_session_tombstone_decodes_the_legacy_wire_position() {
        let encoded = bincode::serialize(&LegacyFabricSessionV1 {
            session_id: 1,
            client_owner: CLIENT_OWNER,
            server_owner: SERVER_OWNER,
            protocol_version: FABRIC_PROTOCOL_VERSION,
            server_epoch: 9,
            kind: FabricKind::Cxl,
            selected_region: Some(region(1)),
            capabilities: FabricCapabilities::RPC_BLOB | FabricCapabilities::TRUSTED_DIRECT_FINAL,
            region_size: 4096,
            trusted_local_path: Some("/legacy/server-only/path".to_owned()),
            lease_epoch: 10,
            client_partition: Some(FabricPartition {
                region_id: region(1),
                owner: CLIENT_OWNER,
                offset: 0,
                length: 2048,
            }),
            server_partition: Some(FabricPartition {
                region_id: region(1),
                owner: SERVER_OWNER,
                offset: 2048,
                length: 2048,
            }),
            staging_slot_size: 0,
        })
        .unwrap();

        let decoded: FabricSession = bincode::deserialize(&encoded).unwrap();
        assert_eq!(
            decoded.trusted_local_path.as_deref(),
            Some("/legacy/server-only/path")
        );
        assert!(decoded
            .capabilities
            .contains(FabricCapabilities::TRUSTED_DIRECT_FINAL));
        assert_eq!(decoded.client_partition.unwrap().owner, CLIENT_OWNER);
        assert_eq!(decoded.server_partition.unwrap().owner, SERVER_OWNER);
    }

    #[test]
    fn negotiates_exact_region_and_capability_intersection() {
        let first = region(1);
        let second = region(2);
        let client = endpoint(
            CLIENT_OWNER,
            vec![first, second],
            FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::STAGED_IO,
        );
        let server = offer(
            vec![second, first],
            FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::TRUSTED_DIRECT_FINAL,
        );

        let session = negotiate_fabric(&client, &server, 51);

        assert_eq!(session.session_id, 51);
        assert_eq!(session.client_owner, CLIENT_OWNER);
        assert_eq!(session.server_owner, SERVER_OWNER);
        assert_eq!(session.protocol_version, FABRIC_PROTOCOL_VERSION);
        assert_eq!(session.selected_region, Some(second));
        assert_eq!(
            session.capabilities,
            FabricCapabilities::RPC_BLOB | FabricCapabilities::SHARED_REGION
        );
        assert_eq!(session.region_size, 128 * 1024 * 1024);
        assert_eq!(session.trusted_local_path, None);
    }

    #[test]
    fn protocol_mismatch_falls_back_to_blob_rpc() {
        let shared = region(3);
        let mut client = endpoint(
            CLIENT_OWNER,
            vec![shared],
            FabricCapabilities::RPC_BLOB | FabricCapabilities::SHARED_REGION,
        );
        client.protocol_version += 1;
        let server = offer(
            vec![shared],
            FabricCapabilities::RPC_BLOB | FabricCapabilities::SHARED_REGION,
        );

        let session = negotiate_fabric(&client, &server, 1);

        assert_eq!(session.protocol_version, 0);
        assert_eq!(session.selected_region, None);
        assert_eq!(session.capabilities, FabricCapabilities::RPC_BLOB);
        assert_eq!(session.region_size, 0);
    }

    #[test]
    fn namespace_recovery_capability_is_protocol_scoped_not_region_scoped() {
        let capabilities = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY;
        let server = offer(vec![region(4)], capabilities);
        let client = endpoint(CLIENT_OWNER, vec![region(5)], capabilities);

        let without_shared_region = negotiate_fabric(&client, &server, 2);

        assert_eq!(
            without_shared_region.protocol_version,
            FABRIC_PROTOCOL_VERSION
        );
        assert_eq!(without_shared_region.selected_region, None);
        assert_eq!(
            without_shared_region.capabilities,
            FabricCapabilities::RPC_BLOB
                | FabricCapabilities::LIFECYCLE_BLOB
                | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
        );

        let mut incompatible_client = client;
        incompatible_client.protocol_version += 1;
        let incompatible = negotiate_fabric(&incompatible_client, &server, 3);

        assert_eq!(incompatible.protocol_version, 0);
        assert_eq!(incompatible.selected_region, None);
        assert_eq!(
            incompatible.capabilities,
            FabricCapabilities::RPC_BLOB | FabricCapabilities::LIFECYCLE_BLOB
        );
    }

    #[test]
    fn region_mismatch_falls_back_without_server_path() {
        let client = endpoint(
            CLIENT_OWNER,
            vec![region(4)],
            FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::TRUSTED_DIRECT_FINAL,
        );
        let server = offer(
            vec![region(5)],
            FabricCapabilities::RPC_BLOB
                | FabricCapabilities::SHARED_REGION
                | FabricCapabilities::TRUSTED_DIRECT_FINAL,
        );

        let session = negotiate_fabric(&client, &server, 2);

        assert_eq!(session.selected_region, None);
        assert_eq!(session.capabilities, FabricCapabilities::RPC_BLOB);
        assert_eq!(session.trusted_local_path, None);
    }

    #[test]
    fn retired_trusted_direct_bit_is_stripped_without_disturbing_live_routes() {
        let shared = region(6);
        let live = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::STAGED_IO
            | FabricCapabilities::BATCHED_IO
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL
            | FabricCapabilities::LIFECYCLE_NAMESPACE_RECOVERY
            | FabricCapabilities::LIFECYCLE_DIRECT_READ;
        let forged = live | FabricCapabilities::TRUSTED_DIRECT_FINAL;
        let mut server = offer(vec![shared], forged);
        server.region_size = 8 * 1024 * 1024;
        server.server_partition = Some(FabricPartitionRange {
            offset: 0,
            length: 4 * 1024 * 1024,
        });
        server.client_partition = Some(FabricPartitionRange {
            offset: 4 * 1024 * 1024,
            length: 4 * 1024 * 1024,
        });
        server.staging_slot_size = 1024 * 1024;

        let session = negotiate_fabric(&endpoint(CLIENT_OWNER, vec![shared], forged), &server, 3);

        assert_eq!(session.capabilities, live);
        assert!(!session
            .capabilities
            .contains(FabricCapabilities::TRUSTED_DIRECT_FINAL));
        assert_eq!(session.trusted_local_path, None);
        assert_eq!(session.selected_region, Some(shared));
        assert!(session.capabilities.contains(FabricCapabilities::RPC_BLOB));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_BLOB));
        assert!(session.capabilities.contains(FabricCapabilities::STAGED_IO));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::BATCHED_IO));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_READ));
    }

    #[test]
    fn lifecycle_direct_uses_region_identity_without_server_local_path() {
        let shared = region(7);
        let lifecycle = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::LIFECYCLE_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_DIRECT_FINAL;
        let server = offer(vec![shared], lifecycle);

        let session = negotiate_fabric(
            &endpoint(CLIENT_OWNER, vec![shared], lifecycle),
            &server,
            70,
        );
        assert_eq!(session.selected_region, Some(shared));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::LIFECYCLE_DIRECT_FINAL));
        assert!(session.trusted_local_path.is_none());

        let mismatch = negotiate_fabric(
            &endpoint(CLIENT_OWNER, vec![region(8)], lifecycle),
            &server,
            71,
        );
        assert_eq!(mismatch.selected_region, None);
        assert_eq!(
            mismatch.capabilities,
            FabricCapabilities::RPC_BLOB | FabricCapabilities::LIFECYCLE_BLOB
        );
    }

    #[test]
    fn direct_metadata_requires_the_selected_coherent_shared_region() {
        let shared = region(19);
        let direct = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::LIFECYCLE_COHERENT_PUBLICATION
            | FabricCapabilities::DIRECT_METADATA_READ;
        let session = negotiate_fabric(
            &endpoint(CLIENT_OWNER, vec![shared], direct),
            &offer(vec![shared], direct),
            190,
        );
        assert!(session
            .capabilities
            .contains(FabricCapabilities::DIRECT_METADATA_READ));

        let without_coherence = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::DIRECT_METADATA_READ;
        let stripped = negotiate_fabric(
            &endpoint(CLIENT_OWNER, vec![shared], without_coherence),
            &offer(vec![shared], without_coherence),
            191,
        );
        assert!(!stripped
            .capabilities
            .contains(FabricCapabilities::DIRECT_METADATA_READ));

        let wrong_region = negotiate_fabric(
            &endpoint(CLIENT_OWNER, vec![region(20)], direct),
            &offer(vec![shared], direct),
            192,
        );
        assert!(!wrong_region
            .capabilities
            .contains(FabricCapabilities::DIRECT_METADATA_READ));
    }

    #[test]
    fn canonical_region_id_round_trips() {
        let text = "00112233-4455-6677-8899-aabbccddeeff";
        let parsed: FabricRegionId = text.parse().unwrap();

        assert_eq!(parsed.to_string(), text);
        assert_eq!(
            parsed,
            FabricRegionId::from_u128(0x00112233445566778899aabbccddeeff)
        );
        assert!("00112233-4455-6677-8899-aabbccddeezz"
            .parse::<FabricRegionId>()
            .is_err());
        assert!("00112233".parse::<FabricRegionId>().is_err());
    }

    #[test]
    fn device_region_identity_ignores_host_local_devtmpfs_inode() {
        let first = derive_region_id_from_unix_identity(2, 11, 0x00f8_0000, 1 << 28, 101);
        let second = derive_region_id_from_unix_identity(2, 99, 0x00f8_0000, 1 << 28, 707);
        assert_eq!(first, second);

        let other_device = derive_region_id_from_unix_identity(2, 11, 0x00f8_0001, 1 << 28, 101);
        let other_capacity = derive_region_id_from_unix_identity(2, 11, 0x00f8_0000, 1 << 29, 101);
        assert_ne!(first, other_device);
        assert_ne!(first, other_capacity);
    }

    #[test]
    fn regular_file_region_identity_keeps_filesystem_object_identity() {
        let first = derive_region_id_from_unix_identity(1, 11, 0, 4096, 101);
        let other_inode = derive_region_id_from_unix_identity(1, 11, 0, 4096, 102);
        let other_filesystem = derive_region_id_from_unix_identity(1, 12, 0, 4096, 101);
        assert_ne!(first, other_inode);
        assert_ne!(first, other_filesystem);
    }

    #[test]
    fn staged_negotiation_assigns_fixed_owner_partitions() {
        let shared = region(9);
        let staged = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::STAGED_IO;
        let client = endpoint(CLIENT_OWNER, vec![shared], staged);
        let mut server = offer(vec![shared], staged);
        server.region_size = 8 * 1024 * 1024;
        server.server_partition = Some(FabricPartitionRange {
            offset: 0,
            length: 4 * 1024 * 1024,
        });
        server.client_partition = Some(FabricPartitionRange {
            offset: 4 * 1024 * 1024,
            length: 4 * 1024 * 1024,
        });
        server.staging_slot_size = 1024 * 1024;

        let session = negotiate_fabric(&client, &server, 77);

        assert!(session.capabilities.contains(FabricCapabilities::STAGED_IO));
        assert_eq!(session.staging_slot_size, 1024 * 1024);
        assert_eq!(
            session.server_partition,
            Some(FabricPartition {
                region_id: shared,
                owner: SERVER_OWNER,
                offset: 0,
                length: 4 * 1024 * 1024,
            })
        );
        assert_eq!(
            session.client_partition,
            Some(FabricPartition {
                region_id: shared,
                owner: CLIENT_OWNER,
                offset: 4 * 1024 * 1024,
                length: 4 * 1024 * 1024,
            })
        );
        assert_ne!(session.lease_epoch, 0);
    }

    #[test]
    fn invalid_staging_geometry_removes_only_staged_io() {
        let shared = region(10);
        let staged = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::STAGED_IO;
        let client = endpoint(CLIENT_OWNER, vec![shared], staged);
        let mut server = offer(vec![shared], staged);
        server.region_size = 8 * 1024 * 1024;
        server.server_partition = Some(FabricPartitionRange {
            offset: 0,
            length: 5 * 1024 * 1024,
        });
        server.client_partition = Some(FabricPartitionRange {
            offset: 4 * 1024 * 1024,
            length: 4 * 1024 * 1024,
        });
        server.staging_slot_size = 1024 * 1024;

        let session = negotiate_fabric(&client, &server, 78);

        assert!(!session.capabilities.contains(FabricCapabilities::STAGED_IO));
        assert!(session
            .capabilities
            .contains(FabricCapabilities::SHARED_REGION));
        assert_eq!(session.client_partition, None);
        assert_eq!(session.server_partition, None);
        assert_eq!(session.staging_slot_size, 0);
    }

    #[test]
    fn batched_io_requires_bilateral_staged_negotiation() {
        let shared = region(11);
        let batched = FabricCapabilities::RPC_BLOB
            | FabricCapabilities::SHARED_REGION
            | FabricCapabilities::STAGED_IO
            | FabricCapabilities::BATCHED_IO;
        let mut server = offer(vec![shared], batched);
        server.region_size = 8 * 1024 * 1024;
        server.server_partition = Some(FabricPartitionRange {
            offset: 0,
            length: 4 * 1024 * 1024,
        });
        server.client_partition = Some(FabricPartitionRange {
            offset: 4 * 1024 * 1024,
            length: 4 * 1024 * 1024,
        });
        server.staging_slot_size = 1024 * 1024;

        let session = negotiate_fabric(&endpoint(CLIENT_OWNER, vec![shared], batched), &server, 79);
        assert!(session
            .capabilities
            .contains(FabricCapabilities::BATCHED_IO));

        let scalar = negotiate_fabric(
            &endpoint(
                CLIENT_OWNER,
                vec![shared],
                FabricCapabilities::RPC_BLOB
                    | FabricCapabilities::SHARED_REGION
                    | FabricCapabilities::STAGED_IO,
            ),
            &server,
            80,
        );
        assert!(!scalar.capabilities.contains(FabricCapabilities::BATCHED_IO));

        server.client_partition = None;
        let invalid = negotiate_fabric(&endpoint(CLIENT_OWNER, vec![shared], batched), &server, 81);
        assert!(!invalid.capabilities.contains(FabricCapabilities::STAGED_IO));
        assert!(!invalid
            .capabilities
            .contains(FabricCapabilities::BATCHED_IO));
    }
}
