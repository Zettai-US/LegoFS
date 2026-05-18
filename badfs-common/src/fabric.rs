use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub enum FabricKind {
    Cxl,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricEndpoint {
    pub kind: FabricKind,
}

impl FabricEndpoint {
    pub fn cxl() -> Self {
        Self {
            kind: FabricKind::Cxl,
        }
    }
}

/// Server reply for `connect_fabric`. If the server is serving its data
/// plane out of a memory device (DAX/CXL) it surfaces the device path and
/// the byte size of the mapping so an enlightened client can `mmap` the
/// same device and serve fabric block I/O locally without RPC.
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricSession {
    pub client_id: usize,
    pub kind: FabricKind,
    pub device_path: Option<String>,
    pub device_size: u64,
}

/// One server-side block within a window.
///
/// `device_offset` is the byte offset within the fabric pool when the
/// server is backed by a memory device; clients that mapped the same
/// device can read/write at this offset directly.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricBlockHandle {
    pub kind: FabricKind,
    pub window_id: u64,
    pub block_index: usize,
    pub block_len: usize,
    pub device_offset: u64,
}
