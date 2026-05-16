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

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricSession {
    pub client_id: usize,
    pub kind: FabricKind,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
pub struct FabricBlockHandle {
    pub kind: FabricKind,
    pub window_id: u64,
    pub block_index: usize,
    pub block_len: usize,
}
