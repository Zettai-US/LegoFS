use crate::serving_transport::internal::FileId;
use serde::{Deserialize, Serialize};

/// Supplied by the registered lane dispatcher, never by an open request.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct NamespaceSession {
    pub lane_id: u32,
    pub session_generation: u64,
    pub lane_generation: u64,
}
impl NamespaceSession {
    pub fn valid(self) -> bool {
        self.session_generation != 0 && self.lane_generation != 0
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum NamespaceOpenAccess {
    DirectoryRead,
    Read,
    Write,
    ReadWrite,
}
impl NamespaceOpenAccess {
    pub fn permission_mask(self) -> u32 {
        match self {
            Self::Read | Self::DirectoryRead => libc::R_OK as u32,
            Self::Write => libc::W_OK as u32,
            Self::ReadWrite => (libc::R_OK | libc::W_OK) as u32,
        }
    }
}
/// Runtime handle bound to the exact home incarnation and authenticated lane.
/// It grants no persistence/reuse authority and is never a pathname key.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceOpenFile {
    pub file: FileId,
    pub serving_incarnation: u64,
    pub session: NamespaceSession,
    pub ofd_id: u64,
    pub access: NamespaceOpenAccess,
}
