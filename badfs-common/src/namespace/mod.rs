//! Identity-based namespace format, independent of legacy path-hash routing.
//!
//! A manifest is necessary but not sufficient to activate the new namespace.
//! In particular, changing a manifest never migrates existing objects.

mod barrier;
pub use barrier::{DirectoryBarrierIntent, DirectoryRemoval, DirectoryView};
mod directory_move;
pub use directory_move::{
    DirectoryMoveInode, DirectoryMoveIntent, DirectoryMoveReplacement, DirectoryMoveRequest,
    DirectoryTopologyEdge,
};
mod enumeration;
mod file_link;
mod file_rename;
pub use file_rename::{FileRenameIntent, FileRenameRoles, RenameInode, RenameReplacement};
mod handle;
pub use enumeration::{
    NamespaceDirectoryCursor, NamespaceDirectoryEntry, NamespaceDirectoryPage,
    NAMESPACE_DIRECTORY_PAGE_LIMIT,
};
pub use file_link::{FileLinkIntent, FileLinkKind, FileLinkName, FileLinkRoles};
mod journal;
mod lifecycle_storage;
pub use lifecycle_storage::{NamespaceLifecyclePrepared, NamespaceLifecycleStorage};
mod manifest;
mod ofd;
mod operations;
mod read_snapshot;
pub use ofd::{NamespaceOpenAccess, NamespaceOpenFile, NamespaceSession};
pub use read_snapshot::{
    NamespaceFileReadGrant, NamespaceReadIndex, NamespaceReadIndexAllocation,
    NamespaceReadIndexArena, NamespaceReadIndexEntry, NAMESPACE_FILE_READ_MAX_RANGES,
};
mod shard;
mod write;
pub use operations::{NamespaceOp, NamespaceReply, NAMESPACE_READ_BATCH_MAX};
pub use write::{NamespaceWrite, NamespaceWriteOutcome, NamespaceWriteTicket};

pub use handle::DirectoryHandle;
pub use journal::NamespaceJournal;

/// Legacy serving must never initialize its path-indexed metadata next to an
/// identity namespace, including a damaged manifest or dangling marker link.
/// Call before opening any writable backend. New-format activation belongs to
/// the identity dispatcher, not to a fallback through the legacy implementation.
pub fn validate_legacy_namespace_directory(directory: &std::path::Path) -> std::io::Result<()> {
    for name in ["namespace.manifest", "namespace.wal"] {
        match std::fs::symlink_metadata(directory.join(name)) {
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "identity namespace cannot be opened by the legacy path-indexed server",
                ))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
pub use manifest::{NamespaceManifest, NamespaceRoute, NAMESPACE_BUCKETS};
pub use shard::{
    DentryUpdate, DirectoryAttributes, InodeUpdate, NamespaceBatch, NamespaceControlPublication,
    NamespaceInode, NamespaceShard, NamespaceTruncate, Versioned,
};
