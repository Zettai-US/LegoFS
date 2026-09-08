//! Identity-based namespace format, independent of legacy path-hash routing.
//!
//! A manifest is necessary but not sufficient to activate the new namespace.
//! In particular, changing a manifest never migrates existing objects.

mod barrier;
pub use barrier::{DirectoryBarrierIntent, DirectoryView};
mod enumeration;
mod handle;
pub use enumeration::{
    NamespaceDirectoryCursor, NamespaceDirectoryEntry, NamespaceDirectoryPage,
    NAMESPACE_DIRECTORY_PAGE_LIMIT,
};
mod journal;
mod lifecycle_storage;
pub use lifecycle_storage::{NamespaceLifecyclePrepared, NamespaceLifecycleStorage};
mod manifest;
mod operations;
mod shard;
pub use operations::{NamespaceOp, NamespaceReply};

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
    DentryUpdate, DirectoryAttributes, InodeUpdate, NamespaceBatch, NamespaceInode, NamespaceShard,
    Versioned,
};
