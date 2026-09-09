use serde::{Deserialize, Serialize};

use super::{DirectoryAttributes, DirectoryHandle, NamespaceInode};
use crate::cred::Cred;
use crate::serving_transport::internal::FileId;

/// Maximum leases carried by one byte-read plan and its release group.
pub const NAMESPACE_READ_BATCH_MAX: usize = crate::fs_ops::FIXED_READ_CONTROL_MAX_ITEMS;

/// Client operations contain no permission-view installation, freeze or directory commit
/// operation. Those belong to authenticated authority control, never a client
/// assertion that a cached directory epoch remains valid.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceOp {
    AcquireFileRead {
        handle: super::NamespaceOpenFile,
    },
    ReleaseFileRead {
        handle: super::NamespaceOpenFile,
        grant: super::NamespaceFileReadGrant,
        completed: bool,
        close: bool,
    },
    AcquireByteRead {
        handle: super::NamespaceOpenFile,
        offset: u64,
        length: u64,
    },
    SyncFilesystem,
    /// Create or open a local regular-file name under one namespace admission.
    /// An existing symlink returns its target snapshot without opening an OFD;
    /// an exclusive collision is EEXIST. Foreign-home opens require pin support.
    CreateOpenFile {
        exclusive: bool,
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
        mode: u32,
        access: super::NamespaceOpenAccess,
    },
    TruncateFile {
        handle: super::NamespaceOpenFile,
        size: u64,
    },
    SelectWriteGeometry {
        handle: super::NamespaceOpenFile,
        preferred: u32,
    },
    SyncFile {
        handle: super::NamespaceOpenFile,
    },
    SubmitWriteReceipts {
        handle: super::NamespaceOpenFile,
        receipts: Vec<crate::lifecycle::HostPersistReceipt>,
    },
    AcquireWriteArena {
        handle: super::NamespaceOpenFile,
        count: u32,
        slot_length: u32,
    },
    CommitWrites {
        handle: super::NamespaceOpenFile,
        writes: Vec<super::NamespaceWrite>,
    },
    ReleaseWriteArena {
        handle: super::NamespaceOpenFile,
        tickets: Vec<super::NamespaceWriteTicket>,
    },
    ReadFileInfo {
        handle: super::NamespaceOpenFile,
    },
    AcquireReads {
        handle: super::NamespaceOpenFile,
        ranges: Vec<crate::lifecycle::LogicalRange>,
    },
    ReleaseReads {
        handle: super::NamespaceOpenFile,
        leases: Vec<crate::lifecycle::LifecycleReadLease>,
        completed: bool,
    },
    OpenFile {
        file: FileId,
        cred: Cred,
        access: super::NamespaceOpenAccess,
    },
    CloseFile {
        handle: super::NamespaceOpenFile,
    },
    Lookup {
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
    },
    CreateFile {
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
        mode: u32,
    },
    UnlinkFile {
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
    },
    ReadInode {
        file: FileId,
    },
    ReadDirectoryAttributes {
        /// Handle traversal queries require search; stat only observes attributes.
        require_search: bool,
        directory: DirectoryHandle,
        cred: Cred,
    },
    ReadDirectoryPage {
        directory: DirectoryHandle,
        cred: Cred,
        cursor: Option<super::NamespaceDirectoryCursor>,
        limit: u32,
    },
    CreateDirectory {
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
        mode: u32,
    },
    TraverseDirectory {
        directory: DirectoryHandle,
        cred: Cred,
        parent: bool,
    },
    CreateSymlink {
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
        target: Vec<u8>,
    },
    RemoveDirectory {
        directory: DirectoryHandle,
        name: Vec<u8>,
        cred: Cred,
    },
    LinkFile {
        source: super::FileLinkName,
        destination: super::FileLinkName,
        cred: Cred,
    },
    RenameFile {
        source: super::FileLinkName,
        destination: super::FileLinkName,
        cred: Cred,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceReply {
    FileReadSnapshot(super::NamespaceFileReadGrant),
    FileReadReleased {
        snapshot_id: u64,
    },
    ByteReadPlan(crate::lifecycle::LifecycleByteReadPlan),
    FilesystemSynced {
        authority: u32,
    },
    OpenSymlink {
        file: FileId,
        target: Vec<u8>,
    },
    FileTruncated {
        file: FileId,
        size: u64,
    },
    WriteGeometry {
        file: FileId,
        range_length: u32,
    },
    FileSynced {
        file: FileId,
    },
    WriteArena(Vec<super::NamespaceWriteTicket>),
    WriteOutcomes(Vec<super::NamespaceWriteOutcome>),
    WriteReceiptsAccepted {
        count: u32,
    },
    WriteArenaReleased {
        count: u32,
    },
    FileInfo(crate::lifecycle::LifecycleFileInfo),
    ReadGrants(Vec<Option<crate::lifecycle::LifecycleReadGrant>>),
    ReadReleases(Vec<crate::lifecycle::LifecycleReadRelease>),
    Opened(super::NamespaceOpenFile),
    Closed {
        file: FileId,
    },
    Entry {
        file: FileId,
        inode: Option<NamespaceInode>,
    },
    Removed {
        file: FileId,
    },
    Inode(NamespaceInode),
    DirectoryAttributes {
        directory: DirectoryHandle,
        authority: u32,
        attributes: DirectoryAttributes,
        /// The home contribution carries its base inode from the same lock cut.
        inode: Option<NamespaceInode>,
    },
    DirectoryPage(super::NamespaceDirectoryPage),
}
