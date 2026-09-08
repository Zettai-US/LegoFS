use serde::{Deserialize, Serialize};

use super::{DirectoryAttributes, DirectoryHandle, NamespaceInode};
use crate::cred::Cred;
use crate::serving_transport::internal::FileId;

/// Client operations contain no permission-view installation, freeze or commit
/// operation. Those belong to authenticated authority control, never a client
/// assertion that a cached directory epoch remains valid.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceOp {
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum NamespaceReply {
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
