//! Bounded Linux getdents64 packing over the existing distributed pager.
use super::*;
use legofs_common::namespace::NamespaceDirectoryEntry;
use std::collections::VecDeque;

pub(super) type DirectorySlot = Arc<tokio::sync::Mutex<Option<NamespaceDirectoryStream>>>;
pub(super) type DirectoryStreams = Arc<std::sync::Mutex<HashMap<(u32, u64), DirectorySlot>>>;

pub struct NamespaceDirectoryStream {
    reader: NamespaceDirectoryReader,
    pending: VecDeque<(NamespaceDirectoryEntry, u8)>,
    cookie: i64,
}
impl NamespaceDirectoryStream {
    pub fn position(&self) -> i64 {
        self.cookie
    }
}
impl NamespaceClient {
    /// Initialize an enumeration stream, not a namespace directory OFD pin.
    /// The first page checks read permission before exposing dot entries.
    pub async fn open_directory_stream(
        &self,
        directory: &DirectoryHandle,
        cred: &Cred,
    ) -> Result<NamespaceDirectoryStream, NamespaceClientError> {
        let mut reader = self.open_directory(directory)?;
        let entries = self.read_directory_batch(&mut reader, cred, 64).await?;
        let node = self.resolved_inode(directory.file(), None).await?;
        if !node.inode.metadata.is_dir() || node.inode.control_epoch != directory.control_epoch() {
            return Err(NamespaceClientError::Filesystem(Error::Errno(libc::ESTALE)));
        }
        let parent = node
            .inode
            .parent
            .ok_or(NamespaceClientError::UnexpectedResponse)?;
        self.manifest
            .validate_file_id(parent)
            .map_err(|_| NamespaceClientError::UnexpectedResponse)?;
        let mut pending = VecDeque::new();
        for (name, file) in [
            (b".".as_slice(), directory.file()),
            (b"..".as_slice(), parent),
        ] {
            pending.push_back((
                NamespaceDirectoryEntry {
                    name: name.to_vec(),
                    file,
                    version: 0,
                },
                libc::DT_DIR,
            ));
        }
        pending.extend(entries.into_iter().map(|entry| (entry, libc::DT_UNKNOWN)));
        Ok(NamespaceDirectoryStream {
            reader,
            pending,
            cookie: 0,
        })
    }

    /// Build a fresh enumeration before replacing the old one. Errors or
    /// cancellation before completion retain the old buffered entries/cookie.
    /// This rereads current directory contents, not a historical snapshot.
    pub async fn rewind_directory_stream(
        &self,
        stream: &mut NamespaceDirectoryStream,
        cred: &Cred,
    ) -> Result<(), NamespaceClientError> {
        let replacement = self
            .open_directory_stream(stream.reader.directory(), cred)
            .await?;
        *stream = replacement;
        Ok(())
    }

    /// Write whole native-endian Linux dirent64 records. A small buffer retains
    /// the next entry. Unknown d_type avoids an inode RPC for every child.
    pub async fn read_directory_bytes(
        &self,
        stream: &mut NamespaceDirectoryStream,
        cred: &Cred,
        output: &mut [u8],
    ) -> Result<usize, NamespaceClientError> {
        if stream.pending.is_empty() && !stream.reader.is_complete() {
            let entries = self
                .read_directory_batch(&mut stream.reader, cred, 64)
                .await?;
            stream
                .pending
                .extend(entries.into_iter().map(|entry| (entry, libc::DT_UNKNOWN)));
        }
        if stream.pending.is_empty() {
            return Ok(0);
        }
        if output.len() < 24 {
            return Err(NamespaceClientError::Filesystem(Error::Invalid));
        }
        let mut written = 0;
        while let Some((entry, kind)) = stream.pending.front() {
            let length = (19 + entry.name.len() + 1 + 7) & !7;
            if length > output.len() - written {
                return if written == 0 {
                    Err(NamespaceClientError::Filesystem(Error::Invalid))
                } else {
                    Ok(written)
                };
            }
            let inode = match super::stat::posix_inode_number(&self.manifest, entry.file) {
                Ok(inode) => inode,
                Err(_) if written != 0 => return Ok(written),
                Err(error) => return Err(error),
            };
            let cookie = match stream.cookie.checked_add(1) {
                Some(cookie) => cookie,
                None if written != 0 => return Ok(written),
                None => {
                    return Err(NamespaceClientError::Filesystem(Error::Errno(
                        libc::EOVERFLOW,
                    )))
                }
            };
            let record = &mut output[written..written + length];
            record.fill(0);
            record[..8].copy_from_slice(&inode.to_ne_bytes());
            record[8..16].copy_from_slice(&cookie.to_ne_bytes());
            record[16..18].copy_from_slice(&(length as u16).to_ne_bytes());
            record[18] = *kind;
            record[19..19 + entry.name.len()].copy_from_slice(&entry.name);
            written += length;
            stream.cookie = cookie;
            stream.pending.pop_front();
        }
        Ok(written)
    }
}
