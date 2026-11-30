use super::{DirectoryHandle, NamespaceManifest};
use crate::serving_transport::internal::FileId;
use serde::{Deserialize, Serialize};
use std::io;

// At most 128 * (255 name bytes + length + FileId + version), plus bounded
// handles/cursors. The enclosing FsResponse fits one 64 KiB response cell.
pub const NAMESPACE_DIRECTORY_PAGE_LIMIT: u32 = 128;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceDirectoryCursor {
    version: u16,
    directory: DirectoryHandle,
    authority: u32,
    #[serde(with = "serde_bytes")]
    after: Vec<u8>,
}
impl NamespaceDirectoryCursor {
    pub fn new(
        manifest: &NamespaceManifest,
        directory: DirectoryHandle,
        authority: u32,
        after: Vec<u8>,
    ) -> io::Result<Self> {
        let result = Self {
            version: 1,
            directory,
            authority,
            after,
        };
        result.validate(manifest, &result.directory, authority)?;
        Ok(result)
    }
    pub fn validate(
        &self,
        manifest: &NamespaceManifest,
        directory: &DirectoryHandle,
        authority: u32,
    ) -> io::Result<()> {
        directory.validate(manifest, directory.control_epoch())?;
        if self.version != 1
            || &self.directory != directory
            || self.authority != authority
            || manifest.route(directory.file(), &self.after)?.authority != authority
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "foreign directory cursor",
            ));
        }
        Ok(())
    }
    pub fn after(&self) -> &[u8] {
        &self.after
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceDirectoryEntry {
    #[serde(with = "serde_bytes")]
    pub name: Vec<u8>,
    pub file: FileId,
    pub version: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NamespaceDirectoryPage {
    pub directory: DirectoryHandle,
    pub authority: u32,
    /// Authority-local mutation cut, not a global snapshot identifier.
    pub version: u64,
    pub entries: Vec<NamespaceDirectoryEntry>,
    pub next: Option<NamespaceDirectoryCursor>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn maximum_directory_page_fits_wire_and_cursor_rejects_foreign_identity() {
        use crate::fs_ops::{decode_response, encode_response, FsResponse};
        let manifest = NamespaceManifest::new([4; 16], 3, &[0]).unwrap();
        let directory = DirectoryHandle::new(&manifest, manifest.root(), 1).unwrap();
        let entries: Vec<_> = (0..NAMESPACE_DIRECTORY_PAGE_LIMIT)
            .map(|i| {
                let mut name = vec![0xff; 255];
                name[..7].copy_from_slice(format!("key{i:04}").as_bytes());
                NamespaceDirectoryEntry {
                    name,
                    file: FileId {
                        home_authority: 0,
                        home_generation: 3,
                        local_ino: i as u64 + 2,
                    },
                    version: 1,
                }
            })
            .collect();
        let cursor = NamespaceDirectoryCursor::new(
            &manifest,
            directory.clone(),
            0,
            entries.last().unwrap().name.clone(),
        )
        .unwrap();
        let page = NamespaceDirectoryPage {
            directory: directory.clone(),
            authority: 0,
            version: 1,
            entries,
            next: Some(cursor.clone()),
        };
        let bytes = encode_response(&FsResponse::NamespaceResult(Ok(
            super::super::NamespaceReply::DirectoryPage(page.clone()),
        )))
        .unwrap();
        assert!(bytes.len() < crate::serving_transport::layout::RESPONSE_CELL_BYTES);
        assert!(
            matches!(decode_response(&bytes).unwrap(), FsResponse::NamespaceResult(Ok(super::super::NamespaceReply::DirectoryPage(found))) if found == page)
        );
        let changed = DirectoryHandle::new(&manifest, manifest.root(), 2).unwrap();
        assert!(cursor.validate(&manifest, &changed, 0).is_err());
        assert!(cursor.validate(&manifest, &directory, 1).is_err());
        let foreign = NamespaceManifest::new([5; 16], 3, &[0]).unwrap();
        assert!(cursor.validate(&foreign, &directory, 0).is_err());
        assert!(NamespaceDirectoryCursor::new(&manifest, directory, 0, vec![b'x'; 256]).is_err());
    }
}
