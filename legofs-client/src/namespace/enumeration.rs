use super::*;
use legofs_common::namespace::{
    NamespaceDirectoryCursor, NamespaceDirectoryEntry, NamespaceDirectoryPage,
    NAMESPACE_DIRECTORY_PAGE_LIMIT,
};
use std::collections::BTreeMap;

/// Bounded distributed enumeration state. Entries are ordered within each
/// authority, not globally. No pathname cache or global snapshot is implied.
#[derive(Debug)]
pub struct NamespaceDirectoryReader {
    directory: DirectoryHandle,
    cursors: BTreeMap<u32, Option<NamespaceDirectoryCursor>>,
}
impl NamespaceDirectoryReader {
    pub(super) fn directory(&self) -> &DirectoryHandle {
        &self.directory
    }

    pub fn is_complete(&self) -> bool {
        self.cursors.is_empty()
    }
}

impl NamespaceClient {
    /// Construct local iterator state; this creates no OFD. Each page checks
    /// current read permission at its authority. POSIX opendir is a separate layer.
    pub fn open_directory(
        &self,
        directory: &DirectoryHandle,
    ) -> Result<NamespaceDirectoryReader, NamespaceClientError> {
        directory
            .validate(&self.manifest, directory.control_epoch())
            .map_err(|_| NamespaceClientError::Configuration)?;
        Ok(NamespaceDirectoryReader {
            directory: directory.clone(),
            cursors: self
                .manifest
                .authorities()
                .iter()
                .map(|&id| (id, None))
                .collect(),
        })
    }

    /// Fetch at most limit entries per unfinished authority in parallel. A
    /// failed/malformed batch exposes no entries and advances no cursor. It is
    /// the caller's decision whether to invoke another read after an error.
    pub async fn read_directory_batch(
        &self,
        reader: &mut NamespaceDirectoryReader,
        cred: &Cred,
        limit: u32,
    ) -> Result<Vec<NamespaceDirectoryEntry>, NamespaceClientError> {
        reader
            .directory
            .validate(&self.manifest, reader.directory.control_epoch())
            .map_err(|_| NamespaceClientError::Configuration)?;
        if limit == 0 || limit > NAMESPACE_DIRECTORY_PAGE_LIMIT {
            return Err(NamespaceClientError::Configuration);
        }
        let replies =
            futures::future::join_all(reader.cursors.iter().map(|(&authority, cursor)| {
                let operation = NamespaceOp::ReadDirectoryPage {
                    directory: reader.directory.clone(),
                    cred: cred.clone(),
                    cursor: cursor.clone(),
                    limit,
                };
                async move { (authority, self.command(authority, operation).await) }
            }))
            .await;
        let mut pages = Vec::with_capacity(replies.len());
        for (authority, reply) in replies {
            let NamespaceReply::DirectoryPage(page) = reply? else {
                return Err(NamespaceClientError::UnexpectedResponse);
            };
            self.validate_page(
                &reader.directory,
                authority,
                reader.cursors[&authority].as_ref(),
                limit,
                &page,
            )?;
            pages.push(page);
        }
        let mut entries = Vec::new();
        for page in pages {
            match page.next {
                Some(next) => {
                    reader.cursors.insert(page.authority, Some(next));
                }
                None => {
                    reader.cursors.remove(&page.authority);
                }
            }
            entries.extend(page.entries);
        }
        Ok(entries)
    }

    fn validate_page(
        &self,
        directory: &DirectoryHandle,
        authority: u32,
        cursor: Option<&NamespaceDirectoryCursor>,
        limit: u32,
        page: &NamespaceDirectoryPage,
    ) -> Result<(), NamespaceClientError> {
        let invalid = || NamespaceClientError::UnexpectedResponse;
        if &page.directory != directory
            || page.authority != authority
            || page.entries.len() > limit as usize
        {
            return Err(invalid());
        }
        let mut previous = cursor.map(|cursor| cursor.after());
        for entry in &page.entries {
            if previous.is_some_and(|previous| previous >= entry.name.as_slice())
                || entry.version == 0
                || entry.version > page.version
                || self.manifest.validate_file_id(entry.file).is_err()
                || self
                    .manifest
                    .route(directory.file(), &entry.name)
                    .map_err(|_| invalid())?
                    .authority
                    != authority
            {
                return Err(invalid());
            }
            previous = Some(&entry.name);
        }
        if let Some(next) = &page.next {
            next.validate(&self.manifest, directory, authority)
                .map_err(|_| invalid())?;
            if page.entries.len() != limit as usize || previous != Some(next.after()) {
                return Err(invalid());
            }
        }
        Ok(())
    }
}
